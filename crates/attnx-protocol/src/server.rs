use std::collections::{BTreeMap, HashMap, HashSet};
use std::pin::pin;

use attnx_agent::{
    Agent, AgentBindingState, AgentRecord, BindDecision, Compact, Conversation, ExpectedStopTarget,
    Input, Live, LiveProgram, MainActor, ProgramState, Registry, Settings, Skill, SlotStatus,
    StopScope, StopSelection, WorkAction,
};
use attnx_kernel::{ConversationId, EntryId, SessionError, SubmissionProgress, TaskId};
use futures::channel::oneshot;
use futures::future::{Either, LocalBoxFuture, pending, select};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, Stream, StreamExt};
use serde_json::{Value, json};

use crate::program_view::ProgramView;
use crate::view::{Frames, View, call_id};
use crate::wire::{
    BesideEnd, Command, Cursor, Frame, HoldRef, Item, Message, Operation, PreviewScope, Setup,
    Subject, VERSION, Work, WorkOrigin, WorkPhase,
};

const EVERY_TOOL: &str = "*";

type ChatFuture = LocalBoxFuture<'static, Option<(Subject, View, Result<Frames, SessionError>)>>;
type ProgramFuture = LocalBoxFuture<'static, (TaskId, ProgramView, Result<Frames, SessionError>)>;
type ChatFutures = FuturesUnordered<ChatFuture>;
type ProgramFutures = FuturesUnordered<ProgramFuture>;

/// Works for one protocol-2 client until its lines end. Preflights `Open` (protocol, root,
/// `after`, and every `resumeWork` cursor) before mutating the session, calling `stop_others`, or
/// driving tasks.
pub async fn serve(
    agent: &Agent,
    lines: impl Stream<Item = String>,
    send: impl Fn(Message),
) -> Result<(), SessionError> {
    let mut lines = pin!(lines);
    let Some(line) = lines.next().await else {
        return Ok(());
    };
    let refuse = |why: String| send(Message::Refused { why });
    let mut state = match open(agent, &line, &send).await {
        Ok(opened) => opened,
        Err(error) => {
            if let SessionError::Rejected(why) = &error {
                refuse(why.clone());
            }
            return Err(error);
        }
    };

    let root = state.root;
    send(Message::Opened {
        protocol: VERSION,
        conversation: root,
        models: agent.models(),
    });
    state.emit_initial_family(agent, &send).await?;
    state.emit_initial_skills(agent, &send).await?;

    let mut registry_watch = agent.watch_registry(root);
    let mut chat_futures: ChatFutures = FuturesUnordered::new();
    let mut program_futures: ProgramFutures = FuturesUnordered::new();
    let mut questions: FuturesUnordered<LocalBoxFuture<'_, Result<Vec<Message>, SessionError>>> =
        FuturesUnordered::new();

    for (subject, view) in state.take_initial_chat_views() {
        state.push_chat_view(subject, view, &mut chat_futures);
    }
    for (pid, view) in state.take_initial_program_views() {
        program_futures.push(drive_program_view(pid, view));
    }

    let talk = async {
        loop {
            let next_chat = async {
                match chat_futures.next().await {
                    Some(event) => event,
                    None => pending().await,
                }
            };
            let next_prog = async {
                match program_futures.next().await {
                    Some(event) => event,
                    None => pending().await,
                }
            };
            let next_question = async {
                match questions.next().await {
                    Some(answer) => answer,
                    None => pending().await,
                }
            };

            enum Event {
                Line(Option<String>),
                Registry(Result<Option<Registry>, SessionError>),
                Chat(Option<(Subject, View, Result<Frames, SessionError>)>),
                Program(TaskId, ProgramView, Result<Frames, SessionError>),
                Beside(Result<Vec<Message>, SessionError>),
            }

            let event = {
                let f_line = pin!(lines.next());
                let f_reg = pin!(registry_watch.next());
                let f_chat = pin!(next_chat);
                let f_prog = pin!(next_prog);
                let f_question = pin!(next_question);
                let s1 = select(f_line, f_reg);
                let s2 = select(f_chat, f_prog);
                let s3 = select(s2, f_question);
                match select(s1, s3).await {
                    Either::Left((Either::Left((line, _)), _)) => Event::Line(line),
                    Either::Left((Either::Right((reg, _)), _)) => Event::Registry(reg),
                    Either::Right((Either::Left((Either::Left((chat, _)), _)), _)) => {
                        Event::Chat(chat)
                    }
                    Either::Right((Either::Left((Either::Right(((pid, v, res), _)), _)), _)) => {
                        Event::Program(pid, v, res)
                    }
                    Either::Right((Either::Right((ans, _)), _)) => Event::Beside(ans),
                }
            };

            match event {
                Event::Line(None) => return Ok(()),
                Event::Line(Some(line)) => match read(&line) {
                    Ok(Command::Open { .. }) => {
                        refuse("This session is already open.".into());
                    }
                    Ok(Command::Bind {
                        root: cmd_root,
                        agent: agent_id,
                        request,
                        session,
                        anchor,
                        refusal,
                    }) => {
                        handle_bind(
                            agent,
                            &mut state,
                            cmd_root,
                            agent_id,
                            request,
                            session,
                            anchor,
                            refusal,
                            &send,
                            &mut chat_futures,
                            &mut program_futures,
                        )
                        .await?;
                    }
                    Ok(Command::Work {
                        root: cmd_root,
                        subject,
                        request,
                        op,
                    }) => {
                        if let Some(beside_fut) = handle_work(
                            agent,
                            &mut state,
                            cmd_root,
                            subject,
                            request,
                            op,
                            &send,
                            &mut chat_futures,
                            &mut program_futures,
                        )
                        .await?
                        {
                            questions.push(beside_fut);
                        }
                    }
                    Err(SessionError::Rejected(why)) => refuse(why),
                    Err(ended) => return Err(ended),
                },
                Event::Registry(reg) => {
                    let _ = reg?;
                    state
                        .sync_family_and_watches(
                            agent,
                            &send,
                            &mut chat_futures,
                            &mut program_futures,
                        )
                        .await?;
                }
                Event::Chat(None) => {}
                Event::Chat(Some((subject, mut view, res))) => {
                    let frames = res?;
                    let discovered = view.take_discovered_programs();
                    if !discovered.is_empty() {
                        state
                            .attach_discovered_programs(
                                agent,
                                &discovered,
                                &send,
                                &mut program_futures,
                            )
                            .await?;
                    }
                    let saw_end = frames.iter().any(|frame| {
                        matches!(
                            frame,
                            Frame::Item {
                                item: Item::End(_),
                                ..
                            }
                        )
                    });
                    let may_affect_family = frames_may_affect_family(&frames);
                    for frame in frames {
                        send(Message::Stream {
                            root,
                            subject,
                            frame,
                        });
                    }
                    if let Subject::Agent { agent: id } = subject {
                        state.agent_cancels.remove(&id);
                        state.agent_cursors.insert(id, view.cursor());
                        if view.is_caught_up_idle() {
                            state.idle_agents.insert(id);
                        } else {
                            state.idle_agents.remove(&id);
                        }
                    }
                    if saw_end {
                        state.emit_skills(agent, subject, &send).await?;
                    }
                    let should_drop = match subject {
                        Subject::Main => false,
                        Subject::Agent { agent: id } => {
                            view.is_caught_up_idle() && state.is_agent_terminal(agent, id).await?
                        }
                        Subject::Program { .. } => unreachable!(),
                    };
                    if should_drop {
                        if let Subject::Agent { agent: id } = subject {
                            state.watched_agents.remove(&id);
                            state.idle_agents.remove(&id);
                        }
                    } else {
                        state.push_chat_view(subject, view, &mut chat_futures);
                    }
                    if may_affect_family {
                        let conv_id = match subject {
                            Subject::Main => root,
                            Subject::Agent { agent: id } => id,
                            Subject::Program { .. } => unreachable!(),
                        };
                        state
                            .sync_conversation_family(agent, conv_id, &send, &mut program_futures)
                            .await?;
                    }
                }
                Event::Program(pid, view, res) => {
                    let frames = res?;
                    let subject = Subject::Program { program: pid };
                    let conv_id = view.conversation();
                    let may_affect_family = frames_may_affect_family(&frames);
                    let terminal = view.is_terminal_caught_up();
                    for frame in frames {
                        send(Message::Stream {
                            root,
                            subject,
                            frame,
                        });
                    }
                    if terminal {
                        state.watched_programs.remove(&pid);
                    } else {
                        program_futures.push(drive_program_view(pid, view));
                    }
                    if may_affect_family || terminal {
                        state
                            .sync_conversation_family(agent, conv_id, &send, &mut program_futures)
                            .await?;
                    }
                }
                Event::Beside(res) => {
                    for msg in res? {
                        send(msg);
                    }
                }
            }
        }
    };

    match select(pin!(talk), pin!(agent.runner().serve())).await {
        Either::Left((done, _)) => done,
        Either::Right((ended, _)) => Err(ended),
    }
}

struct ServerState {
    root: ConversationId,
    revision: u64,
    works: BTreeMap<Subject, Work>,
    initial_chat_views: Vec<(Subject, View)>,
    initial_program_views: Vec<(TaskId, ProgramView)>,
    watched_agents: HashSet<ConversationId>,
    idle_agents: HashSet<ConversationId>,
    agent_cancels: HashMap<ConversationId, oneshot::Sender<()>>,
    watched_programs: HashSet<TaskId>,
    /// Every program attached during this connection (including resumed ones), so a program that
    /// already finished and left `watched_programs` is never rediscovered and replayed from start.
    attached_programs: HashSet<TaskId>,
    agent_cursors: HashMap<ConversationId, Option<EntryId>>,
    last_skills: HashMap<Subject, Vec<Skill>>,
}

impl ServerState {
    fn push_chat_view(&mut self, subject: Subject, view: View, chat_futures: &mut ChatFutures) {
        let cancel = match subject {
            Subject::Agent { agent: id } => {
                let (tx, rx) = oneshot::channel();
                self.agent_cancels.insert(id, tx);
                Some(rx)
            }
            _ => None,
        };
        chat_futures.push(drive_chat_view(subject, view, cancel));
    }
    fn take_initial_chat_views(&mut self) -> Vec<(Subject, View)> {
        std::mem::take(&mut self.initial_chat_views)
    }

    fn take_initial_program_views(&mut self) -> Vec<(TaskId, ProgramView)> {
        std::mem::take(&mut self.initial_program_views)
    }

    async fn emit_initial_family(
        &mut self,
        agent: &Agent,
        send: &impl Fn(Message),
    ) -> Result<(), SessionError> {
        let works = build_family(agent, self.root).await?;
        self.revision = 1;
        let changed: Vec<Work> = works.values().cloned().collect();
        self.works = works;
        send(Message::Family {
            root: self.root,
            revision: self.revision,
            full: true,
            changed,
            removed: Vec::new(),
        });
        Ok(())
    }

    async fn emit_initial_skills(
        &mut self,
        agent: &Agent,
        send: &impl Fn(Message),
    ) -> Result<(), SessionError> {
        self.emit_skills(agent, Subject::Main, send).await?;
        let reg = agent
            .session()
            .snapshot::<Registry>(self.root)
            .await?
            .unwrap_or_default();
        for (&id, rec) in &reg.agents {
            if !rec.archived && matches!(rec.binding, AgentBindingState::Bound { .. }) {
                self.emit_skills(agent, Subject::Agent { agent: id }, send)
                    .await?;
            }
        }
        Ok(())
    }

    async fn emit_skills(
        &mut self,
        agent: &Agent,
        subject: Subject,
        send: &impl Fn(Message),
    ) -> Result<(), SessionError> {
        let conv = match subject {
            Subject::Main => self.root,
            Subject::Agent { agent: id } => id,
            Subject::Program { .. } => return Ok(()),
        };
        let skills = agent.conversation(conv).skills().await?;
        if self.last_skills.get(&subject) != Some(&skills) {
            send(Message::Stream {
                root: self.root,
                subject,
                frame: Frame::Skills {
                    skills: skills.clone(),
                },
            });
            self.last_skills.insert(subject, skills);
        }
        Ok(())
    }

    async fn is_agent_terminal(
        &self,
        agent: &Agent,
        id: ConversationId,
    ) -> Result<bool, SessionError> {
        let reg = agent
            .session()
            .snapshot::<Registry>(self.root)
            .await?
            .unwrap_or_default();
        Ok(reg.agents.get(&id).is_none_or(|rec| {
            rec.archived || matches!(rec.binding, AgentBindingState::Refused { .. })
        }))
    }

    /// Names each newly discovered program in `Family` before the owner's `Position` past
    /// `ProgramStart` goes out, and opens a `ProgramView` from its committed entries (even if
    /// the program already finished between `Watch<Live>` ticks).
    async fn attach_discovered_programs(
        &mut self,
        agent: &Agent,
        discovered: &[TaskId],
        send: &impl Fn(Message),
        program_futures: &mut ProgramFutures,
    ) -> Result<(), SessionError> {
        let mut changed = Vec::new();
        for &pid in discovered {
            if self.attached_programs.contains(&pid) {
                continue;
            }
            let Some(info) = agent.program_task(pid).await? else {
                continue;
            };
            self.attached_programs.insert(pid);
            self.watched_programs.insert(pid);
            let psub = Subject::Program { program: pid };
            if let std::collections::btree_map::Entry::Vacant(slot) = self.works.entry(psub) {
                let live = agent
                    .session()
                    .snapshot::<Live>(info.conversation)
                    .await?
                    .unwrap_or_default();
                let work = match live.programs.iter().find(|p| p.task == pid) {
                    Some(prog) => work_for_program(info.conversation, prog),
                    None => work_for_program_info(&info),
                };
                changed.push(work.clone());
                slot.insert(work);
            }
            let view = ProgramView::open(agent.conversation(info.conversation), info, None).await?;
            program_futures.push(drive_program_view(pid, view));
        }
        if !changed.is_empty() {
            self.revision += 1;
            send(Message::Family {
                root: self.root,
                revision: self.revision,
                full: false,
                changed,
                removed: Vec::new(),
            });
        }
        Ok(())
    }

    async fn sync_conversation_family(
        &mut self,
        agent: &Agent,
        conv_id: ConversationId,
        send: &impl Fn(Message),
        program_futures: &mut ProgramFutures,
    ) -> Result<(), SessionError> {
        let live = agent
            .session()
            .snapshot::<Live>(conv_id)
            .await?
            .unwrap_or_default();
        let settings = agent.conversation(conv_id).settings().await?;
        let subject = if conv_id == self.root {
            Subject::Main
        } else {
            Subject::Agent { agent: conv_id }
        };

        let mut changed = Vec::new();
        let mut removed = Vec::new();

        if conv_id == self.root {
            let reg = agent
                .session()
                .snapshot::<Registry>(self.root)
                .await?
                .unwrap_or_default();
            let main_session = agent
                .main_actor(self.root)
                .await?
                .map(|a: MainActor| a.session);
            let work = work_for_conversation(
                Subject::Main,
                self.root,
                main_session,
                None,
                "main".into(),
                reg.root_archived,
                None,
                &live,
                &settings,
            );
            if self.works.get(&Subject::Main) != Some(&work) {
                changed.push(work.clone());
                self.works.insert(Subject::Main, work);
            }
        } else {
            let reg = agent
                .session()
                .snapshot::<Registry>(self.root)
                .await?
                .unwrap_or_default();
            if let Some(rec) = reg.agents.get(&conv_id) {
                let work = work_for_registered_agent(conv_id, rec, &live, &settings);
                if self.works.get(&subject) != Some(&work) {
                    changed.push(work.clone());
                    self.works.insert(subject, work);
                }
            } else if self.works.remove(&subject).is_some() {
                removed.push(subject);
            }
        }

        let live_prog_ids: HashSet<TaskId> = live.programs.iter().map(|p| p.task).collect();
        let stale_progs: Vec<Subject> = self
            .works
            .iter()
            .filter_map(|(&sub, work)| match sub {
                Subject::Program { program }
                    if work.owner == conv_id
                        && !live_prog_ids.contains(&program)
                        && !self.watched_programs.contains(&program) =>
                {
                    Some(sub)
                }
                _ => None,
            })
            .collect();
        for sub in stale_progs {
            self.works.remove(&sub);
            removed.push(sub);
        }

        for prog in &live.programs {
            let psub = Subject::Program { program: prog.task };
            let work = work_for_program(conv_id, prog);
            if self.works.get(&psub) != Some(&work) {
                changed.push(work.clone());
                self.works.insert(psub, work);
            }
            if !self.attached_programs.contains(&prog.task)
                && let Some(info) = agent.program_task(prog.task).await?
            {
                self.attached_programs.insert(prog.task);
                self.watched_programs.insert(prog.task);
                let view = ProgramView::open(agent.conversation(conv_id), info, None).await?;
                program_futures.push(drive_program_view(prog.task, view));
            }
        }

        if !changed.is_empty() || !removed.is_empty() {
            self.revision += 1;
            send(Message::Family {
                root: self.root,
                revision: self.revision,
                full: false,
                changed,
                removed,
            });
        }
        Ok(())
    }

    async fn sync_family_and_watches(
        &mut self,
        agent: &Agent,
        send: &impl Fn(Message),
        chat_futures: &mut ChatFutures,
        program_futures: &mut ProgramFutures,
    ) -> Result<(), SessionError> {
        let (new_works, reg, live_programs) = build_family_snapshot(agent, self.root).await?;
        let mut changed = Vec::new();
        let mut removed = Vec::new();
        for (subject, work) in &new_works {
            if self.works.get(subject) != Some(work) {
                changed.push(work.clone());
            }
        }
        for subject in self.works.keys() {
            if !new_works.contains_key(subject) {
                if let Subject::Program { program } = subject
                    && self.watched_programs.contains(program)
                {
                    continue;
                }
                removed.push(*subject);
            }
        }
        if !changed.is_empty() || !removed.is_empty() {
            self.revision += 1;
            for work in &changed {
                self.works.insert(work.subject, work.clone());
            }
            for sub in &removed {
                self.works.remove(sub);
            }
            send(Message::Family {
                root: self.root,
                revision: self.revision,
                full: false,
                changed,
                removed,
            });
        }

        // Attach watches for any newly-created or newly-restored active subagents and cancel
        // watches for idle agents that became terminal (refused bind or archived while idle).
        for (&id, rec) in &reg.agents {
            let terminal = rec.archived || matches!(rec.binding, AgentBindingState::Refused { .. });
            if terminal {
                if self.idle_agents.remove(&id) {
                    self.watched_agents.remove(&id);
                    if let Some(cancel) = self.agent_cancels.remove(&id) {
                        let _ = cancel.send(());
                    }
                }
            } else if self.watched_agents.insert(id) {
                let cursor = self.agent_cursors.get(&id).copied().flatten();
                let view = View::open(agent.conversation(id), cursor).await?;
                self.push_chat_view(Subject::Agent { agent: id }, view, chat_futures);
                if matches!(rec.binding, AgentBindingState::Bound { .. }) {
                    self.emit_skills(agent, Subject::Agent { agent: id }, send)
                        .await?;
                }
            }
        }

        for (conv_id, prog_task) in live_programs {
            if !self.attached_programs.contains(&prog_task)
                && let Some(info) = agent.program_task(prog_task).await?
            {
                self.attached_programs.insert(prog_task);
                self.watched_programs.insert(prog_task);
                let view = ProgramView::open(agent.conversation(conv_id), info, None).await?;
                program_futures.push(drive_program_view(prog_task, view));
            }
        }
        Ok(())
    }
}

/// Pure streaming text/thinking/position/usage/skill/submission batches never alter `Family`
/// state (`phase`, `run`, `holds`, `programs`, `error`), so we skip family refreshes for them.
fn frames_may_affect_family(frames: &[Frame]) -> bool {
    frames.iter().any(|frame| {
        !matches!(
            frame,
            Frame::Text { .. }
                | Frame::Answer { .. }
                | Frame::Position { .. }
                | Frame::UsageRecord { .. }
                | Frame::Skills { .. }
                | Frame::Beside { .. }
                | Frame::Submission { .. }
                | Frame::Item {
                    item: Item::Text { .. } | Item::Thinking { .. } | Item::User { .. },
                    ..
                }
        )
    })
}

fn drive_chat_view(
    subject: Subject,
    mut view: View,
    cancel: Option<oneshot::Receiver<()>>,
) -> ChatFuture {
    async move {
        let Some(rx) = cancel else {
            let res = view.next().await;
            return Some((subject, view, res));
        };
        let res = {
            let next = pin!(view.next());
            let cancel = pin!(rx);
            match select(next, cancel).await {
                Either::Left((res, _)) => Some(res),
                Either::Right((_, _)) => None,
            }
        };
        res.map(|res| (subject, view, res))
    }
    .boxed_local()
}

fn drive_program_view(pid: TaskId, mut view: ProgramView) -> ProgramFuture {
    async move {
        let res = view.next().await;
        (pid, view, res)
    }
    .boxed_local()
}

async fn open(
    agent: &Agent,
    line: &str,
    send: &impl Fn(Message),
) -> Result<ServerState, SessionError> {
    let Command::Open {
        protocol,
        after,
        conversation,
        fork,
        setup,
        main_actor,
        resume_work,
    } = read(line)?
    else {
        return rejected("The first command must be open.");
    };
    if protocol != VERSION {
        return rejected(format!(
            "This attnx speaks protocol {VERSION}, not protocol {protocol}. Update the client or attnx so both match."
        ));
    }

    // Phase 1: Pure read-only preflight of root, main cursor, fork args, and EVERY resumeWork
    // cursor BEFORE any mutation (`fork`, `configure`, `stop_others`, or starting tasks).
    let mut root_chat = conversation.map_or_else(|| agent.root(), |id| agent.conversation(id));
    let root_id = root_chat.id();
    let lost = |conv: ConversationId,
                at: Option<EntryId>,
                subject: Option<Subject>,
                what: String| {
        send(Message::Lost {
            conversation: conv,
            after: at,
            subject,
        });
        rejected(format!(
            "This session does not contain {what}. Reopen from the start or check that this is the right session file."
        ))
    };

    let conv_rec = agent
        .session()
        .read(move |records| records.conversation(root_id))
        .await?;
    let Some(conv_rec) = conv_rec else {
        return lost(
            root_id,
            after,
            Some(Subject::Main),
            format!("conversation {root_id}"),
        );
    };
    if conv_rec.owner.is_some() {
        return rejected(format!(
            "Conversation {root_id} is a helper agent and cannot be opened as the main conversation. Open its root conversation instead."
        ));
    }

    let mut main_view = View::open(root_chat.clone(), after).await?;
    if let Some(after) = after
        && !main_view.is_after(after)
    {
        return lost(
            root_id,
            Some(after),
            Some(Subject::Main),
            format!("position {after} in conversation {root_id}"),
        );
    }

    if fork {
        if after.is_none() {
            return rejected("Forking requires a saved position (after) to branch from.");
        }
        if !resume_work.is_empty() {
            return rejected(
                "Forking starts a fresh branch and cannot include saved agent or program positions (resumeWork).",
            );
        }
    }

    let mut seen_subjects = HashSet::new();
    let mut preflight_agents: Vec<(ConversationId, Option<EntryId>, View)> = Vec::new();
    let mut preflight_programs: Vec<(TaskId, ProgramView)> = Vec::new();
    let mut resume_program_set: HashSet<TaskId> = HashSet::new();

    let reg = agent
        .session()
        .snapshot::<Registry>(root_id)
        .await?
        .unwrap_or_default();

    for Cursor {
        subject,
        after: cur,
    } in resume_work
    {
        if !seen_subjects.insert(subject) {
            let label = match subject {
                Subject::Main => "main".to_owned(),
                Subject::Agent { agent: id } => format!("agent {id}"),
                Subject::Program { program: pid } => format!("program {pid}"),
            };
            return rejected(format!(
                "Saved positions (resumeWork) list {label} more than once."
            ));
        }
        match subject {
            Subject::Main => {
                return rejected(
                    "Pass the main conversation's saved position in open.after instead of resumeWork.",
                );
            }
            Subject::Agent { agent: id } => {
                let exists = reg.agents.contains_key(&id)
                    && agent
                        .session()
                        .read(move |records| records.conversation(id))
                        .await?
                        .is_some();
                if !exists {
                    return lost(
                        id,
                        cur,
                        Some(subject),
                        format!("agent {id} under conversation {root_id}"),
                    );
                }
                let view = View::open(agent.conversation(id), cur).await?;
                if let Some(at) = cur
                    && !view.is_after(at)
                {
                    return lost(
                        id,
                        Some(at),
                        Some(subject),
                        format!("position {at} in agent {id}"),
                    );
                }
                preflight_agents.push((id, cur, view));
            }
            Subject::Program { program: pid } => {
                let Some(info) = agent.program_task(pid).await? else {
                    return lost(
                        root_id,
                        cur,
                        Some(subject),
                        format!("program {pid} under conversation {root_id}"),
                    );
                };
                if agent.root_of(info.conversation).await? != root_id {
                    return lost(
                        info.conversation,
                        cur,
                        Some(subject),
                        format!("program {pid} under conversation {root_id}"),
                    );
                }
                let view =
                    ProgramView::open(agent.conversation(info.conversation), info.clone(), cur)
                        .await?;
                if let Some(at) = cur
                    && !view.is_after(at)
                {
                    return lost(
                        info.conversation,
                        Some(at),
                        Some(subject),
                        format!("position {at} in program {pid}"),
                    );
                }
                resume_program_set.insert(pid);
                preflight_programs.push((pid, view));
            }
        }
    }

    // Phase 2: All preflights passed. Now mutate (`fork`, `main_actor`, `configure`, `stop_others`).
    let final_root = if fork {
        let at = after.expect("checked above");
        root_chat = root_chat.fork(at).await?;
        main_view = View::open(root_chat.clone(), Some(at)).await?;
        root_chat.id()
    } else {
        root_id
    };

    if let Some(actor) = main_actor {
        agent.set_main_actor(final_root, Some(actor)).await?;
    }
    configure(agent, &root_chat, setup).await?;
    root_chat.stop_others().await?;

    // Open views for all active/behind subagents and programs under `final_root`.
    let mut initial_chat_views = vec![(Subject::Main, main_view)];
    let mut initial_program_views = Vec::new();
    let mut watched_agents = HashSet::new();
    let mut watched_programs = HashSet::new();
    let mut attached_programs = HashSet::new();
    let mut agent_cursors = HashMap::new();

    if !fork {
        for (id, cur, view) in preflight_agents {
            watched_agents.insert(id);
            agent_cursors.insert(id, cur);
            initial_chat_views.push((Subject::Agent { agent: id }, view));
        }
        for (&id, rec) in &reg.agents {
            if watched_agents.contains(&id) {
                continue;
            }
            // Refused spawns never ran or committed entries; every other registered agent
            // without a saved cursor (archived or active) replays from the start so a client
            // that died before saving its first position loses nothing.
            if matches!(rec.binding, AgentBindingState::Refused { .. }) {
                continue;
            }
            let view = View::open(agent.conversation(id), None).await?;
            watched_agents.insert(id);
            agent_cursors.insert(id, None);
            initial_chat_views.push((Subject::Agent { agent: id }, view));
        }
        for (pid, view) in preflight_programs {
            attached_programs.insert(pid);
            if !view.is_ended() {
                watched_programs.insert(pid);
                initial_program_views.push((pid, view));
            }
        }
        let convs: Vec<ConversationId> = std::iter::once(final_root)
            .chain(reg.agents.keys().copied())
            .collect();
        for conv_id in convs {
            let live = agent
                .session()
                .snapshot::<Live>(conv_id)
                .await?
                .unwrap_or_default();
            for prog in live.programs {
                if !resume_program_set.contains(&prog.task)
                    && !attached_programs.contains(&prog.task)
                    && let Some(info) = agent.program_task(prog.task).await?
                {
                    attached_programs.insert(prog.task);
                    watched_programs.insert(prog.task);
                    let view = ProgramView::open(agent.conversation(conv_id), info, None).await?;
                    initial_program_views.push((prog.task, view));
                }
            }
        }
    }

    Ok(ServerState {
        root: final_root,
        revision: 0,
        works: BTreeMap::new(),
        initial_chat_views,
        initial_program_views,
        watched_agents,
        idle_agents: HashSet::new(),
        agent_cancels: HashMap::new(),
        watched_programs,
        attached_programs,
        agent_cursors,
        last_skills: HashMap::new(),
    })
}

#[allow(clippy::too_many_arguments)]
async fn handle_bind(
    agent: &Agent,
    state: &mut ServerState,
    cmd_root: ConversationId,
    agent_id: ConversationId,
    request: String,
    session: Option<String>,
    anchor: Option<String>,
    refusal: Option<String>,
    send: &impl Fn(Message),
    chat_futures: &mut ChatFutures,
    program_futures: &mut ProgramFutures,
) -> Result<(), SessionError> {
    let subject = Subject::Agent { agent: agent_id };
    if cmd_root != state.root {
        send(Message::Receipt {
            root: cmd_root,
            subject,
            request,
            accepted: false,
            reason: Some(format!(
                "This command targets conversation {cmd_root}, but conversation {} is open.",
                state.root
            )),
            value: None,
        });
        return Ok(());
    }
    let decision = match (&session, &refusal) {
        (Some(s), None) if !s.trim().is_empty() => BindDecision::Bound {
            session: Some(s.clone()),
            anchor: anchor.clone(),
        },
        (None, Some(reason)) if !reason.trim().is_empty() => BindDecision::Refused {
            reason: reason.clone(),
        },
        _ => {
            send(Message::Receipt {
                root: cmd_root,
                subject,
                request,
                accepted: false,
                reason: Some(format!(
                    "Binding agent {agent_id} requires either a non-empty session or a non-empty refusal, not both."
                )),
                value: None,
            });
            return Ok(());
        }
    };
    let key = format!("bind:{agent_id}:{request}");
    let fp = fingerprint(&json!({
        "type": "bind",
        "agent": agent_id,
        "session": session,
        "anchor": anchor,
        "refusal": refusal,
    }));
    let (receipt, _) = agent
        .execute_work(
            state.root,
            key,
            fp,
            WorkAction::Bind {
                agent: agent_id,
                request: request.clone(),
                decision,
            },
        )
        .await?;
    if receipt.accepted {
        send(Message::Bound {
            root: state.root,
            agent: agent_id,
            session: session.clone(),
            request,
            refusal,
        });
        if session.is_some() {
            state.emit_skills(agent, subject, send).await?;
        }
    } else {
        send(Message::Receipt {
            root: state.root,
            subject,
            request,
            accepted: false,
            reason: receipt.reason,
            value: receipt.value,
        });
    }
    state
        .sync_family_and_watches(agent, send, chat_futures, program_futures)
        .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn handle_work<'a>(
    agent: &'a Agent,
    state: &mut ServerState,
    cmd_root: ConversationId,
    subject: Subject,
    request: String,
    op: Operation,
    send: &impl Fn(Message),
    chat_futures: &mut ChatFutures,
    program_futures: &mut ProgramFutures,
) -> Result<Option<LocalBoxFuture<'a, Result<Vec<Message>, SessionError>>>, SessionError> {
    let reject = |why: String| {
        send(Message::Receipt {
            root: cmd_root,
            subject,
            request: request.clone(),
            accepted: false,
            reason: Some(why),
            value: None,
        });
    };

    if cmd_root != state.root {
        reject(format!(
            "This command targets conversation {cmd_root}, but conversation {} is open.",
            state.root
        ));
        return Ok(None);
    }

    // Resolve and validate subject ownership under `state.root` without mutating storage.
    let (target_conv, target_program) = match subject {
        Subject::Main => (state.root, None),
        Subject::Agent { agent: id } => {
            let reg = agent
                .session()
                .snapshot::<Registry>(state.root)
                .await?
                .unwrap_or_default();
            if !reg.agents.contains_key(&id) {
                reject(format!(
                    "Agent {id} does not belong to conversation {}.",
                    state.root
                ));
                return Ok(None);
            }
            (id, None)
        }
        Subject::Program { program: pid } => {
            let Some(info) = agent.program_task(pid).await? else {
                reject(format!("Program {pid} was not found."));
                return Ok(None);
            };
            if agent.root_of(info.conversation).await? != state.root {
                reject(format!(
                    "Program {pid} does not belong to conversation {}.",
                    state.root
                ));
                return Ok(None);
            }
            (info.conversation, Some(pid))
        }
    };

    // Handle read-only / ephemeral operations directly.
    match &op {
        Operation::PreviewStop { scope } => {
            let stop_scope = match resolve_stop_scope(state.root, subject, target_conv, *scope) {
                Ok(s) => s,
                Err(why) => {
                    reject(why);
                    return Ok(None);
                }
            };
            let preview = agent.preview_stop(stop_scope).await?;
            send(Message::Receipt {
                root: state.root,
                subject,
                request,
                accepted: true,
                reason: None,
                value: Some(json!(preview)),
            });
            return Ok(None);
        }
        Operation::AskBeside { question } => {
            if let Subject::Program { program: pid } = subject {
                reject(format!(
                    "Program {pid} cannot answer side questions (askBeside). Send askBeside to main or an agent."
                ));
                return Ok(None);
            }
            if let Subject::Agent { agent: id } = subject {
                let reg = agent
                    .session()
                    .snapshot::<Registry>(state.root)
                    .await?
                    .unwrap_or_default();
                if let Some(rec) = reg.agents.get(&id) {
                    if rec.archived {
                        reject(format!(
                            "Agent {id} is archived. Restore it before asking a side question."
                        ));
                        return Ok(None);
                    }
                    match &rec.binding {
                        AgentBindingState::Pending { .. } => {
                            reject(format!(
                                "Agent {id} is not ready yet (waiting to be bound). Try again once it starts."
                            ));
                            return Ok(None);
                        }
                        AgentBindingState::Refused { .. } => {
                            reject(format!(
                                "Agent {id} never started because host binding was refused."
                            ));
                            return Ok(None);
                        }
                        AgentBindingState::Bound { .. } => {}
                    }
                }
            }
            send(Message::Receipt {
                root: state.root,
                subject,
                request: request.clone(),
                accepted: true,
                reason: None,
                value: None,
            });
            let chat = agent.conversation(target_conv);
            let root = state.root;
            let question = question.clone();
            let fut = async move { ask_beside(root, subject, &chat, request, question).await }
                .boxed_local();
            return Ok(Some(fut));
        }
        _ => {}
    }

    let fp = fingerprint(&json!({ "op": &op }));
    let is_configure = matches!(op, Operation::Configure { .. });
    let replay_sub_req = match &op {
        Operation::Submit { .. } | Operation::Compact { .. } => Some(request.clone()),
        Operation::Withdraw { original_request } => Some(original_request.clone()),
        _ => None,
    };

    let action = match op {
        Operation::Submit { content, mode } => {
            if let Some(pid) = target_program {
                reject(format!(
                    "Program {pid} cannot accept messages (submit). Send messages to main or an agent."
                ));
                return Ok(None);
            }
            WorkAction::Submit {
                conversation: target_conv,
                input: Input {
                    content,
                    mode,
                    request_id: Some(request.clone()),
                },
            }
        }
        Operation::Withdraw { original_request } => {
            if let Some(pid) = target_program {
                reject(format!("Program {pid} has no queued messages to withdraw."));
                return Ok(None);
            }
            WorkAction::Withdraw {
                conversation: target_conv,
                original_request,
            }
        }
        Operation::Configure { setup } => {
            if let Some(pid) = target_program {
                reject(format!(
                    "Program {pid} cannot be reconfigured (configure). Configure main or an agent instead."
                ));
                return Ok(None);
            }
            let is_every = setup.free_tools.iter().any(|tool| tool == EVERY_TOOL);
            WorkAction::Configure {
                conversation: target_conv,
                cwd: setup.cwd,
                model: setup.model,
                effort: setup.effort,
                instructions: setup.instructions,
                free_tools: (!is_every).then_some(setup.free_tools),
            }
        }
        Operation::Compact { instructions } => {
            if let Some(pid) = target_program {
                reject(format!(
                    "Program {pid} cannot be compacted (compact). Compact main or an agent instead."
                ));
                return Ok(None);
            }
            WorkAction::Compact {
                conversation: target_conv,
                wanted: Compact {
                    instructions,
                    request_id: Some(request.clone()),
                },
            }
        }
        Operation::Continue => {
            if let Some(pid) = target_program {
                reject(format!(
                    "Program {pid} cannot be continued (continue). Continue main or an agent instead."
                ));
                return Ok(None);
            }
            WorkAction::Continue {
                conversation: target_conv,
            }
        }
        Operation::Decide {
            call,
            task,
            decision,
        } => WorkAction::Decide {
            conversation: target_conv,
            program: target_program,
            call,
            task,
            decision,
        },
        Operation::Stop { expected_run } => match target_program {
            Some(pid) => WorkAction::StopProgram {
                conversation: target_conv,
                program: pid,
                expected_run,
            },
            None => WorkAction::StopConversation {
                conversation: target_conv,
                expected_run,
            },
        },
        Operation::Move => {
            let Some(pid) = target_program else {
                reject(
                    "Only a running program can be moved to the background (move requires a program subject)."
                        .into(),
                );
                return Ok(None);
            };
            WorkAction::MoveProgram {
                conversation: target_conv,
                program: pid,
            }
        }
        Operation::Archive => {
            let Subject::Agent { agent: id } = subject else {
                reject(
                    "Only a helper agent can be archived (archive requires an agent subject)."
                        .into(),
                );
                return Ok(None);
            };
            WorkAction::ArchiveAgent { target: id }
        }
        Operation::Restore { name } => {
            let Subject::Agent { agent: id } = subject else {
                reject(
                    "Only a helper agent can be restored (restore requires an agent subject)."
                        .into(),
                );
                return Ok(None);
            };
            WorkAction::RestoreAgent { target: id, name }
        }
        Operation::StopGroup {
            scope,
            expected,
            selected,
        } => {
            let stop_scope = match resolve_stop_scope(state.root, subject, target_conv, scope) {
                Ok(s) => s,
                Err(why) => {
                    reject(why);
                    return Ok(None);
                }
            };
            let reg = agent
                .session()
                .snapshot::<Registry>(state.root)
                .await?
                .unwrap_or_default();
            let mut expected_targets = Vec::with_capacity(expected.len());
            for entry in expected {
                match entry.subject {
                    Subject::Main => {
                        expected_targets.push(ExpectedStopTarget::Conversation {
                            conversation: state.root,
                            run: entry.run,
                        });
                    }
                    Subject::Agent { agent: id } => {
                        if !reg.agents.contains_key(&id) {
                            reject(format!(
                                "Nothing was stopped because expected agent {id} does not belong to conversation {}.",
                                state.root
                            ));
                            return Ok(None);
                        }
                        expected_targets.push(ExpectedStopTarget::Conversation {
                            conversation: id,
                            run: entry.run,
                        });
                    }
                    Subject::Program { program: pid } => {
                        let Some(info) = agent.program_task(pid).await? else {
                            if entry.run.is_none() {
                                continue;
                            }
                            reject(format!(
                                "Nothing was stopped because expected program {pid} was not found."
                            ));
                            return Ok(None);
                        };
                        if agent.root_of(info.conversation).await? != state.root {
                            reject(format!(
                                "Nothing was stopped because expected program {pid} does not belong to conversation {}.",
                                state.root
                            ));
                            return Ok(None);
                        }
                        expected_targets.push(ExpectedStopTarget::Program {
                            conversation: info.conversation,
                            program: pid,
                            run: entry.run,
                        });
                    }
                }
            }
            WorkAction::StopGroup {
                selection: StopSelection {
                    scope: stop_scope,
                    agents: selected,
                },
                expected: expected_targets,
            }
        }
        Operation::PreviewStop { .. } | Operation::AskBeside { .. } => unreachable!(),
    };

    let key = format!("{}:{request}", subject.receipt_key());
    let (receipt, outcome) = agent.execute_work(state.root, key, fp, action).await?;

    send(Message::Receipt {
        root: state.root,
        subject,
        request: request.clone(),
        accepted: receipt.accepted,
        reason: receipt.reason,
        value: receipt.value,
    });

    // Emit Submission frames for affected user/compact requests (including withdrawn drafts on
    // Stop / StopGroup / Archive and idempotent replays of Submit / Compact / Withdraw).
    let mut emitted_subs = HashSet::new();
    for (conv_id, req_id) in outcome.submission_updates {
        if emitted_subs.insert((conv_id, req_id.clone())) {
            emit_submission(agent, state.root, conv_id, req_id, send).await?;
        }
    }
    if outcome.replayed
        && receipt.accepted
        && let Some(req_id) = replay_sub_req
        && emitted_subs.insert((target_conv, req_id.clone()))
    {
        emit_submission(agent, state.root, target_conv, req_id, send).await?;
    }

    if is_configure && receipt.accepted {
        state.emit_skills(agent, subject, send).await?;
    }

    state
        .sync_family_and_watches(agent, send, chat_futures, program_futures)
        .await?;
    Ok(None)
}

fn resolve_stop_scope(
    root: ConversationId,
    subject: Subject,
    target_conv: ConversationId,
    scope: Option<PreviewScope>,
) -> Result<StopScope, String> {
    match (subject, scope) {
        (Subject::Program { program }, None | Some(PreviewScope::Turn)) => Ok(StopScope::Program {
            conversation: target_conv,
            program,
        }),
        (Subject::Program { .. }, Some(PreviewScope::Family)) => Err(
            "Stopping the whole conversation family (scope: family) must target the main conversation."
                .into(),
        ),
        (Subject::Agent { agent }, None | Some(PreviewScope::Turn)) => Ok(StopScope::Turn {
            conversation: agent,
        }),
        (Subject::Agent { .. }, Some(PreviewScope::Family)) => Err(
            "Stopping the whole conversation family (scope: family) must target the main conversation."
                .into(),
        ),
        (Subject::Main, None | Some(PreviewScope::Turn)) => {
            Ok(StopScope::Turn { conversation: root })
        }
        (Subject::Main, Some(PreviewScope::Family)) => Ok(StopScope::Family { root }),
    }
}

async fn emit_submission(
    agent: &Agent,
    root: ConversationId,
    conv_id: ConversationId,
    request: String,
    send: &impl Fn(Message),
) -> Result<(), SessionError> {
    let chat = agent.conversation(conv_id);
    let submission = chat.submission(&request).await?;
    if let Some(SubmissionProgress::Input(progress)) = submission.map(|s| s.progress) {
        let subject = if conv_id == root {
            Subject::Main
        } else {
            Subject::Agent { agent: conv_id }
        };
        send(Message::Stream {
            root,
            subject,
            frame: Frame::Submission { request, progress },
        });
    }
    Ok(())
}

async fn ask_beside(
    root: ConversationId,
    subject: Subject,
    chat: &Conversation,
    request: String,
    question: String,
) -> Result<Vec<Message>, SessionError> {
    let beside = chat.ask_beside(question).await?;
    let end = match beside.answer {
        Ok(text) => BesideEnd::Answered { text },
        Err(why) => BesideEnd::Failed { why },
    };
    let usage = beside.usage;
    Ok(vec![Message::Stream {
        root,
        subject,
        frame: Frame::Beside {
            request,
            end,
            usage,
        },
    }])
}

async fn build_family(
    agent: &Agent,
    root: ConversationId,
) -> Result<BTreeMap<Subject, Work>, SessionError> {
    Ok(build_family_snapshot(agent, root).await?.0)
}

async fn build_family_snapshot(
    agent: &Agent,
    root: ConversationId,
) -> Result<
    (
        BTreeMap<Subject, Work>,
        Registry,
        Vec<(ConversationId, TaskId)>,
    ),
    SessionError,
> {
    let mut works = BTreeMap::new();
    let mut live_programs = Vec::new();
    let reg = agent
        .session()
        .snapshot::<Registry>(root)
        .await?
        .unwrap_or_default();

    // Main conversation work item.
    let main_live = agent
        .session()
        .snapshot::<Live>(root)
        .await?
        .unwrap_or_default();
    let main_settings = agent.conversation(root).settings().await?;
    let main_session = agent.main_actor(root).await?.map(|a: MainActor| a.session);
    works.insert(
        Subject::Main,
        work_for_conversation(
            Subject::Main,
            root,
            main_session,
            None,
            "main".into(),
            reg.root_archived,
            None,
            &main_live,
            &main_settings,
        ),
    );
    for prog in &main_live.programs {
        live_programs.push((root, prog.task));
        works.insert(
            Subject::Program { program: prog.task },
            work_for_program(root, prog),
        );
    }

    // Registered subagents and their active programs.
    for (&id, rec) in &reg.agents {
        let live = agent
            .session()
            .snapshot::<Live>(id)
            .await?
            .unwrap_or_default();
        let settings = agent.conversation(id).settings().await?;
        works.insert(
            Subject::Agent { agent: id },
            work_for_registered_agent(id, rec, &live, &settings),
        );
        for prog in &live.programs {
            live_programs.push((id, prog.task));
            works.insert(
                Subject::Program { program: prog.task },
                work_for_program(id, prog),
            );
        }
    }

    Ok((works, reg, live_programs))
}

fn work_for_registered_agent(
    id: ConversationId,
    rec: &AgentRecord,
    live: &Live,
    settings: &Settings,
) -> Work {
    let (session, bind_override) = match &rec.binding {
        AgentBindingState::Pending { request, .. } => (
            None,
            Some((WorkPhase::Binding, Some(request.clone()), None)),
        ),
        AgentBindingState::Bound { session, .. } => (session.clone(), None),
        AgentBindingState::Refused { reason } => {
            (None, Some((WorkPhase::Refused, None, Some(reason.clone()))))
        }
    };
    let origin = origin_of(rec);
    work_for_conversation(
        Subject::Agent { agent: id },
        rec.parent,
        session,
        origin,
        rec.name.clone(),
        rec.archived,
        bind_override,
        live,
        settings,
    )
}

#[allow(clippy::too_many_arguments)]
fn work_for_conversation(
    subject: Subject,
    owner: ConversationId,
    session: Option<String>,
    origin: Option<WorkOrigin>,
    title: String,
    archived: bool,
    binding_state: Option<(WorkPhase, Option<String>, Option<String>)>,
    live: &Live,
    settings: &Settings,
) -> Work {
    let holds: Vec<HoldRef> = match &live.run {
        Some(run) => live
            .tools
            .iter()
            .filter(|slot| slot.status == SlotStatus::Asking)
            .map(|slot| HoldRef {
                call: call_id(run.task, &slot.call),
                task: slot.task,
            })
            .collect(),
        None => Vec::new(),
    };
    let run = live.run.as_ref().map(|r| r.origin.unwrap_or(r.task));
    let (model, effort) = match live.run.as_ref().and_then(|r| r.frozen.as_ref()) {
        Some(frozen) => (
            frozen.model.as_ref().map(ToString::to_string),
            frozen.effort.clone(),
        ),
        None => (
            settings.model.as_ref().map(ToString::to_string),
            settings.effort.clone(),
        ),
    };
    let (phase, bind_request, error) = if let Some((p, req, err)) = binding_state {
        (p, req, err)
    } else if !holds.is_empty() {
        (WorkPhase::Asking, None, None)
    } else if live.run.is_some() {
        (WorkPhase::Working, None, None)
    } else if archived {
        (WorkPhase::Archived, None, None)
    } else if let Some(failure) = &live.failure {
        (WorkPhase::Failed, None, failure.detail.clone())
    } else {
        (WorkPhase::Idle, None, None)
    };
    Work {
        subject,
        session,
        owner,
        origin,
        title,
        phase,
        run,
        archived,
        model,
        effort,
        holds,
        error,
        bind_request,
    }
}

fn work_for_program_info(info: &attnx_agent::ProgramTaskInfo) -> Work {
    let title = info
        .description
        .clone()
        .unwrap_or_else(|| info.call.name.clone());
    let phase = if info.background {
        WorkPhase::Background
    } else {
        WorkPhase::Foreground
    };
    Work {
        subject: Subject::Program { program: info.task },
        session: None,
        owner: info.conversation,
        origin: Some(WorkOrigin {
            generation: info.generation,
            call: info.call.id.clone(),
            program: None,
        }),
        title,
        phase,
        run: Some(info.task),
        archived: false,
        model: None,
        effort: None,
        holds: Vec::new(),
        error: None,
        bind_request: None,
    }
}

fn work_for_program(owner: ConversationId, prog: &LiveProgram) -> Work {
    let mut holds = Vec::new();
    if prog.status == SlotStatus::Asking {
        holds.push(HoldRef {
            call: call_id(prog.generation, &prog.call),
            task: prog.task,
        });
    }
    for slot in &prog.slots {
        if slot.status == SlotStatus::Asking {
            holds.push(HoldRef {
                call: call_id(prog.generation, &slot.call),
                task: slot.task,
            });
        }
    }
    let phase = if !holds.is_empty() {
        WorkPhase::Asking
    } else {
        match prog.state {
            ProgramState::Foreground => WorkPhase::Foreground,
            ProgramState::Background => WorkPhase::Background,
        }
    };
    let title = prog.description.clone().unwrap_or_else(|| {
        if prog.name == "codemode" {
            "code mode program".into()
        } else {
            format!("{} program", prog.name)
        }
    });
    Work {
        subject: Subject::Program { program: prog.task },
        session: None,
        owner,
        origin: Some(WorkOrigin {
            generation: prog.generation,
            call: prog.call.clone(),
            program: None,
        }),
        title,
        phase,
        run: Some(prog.task),
        archived: false,
        model: None,
        effort: None,
        holds,
        error: None,
        bind_request: None,
    }
}

fn origin_of(rec: &AgentRecord) -> Option<WorkOrigin> {
    Some(WorkOrigin {
        generation: rec.origin_generation?,
        call: rec.origin_call.clone()?,
        program: rec.origin_program,
    })
}

fn read(line: &str) -> Result<Command, SessionError> {
    serde_json::from_str(line).or_else(|error| rejected(format!("Could not read command: {error}")))
}

fn rejected<T>(why: impl Into<String>) -> Result<T, SessionError> {
    Err(SessionError::Rejected(why.into()))
}

async fn configure(agent: &Agent, chat: &Conversation, setup: Setup) -> Result<(), SessionError> {
    chat.configure(|settings: &mut Settings| {
        let Setup {
            cwd,
            model,
            effort,
            instructions,
            free_tools,
        } = setup;
        settings.cwd = cwd;
        settings.model = model.or_else(|| agent.first_model());
        settings.effort = effort;
        settings.instructions = instructions;
        let is_every = free_tools.iter().any(|tool| tool == EVERY_TOOL);
        settings.free_tools = (!is_every).then_some(free_tools);
    })
    .await
}

/// Deterministic SHA-256 hex digest of a canonical JSON payload, used to detect conflicting reuse
/// of a command `request` ID without storing large payloads.
fn fingerprint(value: &Value) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(canonical_json(value).as_bytes());
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn canonical_json(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by_key(|(k, _)| *k);
            let mut s = String::from("{");
            for (i, (k, v)) in entries.into_iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                s.push_str(&serde_json::to_string(k).expect("key string"));
                s.push(':');
                s.push_str(&canonical_json(v));
            }
            s.push('}');
            s
        }
        Value::Array(items) => {
            let mut s = String::from("[");
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                s.push_str(&canonical_json(item));
            }
            s.push(']');
            s
        }
        other => serde_json::to_string(other).expect("primitive JSON"),
    }
}
