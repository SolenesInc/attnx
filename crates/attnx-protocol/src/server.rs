use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::pin::pin;
use std::rc::Rc;

use attnx_agent::{
    Agent, AgentBindingState, AgentRecord, BindDecision, Compact, Conversation, CreateOutcome,
    CreateSetup, ExpectedStopTarget, Input, Live, LiveProgram, MainActor, ProgramState, Registry,
    Settings, Skill, SlotStatus, StopScope, StopSelection, WorkAction,
};
use attnx_kernel::{
    ConversationId, ConversationQuery, Document as _, EntryId, EntryQuery, InputProgress,
    ScanOrder, SessionChanges, SessionError, SubmissionProgress, TaskId,
};
use futures::channel::oneshot;
use futures::future::{Either, LocalBoxFuture, pending, select};
use futures::stream::{FuturesUnordered, LocalBoxStream};
use futures::{FutureExt, Stream, StreamExt};
use serde_json::{Value, json};

use crate::program_view::ProgramView;
use crate::view::{Frames, View, call_id, is_program_owned};
use crate::wire::{
    AuthConfig, BesideEnd, Command, ForkSpec, Frame, HoldRef, Item, McpConfig, Message, Operation,
    PreviewScope, Setup, Subject, VERSION, Work, WorkOrigin, WorkPhase,
};

const EVERY_TOOL: &str = "*";
const REGISTRY_DOCUMENT_KINDS: &[&str] =
    &[Registry::KIND, Live::KIND, Settings::KIND, MainActor::KIND];
/// Yield interval while scanning conversations/entries during initial `SubscribeProfile` or
/// multi-conversation incremental registry syncs so streaming chats and `Ping` never stall.
const REGISTRY_YIELD_EVERY: usize = 32;

/// Host hook for live credential, catalog, and MCP server configuration updates.
pub trait ConfigHandler {
    /// Applies any provided `auth`, `catalog`, and/or `mcp` updates without interrupting active
    /// turns. Returns `Err(reason)` if the config payload is invalid, leaving current config
    /// intact. MCP connections proceed asynchronously after this returns.
    fn apply(
        &self,
        auth: Option<AuthConfig>,
        catalog: Option<Value>,
        mcp: Option<McpConfig>,
    ) -> Result<(), String>;

    /// Current active MCP startup/configuration problems to report to newly connected clients.
    fn problems(&self) -> Vec<(String, String)> {
        Vec::new()
    }

    /// Retries any previously failed MCP server connections (called when a client sends `Hello`).
    fn retry_failed(&self) {}
}

/// Default no-op configuration handler for hosts without live config updates.
pub struct NoConfig;

impl ConfigHandler for NoConfig {
    fn apply(
        &self,
        _auth: Option<AuthConfig>,
        _catalog: Option<Value>,
        _mcp: Option<McpConfig>,
    ) -> Result<(), String> {
        Ok(())
    }
}

/// One client connection fed into [`serve_profile`].
pub struct ClientConnection {
    pub lines: LocalBoxStream<'static, String>,
    pub send: Rc<dyn Fn(Message)>,
}

/// Ordering lane for non-blocking per-connection command execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Lane {
    /// `Create`, `UpdateConfig`, `SubscribeProfile` — ordered per connection.
    Control(u64),
    /// `Follow`, `FollowProgram`, `Leave`, `Bind`, `Work` — ordered per `(connection, subject)`.
    Subject(u64, Subject),
    /// `Prune` — runs off the main event loop and never blocks other commands or streams.
    Prune(u64),
}

enum CommandEffect<'a> {
    None,
    FollowedChat {
        conversation: ConversationId,
        view: View,
        skills: Vec<Skill>,
    },
    FollowedProgram {
        program: TaskId,
        view: ProgramView,
    },
    Left {
        subject: Subject,
    },
    RefreshSkills {
        conversation: ConversationId,
        skills: Vec<Skill>,
    },
    WorkDone {
        submissions: Vec<(ConversationId, String, InputProgress)>,
        refresh_skills: Option<(ConversationId, Vec<Skill>)>,
        beside: Option<BesideFuture<'a>>,
    },
    Pruned {
        deleted: Vec<ConversationId>,
    },
}

struct RegistrySyncResult {
    cache: RegistryCache,
    is_initial: bool,
    changed: Vec<Work>,
    removed: Vec<Subject>,
    rejections: Vec<String>,
}

type ChatEvent = (u64, u64, ConversationId, View, Result<Frames, SessionError>);
type ProgramEvent = (u64, u64, TaskId, ProgramView, Result<Frames, SessionError>);
type LineFuture = LocalBoxFuture<'static, (u64, Option<String>, LocalBoxStream<'static, String>)>;
type CommandFuture<'a> = LocalBoxFuture<'a, (Lane, u64, Result<CommandEffect<'a>, SessionError>)>;
type RegistrySyncFuture<'a> = LocalBoxFuture<'a, Result<RegistrySyncResult, SessionError>>;
type ChatFuture = LocalBoxFuture<'static, Option<ChatEvent>>;
type ProgramFuture = LocalBoxFuture<'static, Option<ProgramEvent>>;
type BesideFuture<'a> = LocalBoxFuture<'a, (u64, Result<Vec<Message>, SessionError>)>;
type SkillsFuture<'a> = LocalBoxFuture<'a, (u64, ConversationId, Result<Vec<Skill>, SessionError>)>;

/// Yields once through the host clock so timers, streaming views, `Ping`, and sibling tasks get a
/// turn on single-threaded executors (including `tokio::task::LocalSet`) during multi-item reads.
async fn yield_now(agent: &Agent) {
    agent.session().sleep_until(0).await;
}

/// Thin single-connection adapter without live config or external broadcast events.
pub async fn serve(
    agent: &Agent,
    lines: impl Stream<Item = String> + 'static,
    send: impl Fn(Message) + 'static,
) -> Result<(), SessionError> {
    serve_one(agent, &NoConfig, lines, send, futures::stream::pending()).await
}

/// Thin single-connection adapter (used by `--stdio`) with live config and external events.
pub async fn serve_one(
    agent: &Agent,
    config: &dyn ConfigHandler,
    lines: impl Stream<Item = String> + 'static,
    send: impl Fn(Message) + 'static,
    external: impl Stream<Item = Message>,
) -> Result<(), SessionError> {
    let conn = ClientConnection {
        lines: lines.boxed_local(),
        send: Rc::new(send),
    };
    serve_profile(
        agent,
        config,
        futures::stream::once(futures::future::ready(conn)),
        external,
    )
    .await
}

/// Serves all connections to a profile's `Agent` until `connections` closes and every client has
/// disconnected, or until the session fails with a fatal storage error (`Corrupt`, `Failed`, or
/// `Closed`).
///
/// Drives `agent.runner().serve()` cooperatively on the same single-threaded event loop, answers
/// `Command::Ping` directly on that loop, runs mutating commands and `Prune` beside the loop on
/// ordered per-subject / per-connection lanes, and updates `ProfileRegistry` incrementally so
/// streaming chats never stall. Never calls `stop_others`.
pub async fn serve_profile(
    agent: &Agent,
    config: &dyn ConfigHandler,
    connections: impl Stream<Item = ClientConnection>,
    external: impl Stream<Item = Message>,
) -> Result<(), SessionError> {
    let mut connections = pin!(connections);
    let mut external = pin!(external);
    let mut connections_ended = false;
    let mut external_ended = false;
    let mut next_conn_id: u64 = 1;
    let mut next_follow_id: u64 = 1;

    let mut clients: HashMap<u64, ClientState> = HashMap::new();
    let mut registry = ProfileRegistry::default();
    let mut registry_sync: Option<RegistrySyncFuture<'_>> = None;
    let mut change_watch = agent.session().watch_changes(REGISTRY_DOCUMENT_KINDS);

    let mut lane_queues: HashMap<Lane, VecDeque<Command>> = HashMap::new();
    let mut busy_lanes: HashSet<Lane> = HashSet::new();

    let mut client_lines: FuturesUnordered<LineFuture> = FuturesUnordered::new();
    let mut command_futures: FuturesUnordered<CommandFuture<'_>> = FuturesUnordered::new();
    let mut chat_futures: FuturesUnordered<ChatFuture> = FuturesUnordered::new();
    let mut program_futures: FuturesUnordered<ProgramFuture> = FuturesUnordered::new();
    let mut questions: FuturesUnordered<BesideFuture<'_>> = FuturesUnordered::new();
    let mut skill_futures: FuturesUnordered<SkillsFuture<'_>> = FuturesUnordered::new();

    let talk = async {
        loop {
            if connections_ended && clients.is_empty() && command_futures.is_empty() {
                return Ok::<_, SessionError>(());
            }

            let next_conn = async {
                if connections_ended {
                    pending().await
                } else {
                    connections.next().await
                }
            };
            let next_ext = async {
                if external_ended {
                    pending().await
                } else {
                    external.next().await
                }
            };
            let next_line = async {
                match client_lines.next().await {
                    Some(ev) => ev,
                    None => pending().await,
                }
            };
            let next_cmd = async {
                match command_futures.next().await {
                    Some(ev) => ev,
                    None => pending().await,
                }
            };
            let next_reg_sync = async {
                match &mut registry_sync {
                    Some(fut) => fut.await,
                    None => pending().await,
                }
            };
            let next_chat = async {
                match chat_futures.next().await {
                    Some(ev) => ev,
                    None => pending().await,
                }
            };
            let next_prog = async {
                match program_futures.next().await {
                    Some(ev) => ev,
                    None => pending().await,
                }
            };
            let next_question = async {
                match questions.next().await {
                    Some(ev) => ev,
                    None => pending().await,
                }
            };
            let next_skills = async {
                match skill_futures.next().await {
                    Some(ev) => ev,
                    None => pending().await,
                }
            };

            enum Event<'a> {
                NewConn(Option<ClientConnection>),
                External(Option<Message>),
                Line(u64, Option<String>, LocalBoxStream<'static, String>),
                CommandDone(Lane, u64, Result<CommandEffect<'a>, SessionError>),
                Changes(Result<SessionChanges, SessionError>),
                RegistrySyncDone(Result<RegistrySyncResult, SessionError>),
                Chat(Option<ChatEvent>),
                Program(Option<ProgramEvent>),
                Beside(u64, Result<Vec<Message>, SessionError>),
                Skills(u64, ConversationId, Result<Vec<Skill>, SessionError>),
            }

            let event = {
                let f_conn = pin!(next_conn);
                let f_ext = pin!(next_ext);
                let f_line = pin!(next_line);
                let f_cmd = pin!(next_cmd);
                let f_chg = pin!(change_watch.next());
                let f_reg = pin!(next_reg_sync);
                let f_chat = pin!(next_chat);
                let f_prog = pin!(next_prog);
                let f_q = pin!(next_question);
                let f_sk = pin!(next_skills);

                let g1 = select(select(f_conn, f_ext), select(f_line, f_cmd));
                let g2 = select(f_chg, f_reg);
                let g3 = select(select(f_chat, f_prog), select(f_q, f_sk));
                match select(select(g1, g2), g3).await {
                    Either::Left((
                        Either::Left((Either::Left((Either::Left((c, _)), _)), _)),
                        _,
                    )) => Event::NewConn(c),
                    Either::Left((
                        Either::Left((Either::Left((Either::Right((m, _)), _)), _)),
                        _,
                    )) => Event::External(m),
                    Either::Left((
                        Either::Left((Either::Right((Either::Left(((id, l, s), _)), _)), _)),
                        _,
                    )) => Event::Line(id, l, s),
                    Either::Left((
                        Either::Left((Either::Right((Either::Right(((lane, id, res), _)), _)), _)),
                        _,
                    )) => Event::CommandDone(lane, id, res),
                    Either::Left((Either::Right((Either::Left((ch, _)), _)), _)) => {
                        Event::Changes(ch)
                    }
                    Either::Left((Either::Right((Either::Right((rs, _)), _)), _)) => {
                        Event::RegistrySyncDone(rs)
                    }
                    Either::Right((Either::Left((Either::Left((chat, _)), _)), _)) => {
                        Event::Chat(chat)
                    }
                    Either::Right((Either::Left((Either::Right((prog, _)), _)), _)) => {
                        Event::Program(prog)
                    }
                    Either::Right((Either::Right((Either::Left(((id, ans), _)), _)), _)) => {
                        Event::Beside(id, ans)
                    }
                    Either::Right((Either::Right((Either::Right(((id, cid, sk), _)), _)), _)) => {
                        Event::Skills(id, cid, sk)
                    }
                }
            };

            match event {
                Event::NewConn(None) => {
                    connections_ended = true;
                }
                Event::NewConn(Some(conn)) => {
                    let conn_id = next_conn_id;
                    next_conn_id += 1;
                    clients.insert(conn_id, ClientState::new(conn.send));
                    client_lines.push(drive_line(conn_id, conn.lines));
                }
                Event::External(None) => {
                    external_ended = true;
                }
                Event::External(Some(msg)) => {
                    for client in clients.values() {
                        if client.hello_done {
                            (client.send)(msg.clone());
                        }
                    }
                }
                Event::Line(conn_id, None, _) => {
                    disconnect_client(conn_id, &mut clients, &mut registry, &mut lane_queues);
                }
                Event::Line(conn_id, Some(line), stream) => {
                    let keep_open = handle_incoming_line(
                        agent,
                        config,
                        conn_id,
                        &line,
                        &mut clients,
                        &mut registry,
                        &mut registry_sync,
                        &mut lane_queues,
                        &mut busy_lanes,
                        &mut command_futures,
                    )?;
                    if keep_open && clients.contains_key(&conn_id) {
                        client_lines.push(drive_line(conn_id, stream));
                    } else {
                        disconnect_client(conn_id, &mut clients, &mut registry, &mut lane_queues);
                    }
                }
                Event::CommandDone(lane, conn_id, res) => {
                    let effect = res?;
                    apply_command_effect(
                        conn_id,
                        effect,
                        &mut next_follow_id,
                        &mut clients,
                        &mut chat_futures,
                        &mut program_futures,
                        &mut questions,
                    );
                    advance_lane(
                        agent,
                        config,
                        lane,
                        conn_id,
                        &clients,
                        &mut registry,
                        &mut registry_sync,
                        &mut lane_queues,
                        &mut busy_lanes,
                        &mut command_futures,
                    );
                }
                Event::Changes(changes) => {
                    let changes = changes?;
                    registry.merge_changes(changes);
                    maybe_start_registry_sync(agent, &mut registry, &mut registry_sync);
                }
                Event::RegistrySyncDone(res) => {
                    registry_sync = None;
                    let synced = res?;
                    registry.finish_sync(synced, &clients);
                    maybe_start_registry_sync(agent, &mut registry, &mut registry_sync);
                }
                Event::Chat(None) => {}
                Event::Chat(Some((conn_id, follow_id, conv_id, view, res))) => {
                    // Always check whether this event still belongs to the active follow before
                    // touching client state — a Leave or re-Follow invalidates any older view that
                    // had already finished its step before cancellation took effect.
                    let is_current = clients.get(&conn_id).is_some_and(|c| {
                        c.followed_chats
                            .get(&conv_id)
                            .is_some_and(|(id, _)| *id == follow_id)
                    });
                    let frames = match res {
                        Ok(frames) => frames,
                        Err(SessionError::Rejected(_)) => {
                            if is_current && let Some(client) = clients.get_mut(&conn_id) {
                                client.followed_chats.remove(&conv_id);
                                client.last_skills.remove(&conv_id);
                            }
                            continue;
                        }
                        Err(fatal) => return Err(fatal),
                    };
                    if !is_current {
                        continue;
                    }
                    let Some(client) = clients.get_mut(&conn_id) else {
                        continue;
                    };
                    let saw_end = frames.iter().any(|frame| {
                        matches!(
                            frame,
                            Frame::Item {
                                item: Item::End(_),
                                ..
                            }
                        )
                    });
                    let send = client.send.clone();
                    let subject = Subject::Conversation {
                        conversation: conv_id,
                    };
                    for frame in frames {
                        send(Message::Stream { subject, frame });
                    }
                    if saw_end {
                        let chat = agent.conversation(conv_id);
                        skill_futures.push(
                            async move { (conn_id, conv_id, chat.skills().await) }.boxed_local(),
                        );
                    }
                    client.rearm_chat_view(conn_id, follow_id, conv_id, view, &mut chat_futures);
                }
                Event::Program(None) => {}
                Event::Program(Some((conn_id, follow_id, pid, view, res))) => {
                    let is_current = clients.get(&conn_id).is_some_and(|c| {
                        c.followed_programs
                            .get(&pid)
                            .is_some_and(|(id, _)| *id == follow_id)
                    });
                    let frames = match res {
                        Ok(frames) => frames,
                        Err(SessionError::Rejected(_)) => {
                            if is_current && let Some(client) = clients.get_mut(&conn_id) {
                                client.followed_programs.remove(&pid);
                            }
                            continue;
                        }
                        Err(fatal) => return Err(fatal),
                    };
                    if !is_current {
                        continue;
                    }
                    let Some(client) = clients.get_mut(&conn_id) else {
                        continue;
                    };
                    let terminal = view.is_terminal_caught_up();
                    let send = client.send.clone();
                    let subject = Subject::Program { program: pid };
                    for frame in frames {
                        send(Message::Stream { subject, frame });
                    }
                    if terminal {
                        client.followed_programs.remove(&pid);
                    } else {
                        client.rearm_program_view(
                            conn_id,
                            follow_id,
                            pid,
                            view,
                            &mut program_futures,
                        );
                    }
                }
                Event::Beside(conn_id, res) => {
                    let msgs = res?;
                    if let Some(client) = clients.get(&conn_id) {
                        for msg in msgs {
                            (client.send)(msg);
                        }
                    }
                }
                Event::Skills(conn_id, conv_id, res) => match res {
                    Ok(skills) => {
                        if let Some(client) = clients.get_mut(&conn_id)
                            && client.followed_chats.contains_key(&conv_id)
                        {
                            emit_skills_if_changed(client, conv_id, skills);
                        }
                    }
                    Err(SessionError::Rejected(_)) => {}
                    Err(fatal) => return Err(fatal),
                },
            }
        }
    };

    match select(pin!(talk), pin!(agent.runner().serve())).await {
        Either::Left((done, _)) => done,
        Either::Right((ended, _)) => Err(ended),
    }
}

struct ClientState {
    hello_done: bool,
    send: Rc<dyn Fn(Message)>,
    followed_chats: HashMap<ConversationId, (u64, oneshot::Sender<()>)>,
    followed_programs: HashMap<TaskId, (u64, oneshot::Sender<()>)>,
    last_skills: HashMap<ConversationId, Vec<Skill>>,
}

impl ClientState {
    fn new(send: Rc<dyn Fn(Message)>) -> Self {
        Self {
            hello_done: false,
            send,
            followed_chats: HashMap::new(),
            followed_programs: HashMap::new(),
            last_skills: HashMap::new(),
        }
    }

    fn start_chat_view(
        &mut self,
        conn_id: u64,
        follow_id: u64,
        conv_id: ConversationId,
        view: View,
        chat_futures: &mut FuturesUnordered<ChatFuture>,
    ) {
        let (tx, rx) = oneshot::channel();
        self.followed_chats.insert(conv_id, (follow_id, tx));
        chat_futures.push(drive_chat_view(conn_id, follow_id, conv_id, view, rx));
    }

    fn rearm_chat_view(
        &mut self,
        conn_id: u64,
        follow_id: u64,
        conv_id: ConversationId,
        view: View,
        chat_futures: &mut FuturesUnordered<ChatFuture>,
    ) {
        self.start_chat_view(conn_id, follow_id, conv_id, view, chat_futures);
    }

    fn start_program_view(
        &mut self,
        conn_id: u64,
        follow_id: u64,
        pid: TaskId,
        view: ProgramView,
        program_futures: &mut FuturesUnordered<ProgramFuture>,
    ) {
        let (tx, rx) = oneshot::channel();
        self.followed_programs.insert(pid, (follow_id, tx));
        program_futures.push(drive_program_view(conn_id, follow_id, pid, view, rx));
    }

    fn rearm_program_view(
        &mut self,
        conn_id: u64,
        follow_id: u64,
        pid: TaskId,
        view: ProgramView,
        program_futures: &mut FuturesUnordered<ProgramFuture>,
    ) {
        self.start_program_view(conn_id, follow_id, pid, view, program_futures);
    }
}

fn disconnect_client(
    conn_id: u64,
    clients: &mut HashMap<u64, ClientState>,
    registry: &mut ProfileRegistry,
    lane_queues: &mut HashMap<Lane, VecDeque<Command>>,
) {
    clients.remove(&conn_id);
    registry.subscribers.remove(&conn_id);
    registry
        .pending_subscribers
        .retain(|(id, _)| *id != conn_id);
    lane_queues.retain(|lane, _| match lane {
        Lane::Control(id) | Lane::Subject(id, _) | Lane::Prune(id) => *id != conn_id,
    });
}

#[derive(Default)]
struct RegistryCache {
    works: BTreeMap<Subject, Work>,
    registries: HashMap<ConversationId, Registry>,
    root_of_conv: HashMap<ConversationId, ConversationId>,
    programs_of_conv: HashMap<ConversationId, BTreeSet<TaskId>>,
}

impl RegistryCache {
    fn remove_conversation(
        &mut self,
        conv_id: ConversationId,
        removed: &mut BTreeSet<Subject>,
        changed: &mut BTreeMap<Subject, Work>,
    ) {
        let sub = Subject::Conversation {
            conversation: conv_id,
        };
        if self.works.remove(&sub).is_some() {
            removed.insert(sub);
        }
        changed.remove(&sub);
        if let Some(progs) = self.programs_of_conv.remove(&conv_id) {
            for pid in progs {
                let psub = Subject::Program { program: pid };
                if self.works.remove(&psub).is_some() {
                    removed.insert(psub);
                }
                changed.remove(&psub);
            }
        }
        self.registries.remove(&conv_id);
        if let Some(root) = self.root_of_conv.remove(&conv_id)
            && root != conv_id
            && let Some(reg) = self.registries.get_mut(&root)
        {
            reg.agents.remove(&conv_id);
        }
    }

    fn upsert_work(
        &mut self,
        work: Work,
        changed: &mut BTreeMap<Subject, Work>,
        removed: &mut BTreeSet<Subject>,
    ) {
        let sub = work.subject;
        removed.remove(&sub);
        if self.works.get(&sub) != Some(&work) {
            self.works.insert(sub, work.clone());
            changed.insert(sub, work);
        }
    }

    fn sync_programs_for_conv(
        &mut self,
        root: ConversationId,
        conv_id: ConversationId,
        programs: &[LiveProgram],
        changed: &mut BTreeMap<Subject, Work>,
        removed: &mut BTreeSet<Subject>,
    ) {
        let mut next_pids = BTreeSet::new();
        for prog in programs {
            next_pids.insert(prog.task);
            let work = work_for_program(root, conv_id, prog);
            self.upsert_work(work, changed, removed);
        }
        if let Some(prev_pids) = self.programs_of_conv.get(&conv_id) {
            for &old_pid in prev_pids {
                if !next_pids.contains(&old_pid) {
                    let psub = Subject::Program { program: old_pid };
                    if self.works.remove(&psub).is_some() {
                        removed.insert(psub);
                    }
                    changed.remove(&psub);
                }
            }
        }
        if next_pids.is_empty() {
            self.programs_of_conv.remove(&conv_id);
        } else {
            self.programs_of_conv.insert(conv_id, next_pids);
        }
    }
}

#[derive(Default)]
struct ProfileRegistry {
    initialized: bool,
    revision: u64,
    /// `None` while a `RegistrySyncFuture` owns the cache during an async sync.
    cache: Option<RegistryCache>,
    queued_changes: SessionChanges,
    subscribers: HashSet<u64>,
    /// Subscribers waiting for the current initial/catch-up sync to finish before receiving their
    /// full `Registry` snapshot (keeping `Lane::Control` ordered behind `SubscribeProfile`).
    pending_subscribers: Vec<(u64, oneshot::Sender<()>)>,
}

impl ProfileRegistry {
    fn merge_changes(&mut self, incoming: SessionChanges) {
        if !self.initialized && self.pending_subscribers.is_empty() {
            // Initial load hasn't started yet; when it starts, it reads current durable state.
            return;
        }
        self.queued_changes
            .conversations
            .extend(incoming.conversations);
        self.queued_changes.entries.extend(incoming.entries);
        self.queued_changes.documents.extend(incoming.documents);
    }

    fn has_queued_changes(&self) -> bool {
        !self.queued_changes.conversations.is_empty()
            || !self.queued_changes.entries.is_empty()
            || !self.queued_changes.documents.is_empty()
    }

    fn snapshot_message(&self) -> Message {
        let works = self
            .cache
            .as_ref()
            .map(|c| c.works.values().cloned().collect())
            .unwrap_or_default();
        Message::Registry {
            revision: self.revision,
            full: true,
            changed: works,
            removed: Vec::new(),
        }
    }

    fn finish_sync(&mut self, synced: RegistrySyncResult, clients: &HashMap<u64, ClientState>) {
        self.cache = Some(synced.cache);
        if synced.is_initial {
            self.initialized = true;
            if self.revision == 0 {
                self.revision = 1;
            }
        } else if !synced.changed.is_empty() || !synced.removed.is_empty() {
            self.revision += 1;
            let msg = Message::Registry {
                revision: self.revision,
                full: false,
                changed: synced.changed,
                removed: synced.removed,
            };
            for &conn_id in &self.subscribers {
                if let Some(client) = clients.get(&conn_id) {
                    (client.send)(msg.clone());
                }
            }
        }

        // Deliver initial full snapshots to any clients waiting on `SubscribeProfile`.
        let pending = std::mem::take(&mut self.pending_subscribers);
        if !pending.is_empty() {
            let full_msg = self.snapshot_message();
            for (conn_id, done_tx) in pending {
                if let Some(client) = clients.get(&conn_id) {
                    self.subscribers.insert(conn_id);
                    (client.send)(full_msg.clone());
                }
                let _ = done_tx.send(());
            }
        }

        if !synced.rejections.is_empty() {
            for why in synced.rejections {
                let msg = Message::Refused { why, request: None };
                for &conn_id in &self.subscribers {
                    if let Some(client) = clients.get(&conn_id) {
                        (client.send)(msg.clone());
                    }
                }
            }
        }
    }
}

fn maybe_start_registry_sync<'a>(
    agent: &'a Agent,
    registry: &mut ProfileRegistry,
    registry_sync: &mut Option<RegistrySyncFuture<'a>>,
) {
    if registry_sync.is_some() {
        return;
    }
    if !registry.initialized {
        if !registry.pending_subscribers.is_empty() {
            registry.queued_changes = SessionChanges::default();
            *registry_sync = Some(load_initial_registry(agent).boxed_local());
        }
        return;
    }
    if (!registry.subscribers.is_empty() || !registry.pending_subscribers.is_empty())
        && registry.has_queued_changes()
    {
        let cache = registry.cache.take().unwrap_or_default();
        let changes = std::mem::take(&mut registry.queued_changes);
        *registry_sync = Some(sync_incremental_registry(agent, cache, changes).boxed_local());
    }
}

fn drive_line(conn_id: u64, mut stream: LocalBoxStream<'static, String>) -> LineFuture {
    async move {
        let line = stream.next().await;
        (conn_id, line, stream)
    }
    .boxed_local()
}

fn drive_chat_view(
    conn_id: u64,
    follow_id: u64,
    conv_id: ConversationId,
    mut view: View,
    cancel: oneshot::Receiver<()>,
) -> ChatFuture {
    async move {
        let res = {
            let next = pin!(view.next());
            let cancel = pin!(cancel);
            match select(next, cancel).await {
                Either::Left((res, _)) => Some(res),
                Either::Right((_, _)) => None,
            }
        };
        res.map(|res| (conn_id, follow_id, conv_id, view, res))
    }
    .boxed_local()
}

fn drive_program_view(
    conn_id: u64,
    follow_id: u64,
    pid: TaskId,
    mut view: ProgramView,
    cancel: oneshot::Receiver<()>,
) -> ProgramFuture {
    async move {
        let res = {
            let next = pin!(view.next());
            let cancel = pin!(cancel);
            match select(next, cancel).await {
                Either::Left((res, _)) => Some(res),
                Either::Right((_, _)) => None,
            }
        };
        res.map(|res| (conn_id, follow_id, pid, view, res))
    }
    .boxed_local()
}

/// Synchronously parses one incoming line: handles `Hello`, `Ping`, and parse errors inline on the
/// event loop, and enqueues all other commands onto their ordered per-connection / per-subject
/// execution lanes so no command ever stalls streaming views or sibling chats.
#[allow(clippy::too_many_arguments)]
fn handle_incoming_line<'a>(
    agent: &'a Agent,
    config: &'a dyn ConfigHandler,
    conn_id: u64,
    line: &str,
    clients: &mut HashMap<u64, ClientState>,
    registry: &mut ProfileRegistry,
    registry_sync: &mut Option<RegistrySyncFuture<'a>>,
    lane_queues: &mut HashMap<Lane, VecDeque<Command>>,
    busy_lanes: &mut HashSet<Lane>,
    command_futures: &mut FuturesUnordered<CommandFuture<'a>>,
) -> Result<bool, SessionError> {
    let Some(send) = clients.get(&conn_id).map(|c| c.send.clone()) else {
        return Ok(false);
    };
    let hello_done = clients.get(&conn_id).is_some_and(|c| c.hello_done);

    let command = match read(line) {
        Ok(cmd) => cmd,
        Err(why) => {
            send(Message::Refused { why, request: None });
            return Ok(hello_done);
        }
    };

    if !hello_done {
        let Command::Hello {
            protocol,
            auth,
            catalog,
            mcp,
        } = command
        else {
            send(Message::Refused {
                why: "The first command must be hello.".into(),
                request: None,
            });
            return Ok(false);
        };
        if protocol != VERSION {
            send(Message::Refused {
                why: format!(
                    "This attnx speaks protocol {VERSION}, not protocol {protocol}. Update the client or attnx so both match."
                ),
                request: None,
            });
            return Ok(false);
        }
        if (auth.is_some() || catalog.is_some() || mcp.is_some())
            && let Err(why) = config.apply(auth, catalog, mcp)
        {
            send(Message::Refused { why, request: None });
            return Ok(false);
        }
        // Retry any MCP servers whose previous connect failed when a client says Hello.
        config.retry_failed();
        if let Some(client) = clients.get_mut(&conn_id) {
            client.hello_done = true;
        }
        send(Message::Ready {
            protocol: VERSION,
            models: agent.models(),
        });
        for (server, why) in config.problems() {
            send(Message::Problem { server, why });
        }
        return Ok(true);
    }

    match command {
        Command::Hello { .. } => {
            send(Message::Refused {
                why: "This connection is already open.".into(),
                request: None,
            });
        }
        Command::Ping { id } => {
            // Checked directly on the Session's own single-threaded event loop — never blocked by
            // Prune, SubscribeProfile, or slow commits.
            agent.session().check_open()?;
            send(Message::Pong { id });
        }
        other => {
            let lane = lane_of(conn_id, &other);
            if busy_lanes.contains(&lane) {
                lane_queues.entry(lane).or_default().push_back(other);
            } else {
                busy_lanes.insert(lane);
                let fut = start_command(
                    agent,
                    config,
                    lane,
                    conn_id,
                    send,
                    other,
                    registry,
                    registry_sync,
                );
                command_futures.push(fut);
            }
        }
    }
    Ok(true)
}

fn lane_of(conn_id: u64, cmd: &Command) -> Lane {
    match cmd {
        Command::Create { .. } | Command::UpdateConfig { .. } | Command::SubscribeProfile => {
            Lane::Control(conn_id)
        }
        Command::Follow { conversation, .. } | Command::Bind { conversation, .. } => Lane::Subject(
            conn_id,
            Subject::Conversation {
                conversation: *conversation,
            },
        ),
        Command::FollowProgram { program, .. } => {
            Lane::Subject(conn_id, Subject::Program { program: *program })
        }
        Command::Leave { subject } | Command::Work { subject, .. } => {
            Lane::Subject(conn_id, *subject)
        }
        Command::Prune { .. } => Lane::Prune(conn_id),
        Command::Hello { .. } | Command::Ping { .. } => Lane::Control(conn_id),
    }
}

#[allow(clippy::too_many_arguments)]
fn start_command<'a>(
    agent: &'a Agent,
    config: &'a dyn ConfigHandler,
    lane: Lane,
    conn_id: u64,
    send: Rc<dyn Fn(Message)>,
    cmd: Command,
    registry: &mut ProfileRegistry,
    registry_sync: &mut Option<RegistrySyncFuture<'a>>,
) -> CommandFuture<'a> {
    if matches!(cmd, Command::SubscribeProfile) {
        if registry.initialized && !registry.has_queued_changes() && registry_sync.is_none() {
            registry.subscribers.insert(conn_id);
            send(registry.snapshot_message());
            return futures::future::ready((lane, conn_id, Ok(CommandEffect::None))).boxed_local();
        }
        let (done_tx, done_rx) = oneshot::channel();
        registry.pending_subscribers.push((conn_id, done_tx));
        maybe_start_registry_sync(agent, registry, registry_sync);
        return async move {
            let _ = done_rx.await;
            (lane, conn_id, Ok(CommandEffect::None))
        }
        .boxed_local();
    }

    async move {
        let res = run_command(agent, config, conn_id, send, cmd).await;
        (lane, conn_id, res)
    }
    .boxed_local()
}

#[allow(clippy::too_many_arguments)]
fn advance_lane<'a>(
    agent: &'a Agent,
    config: &'a dyn ConfigHandler,
    lane: Lane,
    conn_id: u64,
    clients: &HashMap<u64, ClientState>,
    registry: &mut ProfileRegistry,
    registry_sync: &mut Option<RegistrySyncFuture<'a>>,
    lane_queues: &mut HashMap<Lane, VecDeque<Command>>,
    busy_lanes: &mut HashSet<Lane>,
    command_futures: &mut FuturesUnordered<CommandFuture<'a>>,
) {
    let Some(send) = clients.get(&conn_id).map(|c| c.send.clone()) else {
        busy_lanes.remove(&lane);
        lane_queues.remove(&lane);
        return;
    };
    let next_cmd = lane_queues.get_mut(&lane).and_then(VecDeque::pop_front);
    if let Some(cmd) = next_cmd {
        if lane_queues.get(&lane).is_some_and(VecDeque::is_empty) {
            lane_queues.remove(&lane);
        }
        let fut = start_command(
            agent,
            config,
            lane,
            conn_id,
            send,
            cmd,
            registry,
            registry_sync,
        );
        command_futures.push(fut);
    } else {
        busy_lanes.remove(&lane);
        lane_queues.remove(&lane);
    }
}

fn apply_command_effect<'a>(
    conn_id: u64,
    effect: CommandEffect<'a>,
    next_follow_id: &mut u64,
    clients: &mut HashMap<u64, ClientState>,
    chat_futures: &mut FuturesUnordered<ChatFuture>,
    program_futures: &mut FuturesUnordered<ProgramFuture>,
    questions: &mut FuturesUnordered<BesideFuture<'a>>,
) {
    match effect {
        CommandEffect::None => {}
        CommandEffect::FollowedChat {
            conversation,
            view,
            skills,
        } => {
            if let Some(client) = clients.get_mut(&conn_id) {
                let follow_id = *next_follow_id;
                *next_follow_id += 1;
                client.last_skills.remove(&conversation);
                emit_skills_if_changed(client, conversation, skills);
                client.start_chat_view(conn_id, follow_id, conversation, view, chat_futures);
            }
        }
        CommandEffect::FollowedProgram { program, view } => {
            if let Some(client) = clients.get_mut(&conn_id) {
                let follow_id = *next_follow_id;
                *next_follow_id += 1;
                client.start_program_view(conn_id, follow_id, program, view, program_futures);
            }
        }
        CommandEffect::Left { subject } => {
            if let Some(client) = clients.get_mut(&conn_id) {
                match subject {
                    Subject::Conversation { conversation } => {
                        client.followed_chats.remove(&conversation);
                        client.last_skills.remove(&conversation);
                    }
                    Subject::Program { program } => {
                        client.followed_programs.remove(&program);
                    }
                }
            }
        }
        CommandEffect::RefreshSkills {
            conversation,
            skills,
        } => {
            for client in clients.values_mut() {
                if client.followed_chats.contains_key(&conversation) {
                    emit_skills_if_changed(client, conversation, skills.clone());
                }
            }
        }
        CommandEffect::WorkDone {
            submissions,
            refresh_skills,
            beside,
        } => {
            for (conv_id, req_id, progress) in submissions {
                let msg = Message::Stream {
                    subject: Subject::Conversation {
                        conversation: conv_id,
                    },
                    frame: Frame::Submission {
                        request: req_id,
                        progress,
                    },
                };
                for client in clients.values() {
                    if client.followed_chats.contains_key(&conv_id) {
                        (client.send)(msg.clone());
                    }
                }
            }
            if let Some((conv_id, skills)) = refresh_skills {
                for client in clients.values_mut() {
                    if client.followed_chats.contains_key(&conv_id) {
                        emit_skills_if_changed(client, conv_id, skills.clone());
                    }
                }
            }
            if let Some(fut) = beside {
                questions.push(fut);
            }
        }
        CommandEffect::Pruned { deleted } => {
            for conv_id in deleted {
                for client in clients.values_mut() {
                    client.followed_chats.remove(&conv_id);
                    client.last_skills.remove(&conv_id);
                }
            }
        }
    }
}

/// Runs one command asynchronously beside the main event loop. Converts every non-fatal
/// `SessionError::Rejected` into an answer for that command so only fatal errors (`Corrupt`,
/// `Failed`, `Closed`) end `serve_profile`.
async fn run_command<'a>(
    agent: &'a Agent,
    config: &dyn ConfigHandler,
    conn_id: u64,
    send: Rc<dyn Fn(Message)>,
    cmd: Command,
) -> Result<CommandEffect<'a>, SessionError> {
    match cmd {
        Command::Create {
            request,
            setup,
            actor,
            fork,
        } => match handle_create(agent, request.clone(), setup, actor, fork, &send).await {
            Ok(()) => Ok(CommandEffect::None),
            Err(SessionError::Rejected(why)) => {
                send(Message::Refused {
                    why,
                    request: Some(request),
                });
                Ok(CommandEffect::None)
            }
            Err(fatal) => Err(fatal),
        },
        Command::Follow {
            conversation,
            after,
            setup,
            actor,
        } => match handle_follow(agent, conversation, after, setup, actor, &send).await {
            Ok(effect) => Ok(effect),
            Err(SessionError::Rejected(why)) => {
                send(Message::Refused { why, request: None });
                Ok(CommandEffect::None)
            }
            Err(fatal) => Err(fatal),
        },
        Command::FollowProgram { program, after } => {
            match handle_follow_program(agent, program, after, &send).await {
                Ok(effect) => Ok(effect),
                Err(SessionError::Rejected(why)) => {
                    send(Message::Refused { why, request: None });
                    Ok(CommandEffect::None)
                }
                Err(fatal) => Err(fatal),
            }
        }
        Command::Leave { subject } => Ok(CommandEffect::Left { subject }),
        Command::Bind {
            conversation,
            request,
            session,
            anchor,
            refusal,
        } => {
            match handle_bind(
                agent,
                conversation,
                request.clone(),
                session,
                anchor,
                refusal,
                &send,
            )
            .await
            {
                Ok(effect) => Ok(effect),
                Err(SessionError::Rejected(why)) => {
                    send(Message::Receipt {
                        subject: Subject::Conversation { conversation },
                        request,
                        accepted: false,
                        reason: Some(why),
                        value: None,
                    });
                    Ok(CommandEffect::None)
                }
                Err(fatal) => Err(fatal),
            }
        }
        Command::Work {
            subject,
            request,
            op,
        } => match handle_work(agent, conn_id, subject, request.clone(), op, &send).await {
            Ok(effect) => Ok(effect),
            Err(SessionError::Rejected(why)) => {
                send(Message::Receipt {
                    subject,
                    request,
                    accepted: false,
                    reason: Some(why),
                    value: None,
                });
                Ok(CommandEffect::None)
            }
            Err(fatal) => Err(fatal),
        },
        Command::UpdateConfig { auth, catalog, mcp } => {
            match config.apply(auth, catalog, mcp) {
                Ok(()) => {
                    send(Message::ConfigUpdated {
                        models: agent.models(),
                    });
                }
                Err(why) => {
                    send(Message::Refused { why, request: None });
                }
            }
            Ok(CommandEffect::None)
        }
        Command::Prune { conversations } => match agent.prune(&conversations).await {
            Ok(report) => {
                let deleted = report.deleted.clone();
                send(Message::Pruned {
                    deleted: report.deleted,
                    deferred: report.deferred,
                    pruned_receipts: report.pruned_receipts,
                });
                Ok(CommandEffect::Pruned { deleted })
            }
            Err(SessionError::Rejected(why)) => {
                send(Message::Refused { why, request: None });
                Ok(CommandEffect::None)
            }
            Err(fatal) => Err(fatal),
        },
        Command::Hello { .. } | Command::Ping { .. } | Command::SubscribeProfile => {
            Ok(CommandEffect::None)
        }
    }
}

async fn handle_create(
    agent: &Agent,
    request: String,
    setup: Setup,
    actor: Option<MainActor>,
    fork: Option<ForkSpec>,
    send: &Rc<dyn Fn(Message)>,
) -> Result<(), SessionError> {
    let fp = fingerprint(&json!({
        "setup": &setup,
        "actor": &actor,
        "fork": &fork,
    }));
    let is_every = setup.free_tools.iter().any(|tool| tool == EVERY_TOOL);
    let create_setup = CreateSetup {
        cwd: setup.cwd,
        model: setup.model,
        effort: setup.effort,
        instructions: setup.instructions,
        free_tools: (!is_every).then_some(setup.free_tools),
    };
    let fork_pair = fork.map(|ForkSpec { from, after }| (from, after));
    match agent
        .create_root_with_receipt(request.clone(), fp, create_setup, actor, fork_pair)
        .await?
    {
        CreateOutcome::Created { conversation, .. } => {
            send(Message::Created {
                request,
                conversation,
            });
        }
        CreateOutcome::Lost {
            conversation,
            after,
            why,
        } => {
            send(Message::Lost {
                conversation,
                after,
                subject: Some(Subject::Conversation { conversation }),
            });
            send(Message::Refused {
                why,
                request: Some(request),
            });
        }
        CreateOutcome::Conflict(why) => {
            send(Message::Refused {
                why,
                request: Some(request),
            });
        }
    }
    Ok(())
}

async fn handle_follow<'a>(
    agent: &Agent,
    conversation: ConversationId,
    after: Option<EntryId>,
    setup: Option<Setup>,
    actor: Option<MainActor>,
    send: &Rc<dyn Fn(Message)>,
) -> Result<CommandEffect<'a>, SessionError> {
    let subject = Subject::Conversation { conversation };
    let conv_rec = agent
        .session()
        .read(move |records| records.conversation(conversation))
        .await?;
    if conv_rec.is_none() {
        send(Message::Lost {
            conversation,
            after,
            subject: Some(subject),
        });
        send(Message::Refused {
            why: format!(
                "This session does not contain conversation {conversation}. Reopen from the start or check that this is the right session file."
            ),
            request: None,
        });
        return Ok(CommandEffect::None);
    }

    let chat = agent.conversation(conversation);
    let view = View::open(chat.clone(), after).await?;
    if let Some(at) = after
        && !view.is_after(at)
    {
        send(Message::Lost {
            conversation,
            after: Some(at),
            subject: Some(subject),
        });
        send(Message::Refused {
            why: format!(
                "This session does not contain position {at} in conversation {conversation}. Reopen from the start or check that this is the right session file."
            ),
            request: None,
        });
        return Ok(CommandEffect::None);
    }

    // Only update durable actor if explicitly provided; omitting `actor` preserves the stored one.
    if let Some(actor) = actor {
        agent.set_main_actor(conversation, Some(actor)).await?;
    }
    if let Some(setup) = setup {
        configure(agent, &chat, setup).await?;
    }

    let skills = chat.skills().await?;
    Ok(CommandEffect::FollowedChat {
        conversation,
        view,
        skills,
    })
}

async fn handle_follow_program<'a>(
    agent: &Agent,
    program: TaskId,
    after: Option<EntryId>,
    send: &Rc<dyn Fn(Message)>,
) -> Result<CommandEffect<'a>, SessionError> {
    let subject = Subject::Program { program };
    let Some(info) = agent.program_task(program).await? else {
        send(Message::Lost {
            conversation: ConversationId(0),
            after,
            subject: Some(subject),
        });
        send(Message::Refused {
            why: format!(
                "This session does not contain program {program}. Reopen from the start or check that this is the right session file."
            ),
            request: None,
        });
        return Ok(CommandEffect::None);
    };
    let owner_conv = info.conversation;
    let conv_exists = agent
        .session()
        .read(move |records| records.conversation(owner_conv))
        .await?
        .is_some();
    if !conv_exists {
        send(Message::Lost {
            conversation: owner_conv,
            after,
            subject: Some(subject),
        });
        send(Message::Refused {
            why: format!(
                "This session does not contain program {program}. Reopen from the start or check that this is the right session file."
            ),
            request: None,
        });
        return Ok(CommandEffect::None);
    }

    let view = ProgramView::open(agent.conversation(owner_conv), info, after).await?;
    if let Some(at) = after
        && !view.is_after(at)
    {
        send(Message::Lost {
            conversation: owner_conv,
            after: Some(at),
            subject: Some(subject),
        });
        send(Message::Refused {
            why: format!(
                "This session does not contain position {at} in program {program}. Reopen from the start or check that this is the right session file."
            ),
            request: None,
        });
        return Ok(CommandEffect::None);
    }

    Ok(CommandEffect::FollowedProgram { program, view })
}

async fn handle_bind<'a>(
    agent: &Agent,
    conversation: ConversationId,
    request: String,
    session: Option<String>,
    anchor: Option<String>,
    refusal: Option<String>,
    send: &Rc<dyn Fn(Message)>,
) -> Result<CommandEffect<'a>, SessionError> {
    let subject = Subject::Conversation { conversation };
    let exists = agent
        .session()
        .read(move |records| records.conversation(conversation))
        .await?
        .is_some();
    if !exists {
        send(Message::Receipt {
            subject,
            request,
            accepted: false,
            reason: Some(format!("Conversation {conversation} does not exist.")),
            value: None,
        });
        return Ok(CommandEffect::None);
    }
    let root = agent.root_of(conversation).await?;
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
                subject,
                request,
                accepted: false,
                reason: Some(format!(
                    "Binding agent {conversation} requires either a non-empty session or a non-empty refusal, not both."
                )),
                value: None,
            });
            return Ok(CommandEffect::None);
        }
    };
    let key = format!("bind:{conversation}:{request}");
    let fp = fingerprint(&json!({
        "type": "bind",
        "conversation": conversation,
        "session": session,
        "anchor": anchor,
        "refusal": refusal,
    }));
    let (receipt, _) = agent
        .execute_work(
            root,
            key,
            fp,
            WorkAction::Bind {
                agent: conversation,
                request: request.clone(),
                decision,
            },
        )
        .await?;
    if receipt.accepted {
        send(Message::Bound {
            conversation,
            session: session.clone(),
            request,
            refusal,
        });
        if session.is_some() {
            let skills = agent.conversation(conversation).skills().await?;
            return Ok(CommandEffect::RefreshSkills {
                conversation,
                skills,
            });
        }
    } else {
        send(Message::Receipt {
            subject,
            request,
            accepted: false,
            reason: receipt.reason,
            value: receipt.value,
        });
    }
    Ok(CommandEffect::None)
}

async fn handle_work<'a>(
    agent: &'a Agent,
    conn_id: u64,
    subject: Subject,
    request: String,
    op: Operation,
    send: &Rc<dyn Fn(Message)>,
) -> Result<CommandEffect<'a>, SessionError> {
    let reject = |why: String| {
        send(Message::Receipt {
            subject,
            request: request.clone(),
            accepted: false,
            reason: Some(why),
            value: None,
        });
    };

    let (root, target_conv, target_program) = match subject {
        Subject::Conversation { conversation } => {
            let exists = agent
                .session()
                .read(move |records| records.conversation(conversation))
                .await?
                .is_some();
            if !exists {
                reject(format!("Conversation {conversation} does not exist."));
                return Ok(CommandEffect::None);
            }
            let root = agent.root_of(conversation).await?;
            (root, conversation, None)
        }
        Subject::Program { program: pid } => {
            let Some(info) = agent.program_task(pid).await? else {
                reject(format!("Program {pid} was not found."));
                return Ok(CommandEffect::None);
            };
            let owner = info.conversation;
            let exists = agent
                .session()
                .read(move |records| records.conversation(owner))
                .await?
                .is_some();
            if !exists {
                reject(format!("Program {pid} was not found."));
                return Ok(CommandEffect::None);
            }
            let root = agent.root_of(owner).await?;
            (root, owner, Some(pid))
        }
    };

    // Read-only / ephemeral operations.
    match &op {
        Operation::PreviewStop { scope } => {
            let stop_scope = match resolve_stop_scope(root, subject, target_conv, *scope) {
                Ok(s) => s,
                Err(why) => {
                    reject(why);
                    return Ok(CommandEffect::None);
                }
            };
            let preview = agent.preview_stop(stop_scope).await?;
            send(Message::Receipt {
                subject,
                request,
                accepted: true,
                reason: None,
                value: Some(json!(preview)),
            });
            return Ok(CommandEffect::None);
        }
        Operation::AskBeside { question } => {
            if let Subject::Program { program: pid } = subject {
                reject(format!(
                    "Program {pid} cannot answer side questions (askBeside). Send askBeside to a conversation."
                ));
                return Ok(CommandEffect::None);
            }
            let reg = agent
                .session()
                .snapshot::<Registry>(root)
                .await?
                .unwrap_or_default();
            if target_conv != root
                && let Some(rec) = reg.agents.get(&target_conv)
            {
                match &rec.binding {
                    AgentBindingState::Pending { .. } => {
                        reject(format!(
                            "Agent {target_conv} is not ready yet (waiting to be bound). Try again once it starts."
                        ));
                        return Ok(CommandEffect::None);
                    }
                    AgentBindingState::Refused { .. } => {
                        reject(format!(
                            "Agent {target_conv} never started because host binding was refused."
                        ));
                        return Ok(CommandEffect::None);
                    }
                    AgentBindingState::Bound { .. } => {}
                }
            }
            if reg.is_archived(target_conv) {
                reject(format!(
                    "Agent {target_conv} is archived. Restore it before asking a side question."
                ));
                return Ok(CommandEffect::None);
            }
            send(Message::Receipt {
                subject,
                request: request.clone(),
                accepted: true,
                reason: None,
                value: None,
            });
            let chat = agent.conversation(target_conv);
            let question = question.clone();
            let fut = async move {
                let res = ask_beside(subject, &chat, request, question).await;
                (conn_id, res)
            }
            .boxed_local();
            return Ok(CommandEffect::WorkDone {
                submissions: Vec::new(),
                refresh_skills: None,
                beside: Some(fut),
            });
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
                    "Program {pid} cannot accept messages (submit). Send messages to a conversation."
                ));
                return Ok(CommandEffect::None);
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
                return Ok(CommandEffect::None);
            }
            WorkAction::Withdraw {
                conversation: target_conv,
                original_request,
            }
        }
        Operation::Configure { setup } => {
            if let Some(pid) = target_program {
                reject(format!(
                    "Program {pid} cannot be reconfigured (configure). Configure a conversation instead."
                ));
                return Ok(CommandEffect::None);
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
                    "Program {pid} cannot be compacted (compact). Compact a conversation instead."
                ));
                return Ok(CommandEffect::None);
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
                    "Program {pid} cannot be continued (continue). Continue a conversation instead."
                ));
                return Ok(CommandEffect::None);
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
                return Ok(CommandEffect::None);
            };
            WorkAction::MoveProgram {
                conversation: target_conv,
                program: pid,
            }
        }
        Operation::Archive => {
            let Subject::Conversation { conversation } = subject else {
                reject(
                    "Only a conversation can be archived (archive requires a conversation subject)."
                        .into(),
                );
                return Ok(CommandEffect::None);
            };
            WorkAction::ArchiveAgent {
                target: conversation,
            }
        }
        Operation::Restore { name } => {
            let Subject::Conversation { conversation } = subject else {
                reject(
                    "Only a conversation can be restored (restore requires a conversation subject)."
                        .into(),
                );
                return Ok(CommandEffect::None);
            };
            WorkAction::RestoreAgent {
                target: conversation,
                name,
            }
        }
        Operation::StopGroup {
            scope,
            expected,
            selected,
        } => {
            let stop_scope = match resolve_stop_scope(root, subject, target_conv, scope) {
                Ok(s) => s,
                Err(why) => {
                    reject(why);
                    return Ok(CommandEffect::None);
                }
            };
            let mut expected_targets = Vec::with_capacity(expected.len());
            for entry in expected {
                match entry.subject {
                    Subject::Conversation { conversation: id } => {
                        let exists = agent
                            .session()
                            .read(move |records| records.conversation(id))
                            .await?
                            .is_some();
                        if !exists || agent.root_of(id).await? != root {
                            reject(format!(
                                "Nothing was stopped because expected conversation {id} does not belong to conversation {root}."
                            ));
                            return Ok(CommandEffect::None);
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
                            return Ok(CommandEffect::None);
                        };
                        if agent.root_of(info.conversation).await? != root {
                            reject(format!(
                                "Nothing was stopped because expected program {pid} does not belong to conversation {root}."
                            ));
                            return Ok(CommandEffect::None);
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
    let (receipt, outcome) = agent.execute_work(root, key, fp, action).await?;

    send(Message::Receipt {
        subject,
        request: request.clone(),
        accepted: receipt.accepted,
        reason: receipt.reason,
        value: receipt.value,
    });

    let mut submissions = Vec::new();
    let mut emitted_subs = HashSet::new();
    for (conv_id, req_id) in outcome.submission_updates {
        if emitted_subs.insert((conv_id, req_id.clone()))
            && let Some(progress) = read_submission_progress(agent, conv_id, &req_id).await?
        {
            submissions.push((conv_id, req_id, progress));
        }
    }
    if outcome.replayed
        && receipt.accepted
        && let Some(req_id) = replay_sub_req
        && emitted_subs.insert((target_conv, req_id.clone()))
        && let Some(progress) = read_submission_progress(agent, target_conv, &req_id).await?
    {
        submissions.push((target_conv, req_id, progress));
    }

    let refresh_skills = if is_configure && receipt.accepted {
        let skills = agent.conversation(target_conv).skills().await?;
        Some((target_conv, skills))
    } else {
        None
    };

    Ok(CommandEffect::WorkDone {
        submissions,
        refresh_skills,
        beside: None,
    })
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
            "Stopping the whole conversation family (scope: family) must target a root conversation."
                .into(),
        ),
        (Subject::Conversation { conversation }, None | Some(PreviewScope::Turn)) => {
            Ok(StopScope::Turn { conversation })
        }
        (Subject::Conversation { conversation }, Some(PreviewScope::Family)) => {
            if conversation != root {
                return Err(
                    "Stopping the whole conversation family (scope: family) must target a root conversation."
                        .into(),
                );
            }
            Ok(StopScope::Family { root })
        }
    }
}

fn emit_skills_if_changed(client: &mut ClientState, conv_id: ConversationId, skills: Vec<Skill>) {
    if client.last_skills.get(&conv_id) != Some(&skills) {
        (client.send)(Message::Stream {
            subject: Subject::Conversation {
                conversation: conv_id,
            },
            frame: Frame::Skills {
                skills: skills.clone(),
            },
        });
        client.last_skills.insert(conv_id, skills);
    }
}

async fn read_submission_progress(
    agent: &Agent,
    conv_id: ConversationId,
    request: &str,
) -> Result<Option<InputProgress>, SessionError> {
    let chat = agent.conversation(conv_id);
    let submission = chat.submission(request).await?;
    Ok(match submission.map(|s| s.progress) {
        Some(SubmissionProgress::Input(progress)) => Some(progress),
        _ => None,
    })
}

async fn ask_beside(
    subject: Subject,
    chat: &Conversation,
    request: String,
    question: String,
) -> Result<Vec<Message>, SessionError> {
    match chat.ask_beside(question).await {
        Ok(beside) => {
            let end = match beside.answer {
                Ok(text) => BesideEnd::Answered { text },
                Err(why) => BesideEnd::Failed { why },
            };
            let usage = beside.usage;
            Ok(vec![Message::Stream {
                subject,
                frame: Frame::Beside {
                    request,
                    end,
                    usage,
                },
            }])
        }
        Err(SessionError::Rejected(why)) => Ok(vec![Message::Stream {
            subject,
            frame: Frame::Beside {
                request,
                end: BesideEnd::Failed { why },
                usage: attnx_models::Usage::default(),
            },
        }]),
        Err(fatal) => Err(fatal),
    }
}

#[derive(Default)]
struct ConvDirtyFlags {
    full: bool,
    live: bool,
    settings: bool,
    actor: bool,
    entry: bool,
}

/// Builds the full initial profile registry asynchronously while yielding periodically so streaming
/// chats and `Ping` stay responsive even with thousands of archived chats.
async fn load_initial_registry(agent: &Agent) -> Result<RegistrySyncResult, SessionError> {
    let mut cache = RegistryCache::default();
    let mut rejections = Vec::new();
    let mut roots = Vec::new();
    let mut cursor = None;

    loop {
        let page = agent
            .session()
            .read(move |records| {
                records.scan_conversations(ConversationQuery::default(), 64, cursor)
            })
            .await?;
        for conv in page.items {
            if conv.owner.is_none() {
                roots.push(conv.id);
            }
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
        yield_now(agent).await;
    }

    let mut dummy_changed = BTreeMap::new();
    let mut dummy_removed = BTreeSet::new();
    let mut processed = 0usize;

    for root in roots {
        let reg = match agent.session().snapshot::<Registry>(root).await {
            Ok(reg) => reg.unwrap_or_default(),
            Err(SessionError::Rejected(why)) => {
                rejections.push(why);
                continue;
            }
            Err(fatal) => return Err(fatal),
        };
        cache.root_of_conv.insert(root, root);
        let agent_entries: Vec<(ConversationId, AgentRecord)> = reg
            .agents
            .iter()
            .map(|(&id, rec)| (id, rec.clone()))
            .collect();
        let root_archived = reg.root_archived;
        cache.registries.insert(root, reg);

        match refresh_root_work(
            agent,
            root,
            root_archived,
            None,
            &mut cache,
            &mut dummy_changed,
            &mut dummy_removed,
        )
        .await
        {
            Ok(()) => {}
            Err(SessionError::Rejected(why)) => rejections.push(why),
            Err(fatal) => return Err(fatal),
        }
        processed += 1;
        if processed.is_multiple_of(REGISTRY_YIELD_EVERY) {
            yield_now(agent).await;
        }

        for (agent_id, rec) in agent_entries {
            let exists = match agent
                .session()
                .read(move |records| records.conversation(agent_id))
                .await
            {
                Ok(found) => found.is_some(),
                Err(SessionError::Rejected(why)) => {
                    rejections.push(why);
                    continue;
                }
                Err(fatal) => return Err(fatal),
            };
            if !exists {
                continue;
            }
            cache.root_of_conv.insert(agent_id, root);
            match refresh_agent_work(
                agent,
                root,
                agent_id,
                &rec,
                None,
                &mut cache,
                &mut dummy_changed,
                &mut dummy_removed,
            )
            .await
            {
                Ok(()) => {}
                Err(SessionError::Rejected(why)) => rejections.push(why),
                Err(fatal) => return Err(fatal),
            }
            processed += 1;
            if processed.is_multiple_of(REGISTRY_YIELD_EVERY) {
                yield_now(agent).await;
            }
        }
    }

    Ok(RegistrySyncResult {
        cache,
        is_initial: true,
        changed: Vec::new(),
        removed: Vec::new(),
        rejections,
    })
}

/// Applies only the durable changes reported by `SessionChanges` to `cache`, avoiding full-DB
/// scans and whole-tree rebuilds. Only diffs a tree's `Registry` when its `Registry` document
/// changed, and even then only refreshes the specific agents whose records changed.
async fn sync_incremental_registry(
    agent: &Agent,
    mut cache: RegistryCache,
    changes: SessionChanges,
) -> Result<RegistrySyncResult, SessionError> {
    let mut changed = BTreeMap::new();
    let mut removed = BTreeSet::new();
    let mut rejections = Vec::new();
    let mut pruned = BTreeSet::new();
    let mut registry_check_roots = BTreeSet::new();
    let mut dirty: BTreeMap<ConversationId, ConvDirtyFlags> = BTreeMap::new();
    let mut ops = 0usize;

    // 1. Handle created and pruned conversations directly by ID.
    for conv_id in changes.conversations {
        let rec = match agent
            .session()
            .read(move |records| records.conversation(conv_id))
            .await
        {
            Ok(rec) => rec,
            Err(SessionError::Rejected(why)) => {
                rejections.push(why);
                continue;
            }
            Err(fatal) => return Err(fatal),
        };
        match rec {
            None => {
                pruned.insert(conv_id);
                cache.remove_conversation(conv_id, &mut removed, &mut changed);
            }
            Some(conv) if conv.owner.is_none() => {
                cache.root_of_conv.insert(conv_id, conv_id);
                registry_check_roots.insert(conv_id);
                dirty.entry(conv_id).or_default().full = true;
            }
            Some(_) => {
                let root = match resolve_root(agent, &mut cache, conv_id).await {
                    Ok(root) => root,
                    Err(SessionError::Rejected(why)) => {
                        rejections.push(why);
                        continue;
                    }
                    Err(fatal) => return Err(fatal),
                };
                registry_check_roots.insert(root);
                dirty.entry(conv_id).or_default().full = true;
            }
        }
        ops += 1;
        if ops.is_multiple_of(REGISTRY_YIELD_EVERY) {
            yield_now(agent).await;
        }
    }

    // 2. Categorize watched document changes and entry appends.
    for conv_id in changes.entries {
        if !pruned.contains(&conv_id) {
            dirty.entry(conv_id).or_default().entry = true;
        }
    }
    for (conv_id, kind) in changes.documents {
        if pruned.contains(&conv_id) {
            continue;
        }
        match kind.as_str() {
            k if k == Registry::KIND => {
                registry_check_roots.insert(conv_id);
            }
            k if k == Live::KIND => {
                dirty.entry(conv_id).or_default().live = true;
            }
            k if k == Settings::KIND => {
                dirty.entry(conv_id).or_default().settings = true;
            }
            k if k == MainActor::KIND => {
                dirty.entry(conv_id).or_default().actor = true;
            }
            _ => {}
        }
    }

    // 3. Diff only the roots whose `Registry` document changed (refreshing only changed agents).
    for root_id in registry_check_roots {
        if pruned.contains(&root_id) {
            continue;
        }
        let exists = match agent
            .session()
            .read(move |records| records.conversation(root_id))
            .await
        {
            Ok(found) => found.is_some(),
            Err(SessionError::Rejected(why)) => {
                rejections.push(why);
                continue;
            }
            Err(fatal) => return Err(fatal),
        };
        if !exists {
            pruned.insert(root_id);
            cache.remove_conversation(root_id, &mut removed, &mut changed);
            continue;
        }
        let new_reg = match agent.session().snapshot::<Registry>(root_id).await {
            Ok(reg) => reg.unwrap_or_default(),
            Err(SessionError::Rejected(why)) => {
                rejections.push(why);
                continue;
            }
            Err(fatal) => return Err(fatal),
        };
        let old_reg = cache.registries.get(&root_id);
        if old_reg.is_none_or(|old| old.root_archived != new_reg.root_archived) {
            dirty.entry(root_id).or_default().full = true;
        }
        for (&agent_id, rec) in &new_reg.agents {
            if old_reg.and_then(|old| old.agents.get(&agent_id)) != Some(rec) {
                cache.root_of_conv.insert(agent_id, root_id);
                if !pruned.contains(&agent_id) {
                    dirty.entry(agent_id).or_default().full = true;
                }
            }
        }
        if let Some(old) = old_reg {
            let disappeared: Vec<ConversationId> = old
                .agents
                .keys()
                .copied()
                .filter(|id| !new_reg.agents.contains_key(id))
                .collect();
            for agent_id in disappeared {
                cache.remove_conversation(agent_id, &mut removed, &mut changed);
            }
        }
        cache.registries.insert(root_id, new_reg);
        ops += 1;
        if ops.is_multiple_of(REGISTRY_YIELD_EVERY) {
            yield_now(agent).await;
        }
    }

    // 4. Refresh ONLY the specific conversations that changed, using cached state where valid.
    for (conv_id, flags) in dirty {
        if pruned.contains(&conv_id) {
            continue;
        }
        let sub = Subject::Conversation {
            conversation: conv_id,
        };
        let existing_work = cache.works.get(&sub).cloned();

        // Fast path A: entry-only append on an already-known conversation -> 1 SQLite row read.
        if let Some(mut work) = existing_work.clone()
            && !flags.full
            && !flags.live
            && !flags.settings
            && !flags.actor
            && flags.entry
        {
            match latest_conversation_entry(agent, conv_id).await {
                Ok(last_entry) => {
                    work.last_entry = last_entry;
                    cache.upsert_work(work, &mut changed, &mut removed);
                }
                Err(SessionError::Rejected(why)) => rejections.push(why),
                Err(fatal) => return Err(fatal),
            }
            ops += 1;
            if ops.is_multiple_of(REGISTRY_YIELD_EVERY) {
                yield_now(agent).await;
            }
            continue;
        }

        // Verify existence only when the conversation isn't already known in `cache.works`.
        if existing_work.is_none() {
            let exists = match agent
                .session()
                .read(move |records| records.conversation(conv_id))
                .await
            {
                Ok(found) => found.is_some(),
                Err(SessionError::Rejected(why)) => {
                    rejections.push(why);
                    continue;
                }
                Err(fatal) => return Err(fatal),
            };
            if !exists {
                cache.remove_conversation(conv_id, &mut removed, &mut changed);
                continue;
            }
        }

        let root = match resolve_root(agent, &mut cache, conv_id).await {
            Ok(root) => root,
            Err(SessionError::Rejected(why)) => {
                rejections.push(why);
                continue;
            }
            Err(fatal) => return Err(fatal),
        };

        // Reuse cached `last_entry` when neither `entry` nor `full` (creation) changed it.
        let keep_last_entry = if !flags.entry && !flags.full {
            existing_work.as_ref().map(|w| w.last_entry)
        } else {
            None
        };

        if conv_id == root {
            let root_archived = cache
                .registries
                .get(&root)
                .is_some_and(|reg| reg.root_archived);
            match refresh_root_work(
                agent,
                root,
                root_archived,
                keep_last_entry,
                &mut cache,
                &mut changed,
                &mut removed,
            )
            .await
            {
                Ok(()) => {}
                Err(SessionError::Rejected(why)) => rejections.push(why),
                Err(fatal) => return Err(fatal),
            }
        } else {
            let rec = cache
                .registries
                .get(&root)
                .and_then(|reg| reg.agents.get(&conv_id))
                .cloned();
            if let Some(rec) = rec {
                match refresh_agent_work(
                    agent,
                    root,
                    conv_id,
                    &rec,
                    keep_last_entry,
                    &mut cache,
                    &mut changed,
                    &mut removed,
                )
                .await
                {
                    Ok(()) => {}
                    Err(SessionError::Rejected(why)) => rejections.push(why),
                    Err(fatal) => return Err(fatal),
                }
            }
        }
        ops += 1;
        if ops.is_multiple_of(REGISTRY_YIELD_EVERY) {
            yield_now(agent).await;
        }
    }

    Ok(RegistrySyncResult {
        cache,
        is_initial: false,
        changed: changed.into_values().collect(),
        removed: removed.into_iter().collect(),
        rejections,
    })
}

async fn resolve_root(
    agent: &Agent,
    cache: &mut RegistryCache,
    conv_id: ConversationId,
) -> Result<ConversationId, SessionError> {
    if let Some(&root) = cache.root_of_conv.get(&conv_id) {
        return Ok(root);
    }
    let root = agent.root_of(conv_id).await?;
    cache.root_of_conv.insert(conv_id, root);
    Ok(root)
}

async fn refresh_root_work(
    agent: &Agent,
    root: ConversationId,
    root_archived: bool,
    cached_last_entry: Option<Option<EntryId>>,
    cache: &mut RegistryCache,
    changed: &mut BTreeMap<Subject, Work>,
    removed: &mut BTreeSet<Subject>,
) -> Result<(), SessionError> {
    let live = agent
        .session()
        .snapshot::<Live>(root)
        .await?
        .unwrap_or_default();
    let settings = agent.conversation(root).settings().await?;
    let main_session = agent.main_actor(root).await?.map(|a: MainActor| a.session);
    let last_entry = match cached_last_entry {
        Some(cached) => cached,
        None => latest_conversation_entry(agent, root).await?,
    };
    let work = work_for_conversation(
        Subject::Conversation { conversation: root },
        root,
        root,
        main_session,
        None,
        "main".into(),
        root_archived,
        None,
        &live,
        &settings,
        last_entry,
    );
    cache.upsert_work(work, changed, removed);
    cache.sync_programs_for_conv(root, root, &live.programs, changed, removed);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn refresh_agent_work(
    agent: &Agent,
    root: ConversationId,
    id: ConversationId,
    rec: &AgentRecord,
    cached_last_entry: Option<Option<EntryId>>,
    cache: &mut RegistryCache,
    changed: &mut BTreeMap<Subject, Work>,
    removed: &mut BTreeSet<Subject>,
) -> Result<(), SessionError> {
    let live = agent
        .session()
        .snapshot::<Live>(id)
        .await?
        .unwrap_or_default();
    let settings = agent.conversation(id).settings().await?;
    let last_entry = match cached_last_entry {
        Some(cached) => cached,
        None => latest_conversation_entry(agent, id).await?,
    };
    let work = work_for_registered_agent(root, id, rec, &live, &settings, last_entry);
    cache.upsert_work(work, changed, removed);
    cache.sync_programs_for_conv(root, id, &live.programs, changed, removed);
    Ok(())
}

/// Latest durable conversation-owned entry ID on `conv_id` (matching `Frame::Position.after`).
/// Uses a fast 1-row scan first so archived/normal chats avoid reading 16 full entry payloads.
async fn latest_conversation_entry(
    agent: &Agent,
    conv_id: ConversationId,
) -> Result<Option<EntryId>, SessionError> {
    let mut cursor = None;
    let mut page_size = 1;
    loop {
        let query = EntryQuery {
            conversation: conv_id,
            oldest: None,
            newest: None,
            order: Some(ScanOrder::Descending),
        };
        let page = agent
            .session()
            .read(move |records| records.scan_entries(query, page_size, cursor))
            .await?;
        for entry in page.items {
            if !is_program_owned(&entry) {
                return Ok(Some(entry.id));
            }
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
        page_size = 16;
    }
    Ok(None)
}

fn work_for_registered_agent(
    root: ConversationId,
    id: ConversationId,
    rec: &AgentRecord,
    live: &Live,
    settings: &Settings,
    last_entry: Option<EntryId>,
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
        Subject::Conversation { conversation: id },
        root,
        rec.parent,
        session,
        origin,
        rec.name.clone(),
        rec.archived,
        bind_override,
        live,
        settings,
        last_entry,
    )
}

#[allow(clippy::too_many_arguments)]
fn work_for_conversation(
    subject: Subject,
    root: ConversationId,
    owner: ConversationId,
    session: Option<String>,
    origin: Option<WorkOrigin>,
    title: String,
    archived: bool,
    binding_state: Option<(WorkPhase, Option<String>, Option<String>)>,
    live: &Live,
    settings: &Settings,
    last_entry: Option<EntryId>,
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
        root,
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
        last_entry,
    }
}

fn work_for_program(root: ConversationId, owner: ConversationId, prog: &LiveProgram) -> Work {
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
        root,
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
        last_entry: None,
    }
}

fn origin_of(rec: &AgentRecord) -> Option<WorkOrigin> {
    Some(WorkOrigin {
        generation: rec.origin_generation?,
        call: rec.origin_call.clone()?,
        program: rec.origin_program,
    })
}

fn read(line: &str) -> Result<Command, String> {
    serde_json::from_str(line).map_err(|error| format!("Could not read command: {error}"))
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
