use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::pin::pin;
use std::rc::Rc;

use attnx_agent::{
    Agent, AgentBindingState, AgentRecord, BindDecision, Compact, Conversation, CreateOutcome,
    CreateSetup, ExpectedStopTarget, Input, Live, LiveProgram, MainActor, ProgramState, Registry,
    Settings, Skill, SlotStatus, StopScope, StopSelection, WorkAction,
};
use attnx_kernel::{
    ConversationId, ConversationQuery, Document as _, EntryId, EntryQuery, ScanOrder,
    SessionChanges, SessionError, SubmissionProgress, TaskId,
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

type LineFuture = LocalBoxFuture<'static, (u64, Option<String>, LocalBoxStream<'static, String>)>;
type ChatFuture =
    LocalBoxFuture<'static, Option<(u64, ConversationId, View, Result<Frames, SessionError>)>>;
type ProgramFuture =
    LocalBoxFuture<'static, Option<(u64, TaskId, ProgramView, Result<Frames, SessionError>)>>;
type BesideFuture<'a> = LocalBoxFuture<'a, (u64, Result<Vec<Message>, SessionError>)>;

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
/// disconnected, or until the session fails with a fatal storage error.
///
/// Drives `agent.runner().serve()` cooperatively on the same single-threaded event loop, so
/// `Command::Ping` is answered only while the session loop is alive and responsive. Never calls
/// `stop_others`.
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

    let mut clients: HashMap<u64, ClientState> = HashMap::new();
    let mut registry = ProfileRegistry::default();
    let mut change_watch = agent.session().watch_changes(REGISTRY_DOCUMENT_KINDS);

    let mut client_lines: FuturesUnordered<LineFuture> = FuturesUnordered::new();
    let mut chat_futures: FuturesUnordered<ChatFuture> = FuturesUnordered::new();
    let mut program_futures: FuturesUnordered<ProgramFuture> = FuturesUnordered::new();
    let mut questions: FuturesUnordered<BesideFuture<'_>> = FuturesUnordered::new();

    let talk = async {
        loop {
            if connections_ended && clients.is_empty() {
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

            enum Event {
                NewConn(Option<ClientConnection>),
                External(Option<Message>),
                Line(u64, Option<String>, LocalBoxStream<'static, String>),
                Changes(Result<SessionChanges, SessionError>),
                Chat(Option<(u64, ConversationId, View, Result<Frames, SessionError>)>),
                Program(Option<(u64, TaskId, ProgramView, Result<Frames, SessionError>)>),
                Beside(u64, Result<Vec<Message>, SessionError>),
            }

            let event = {
                let f_conn = pin!(next_conn);
                let f_ext = pin!(next_ext);
                let f_line = pin!(next_line);
                let f_chg = pin!(change_watch.next());
                let f_chat = pin!(next_chat);
                let f_prog = pin!(next_prog);
                let f_q = pin!(next_question);

                let a = select(select(f_conn, f_ext), select(f_line, f_chg));
                let b = select(select(f_chat, f_prog), f_q);
                match select(a, b).await {
                    Either::Left((Either::Left((Either::Left((c, _)), _)), _)) => Event::NewConn(c),
                    Either::Left((Either::Left((Either::Right((m, _)), _)), _)) => {
                        Event::External(m)
                    }
                    Either::Left((Either::Right((Either::Left(((id, l, s), _)), _)), _)) => {
                        Event::Line(id, l, s)
                    }
                    Either::Left((Either::Right((Either::Right((ch, _)), _)), _)) => {
                        Event::Changes(ch)
                    }
                    Either::Right((Either::Left((Either::Left((chat, _)), _)), _)) => {
                        Event::Chat(chat)
                    }
                    Either::Right((Either::Left((Either::Right((prog, _)), _)), _)) => {
                        Event::Program(prog)
                    }
                    Either::Right((Either::Right(((id, ans), _)), _)) => Event::Beside(id, ans),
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
                    disconnect_client(conn_id, &mut clients, &mut registry);
                }
                Event::Line(conn_id, Some(line), stream) => {
                    let keep_open = handle_line(
                        agent,
                        config,
                        conn_id,
                        &line,
                        &mut clients,
                        &mut registry,
                        &mut chat_futures,
                        &mut program_futures,
                        &mut questions,
                    )
                    .await?;
                    if keep_open && clients.contains_key(&conn_id) {
                        client_lines.push(drive_line(conn_id, stream));
                    } else {
                        disconnect_client(conn_id, &mut clients, &mut registry);
                    }
                }
                Event::Changes(changes) => {
                    let changes = changes?;
                    if registry.subscribers.is_empty() {
                        registry.stale = true;
                    } else if changes.structure_changed || !registry.initialized || registry.stale {
                        registry.full_sync_and_broadcast(agent, &clients).await?;
                    } else if !changes.conversations.is_empty() {
                        registry
                            .incremental_sync_and_broadcast(agent, &changes.conversations, &clients)
                            .await?;
                    }
                }
                Event::Chat(None) => {}
                Event::Chat(Some((conn_id, conv_id, view, res))) => {
                    let frames = match res {
                        Ok(frames) => frames,
                        Err(SessionError::Rejected(_)) => {
                            if let Some(client) = clients.get_mut(&conn_id) {
                                client.followed_chats.remove(&conv_id);
                                client.last_skills.remove(&conv_id);
                            }
                            continue;
                        }
                        Err(fatal) => return Err(fatal),
                    };
                    let Some(client) = clients.get_mut(&conn_id) else {
                        continue;
                    };
                    if !client.followed_chats.contains_key(&conv_id) {
                        continue;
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
                    let send = client.send.clone();
                    let subject = Subject::Conversation {
                        conversation: conv_id,
                    };
                    for frame in frames {
                        send(Message::Stream { subject, frame });
                    }
                    if saw_end {
                        emit_skills_for_client(agent, client, conv_id).await?;
                    }
                    client.push_chat_view(conn_id, conv_id, view, &mut chat_futures);
                }
                Event::Program(None) => {}
                Event::Program(Some((conn_id, pid, view, res))) => {
                    let frames = match res {
                        Ok(frames) => frames,
                        Err(SessionError::Rejected(_)) => {
                            if let Some(client) = clients.get_mut(&conn_id) {
                                client.followed_programs.remove(&pid);
                            }
                            continue;
                        }
                        Err(fatal) => return Err(fatal),
                    };
                    let Some(client) = clients.get_mut(&conn_id) else {
                        continue;
                    };
                    if !client.followed_programs.contains_key(&pid) {
                        continue;
                    }
                    let terminal = view.is_terminal_caught_up();
                    let send = client.send.clone();
                    let subject = Subject::Program { program: pid };
                    for frame in frames {
                        send(Message::Stream { subject, frame });
                    }
                    if terminal {
                        client.followed_programs.remove(&pid);
                    } else {
                        client.push_program_view(conn_id, pid, view, &mut program_futures);
                    }
                }
                Event::Beside(conn_id, res) => {
                    let msgs = match res {
                        Ok(msgs) => msgs,
                        Err(SessionError::Rejected(_)) => continue,
                        Err(fatal) => return Err(fatal),
                    };
                    if let Some(client) = clients.get(&conn_id) {
                        for msg in msgs {
                            (client.send)(msg);
                        }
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

struct ClientState {
    hello_done: bool,
    send: Rc<dyn Fn(Message)>,
    followed_chats: HashMap<ConversationId, oneshot::Sender<()>>,
    followed_programs: HashMap<TaskId, oneshot::Sender<()>>,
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

    fn push_chat_view(
        &mut self,
        conn_id: u64,
        conv_id: ConversationId,
        view: View,
        chat_futures: &mut FuturesUnordered<ChatFuture>,
    ) {
        let (tx, rx) = oneshot::channel();
        self.followed_chats.insert(conv_id, tx);
        chat_futures.push(drive_chat_view(conn_id, conv_id, view, rx));
    }

    fn push_program_view(
        &mut self,
        conn_id: u64,
        pid: TaskId,
        view: ProgramView,
        program_futures: &mut FuturesUnordered<ProgramFuture>,
    ) {
        let (tx, rx) = oneshot::channel();
        self.followed_programs.insert(pid, tx);
        program_futures.push(drive_program_view(conn_id, pid, view, rx));
    }
}

fn disconnect_client(
    conn_id: u64,
    clients: &mut HashMap<u64, ClientState>,
    registry: &mut ProfileRegistry,
) {
    clients.remove(&conn_id);
    registry.subscribers.remove(&conn_id);
}

#[derive(Default)]
struct ProfileRegistry {
    initialized: bool,
    stale: bool,
    revision: u64,
    works: BTreeMap<Subject, Work>,
    subscribers: HashSet<u64>,
}

impl ProfileRegistry {
    async fn ensure_fresh(&mut self, agent: &Agent) -> Result<(), SessionError> {
        if !self.initialized || self.stale {
            let new_works = build_all_works(agent).await?;
            self.works = new_works;
            if self.revision == 0 {
                self.revision = 1;
            }
            self.initialized = true;
            self.stale = false;
        }
        Ok(())
    }

    async fn full_sync_and_broadcast(
        &mut self,
        agent: &Agent,
        clients: &HashMap<u64, ClientState>,
    ) -> Result<(), SessionError> {
        let new_works = build_all_works(agent).await?;
        self.initialized = true;
        self.stale = false;
        self.apply_diff_and_broadcast(new_works, None, clients);
        Ok(())
    }

    async fn incremental_sync_and_broadcast(
        &mut self,
        agent: &Agent,
        dirty: &BTreeSet<ConversationId>,
        clients: &HashMap<u64, ClientState>,
    ) -> Result<(), SessionError> {
        let mut touched_roots = BTreeSet::new();
        for &conv_id in dirty {
            let exists = agent
                .session()
                .read(move |records| records.conversation(conv_id))
                .await?;
            if exists.is_some() {
                touched_roots.insert(agent.root_of(conv_id).await?);
            } else {
                // Conversation disappeared (pruned): do a full sync.
                return self.full_sync_and_broadcast(agent, clients).await;
            }
        }
        let mut refreshed = BTreeMap::new();
        for &root_id in &touched_roots {
            build_tree_works(agent, root_id, &mut refreshed).await?;
        }
        self.apply_diff_and_broadcast(refreshed, Some(&touched_roots), clients);
        Ok(())
    }

    fn apply_diff_and_broadcast(
        &mut self,
        new_works: BTreeMap<Subject, Work>,
        scoped_roots: Option<&BTreeSet<ConversationId>>,
        clients: &HashMap<u64, ClientState>,
    ) {
        let mut changed = Vec::new();
        let mut removed = Vec::new();

        for (subject, work) in &new_works {
            if self.works.get(subject) != Some(work) {
                changed.push(work.clone());
            }
        }
        for (subject, old) in &self.works {
            let in_scope = scoped_roots.is_none_or(|roots| roots.contains(&old.root));
            if in_scope && !new_works.contains_key(subject) {
                removed.push(*subject);
            }
        }

        if changed.is_empty() && removed.is_empty() {
            return;
        }

        self.revision += 1;
        for work in &changed {
            self.works.insert(work.subject, work.clone());
        }
        for sub in &removed {
            self.works.remove(sub);
        }

        let msg = Message::Registry {
            revision: self.revision,
            full: false,
            changed,
            removed,
        };
        for &conn_id in &self.subscribers {
            if let Some(client) = clients.get(&conn_id) {
                (client.send)(msg.clone());
            }
        }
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
        res.map(|res| (conn_id, conv_id, view, res))
    }
    .boxed_local()
}

fn drive_program_view(
    conn_id: u64,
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
        res.map(|res| (conn_id, pid, view, res))
    }
    .boxed_local()
}

/// Processes one line from `conn_id`. Returns `Ok(true)` to keep the connection open or
/// `Ok(false)` to close it (failed `Hello`).
#[allow(clippy::too_many_arguments)]
async fn handle_line<'a>(
    agent: &'a Agent,
    config: &dyn ConfigHandler,
    conn_id: u64,
    line: &str,
    clients: &mut HashMap<u64, ClientState>,
    registry: &mut ProfileRegistry,
    chat_futures: &mut FuturesUnordered<ChatFuture>,
    program_futures: &mut FuturesUnordered<ProgramFuture>,
    questions: &mut FuturesUnordered<BesideFuture<'a>>,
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
        Command::Create {
            request,
            setup,
            actor,
            fork,
        } => {
            handle_create(agent, request, setup, actor, fork, &send).await?;
        }
        Command::Follow {
            conversation,
            after,
            setup,
            actor,
        } => {
            handle_follow(
                agent,
                conn_id,
                conversation,
                after,
                setup,
                actor,
                clients,
                chat_futures,
            )
            .await?;
        }
        Command::FollowProgram { program, after } => {
            handle_follow_program(agent, conn_id, program, after, clients, program_futures).await?;
        }
        Command::Leave { subject } => {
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
        Command::SubscribeProfile => {
            registry.ensure_fresh(agent).await?;
            let changed: Vec<Work> = registry.works.values().cloned().collect();
            send(Message::Registry {
                revision: registry.revision,
                full: true,
                changed,
                removed: Vec::new(),
            });
            registry.subscribers.insert(conn_id);
        }
        Command::Bind {
            conversation,
            request,
            session,
            anchor,
            refusal,
        } => {
            handle_bind(
                agent,
                conn_id,
                conversation,
                request,
                session,
                anchor,
                refusal,
                clients,
            )
            .await?;
        }
        Command::Work {
            subject,
            request,
            op,
        } => {
            if let Some(beside_fut) =
                handle_work(agent, conn_id, subject, request, op, clients).await?
            {
                questions.push(beside_fut);
            }
        }
        Command::UpdateConfig { auth, catalog, mcp } => match config.apply(auth, catalog, mcp) {
            Ok(()) => {
                send(Message::ConfigUpdated {
                    models: agent.models(),
                });
            }
            Err(why) => {
                send(Message::Refused { why, request: None });
            }
        },
        Command::Prune { conversations } => {
            let report = agent.prune(&conversations).await?;
            for &deleted in &report.deleted {
                for client in clients.values_mut() {
                    client.followed_chats.remove(&deleted);
                    client.last_skills.remove(&deleted);
                }
            }
            send(Message::Pruned {
                deleted: report.deleted,
                deferred: report.deferred,
                pruned_receipts: report.pruned_receipts,
            });
        }
        Command::Ping { id } => {
            // Checked directly on the Session's own single-threaded event loop.
            agent.session().check_open()?;
            send(Message::Pong { id });
        }
    }
    Ok(true)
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

#[allow(clippy::too_many_arguments)]
async fn handle_follow(
    agent: &Agent,
    conn_id: u64,
    conversation: ConversationId,
    after: Option<EntryId>,
    setup: Option<Setup>,
    actor: Option<MainActor>,
    clients: &mut HashMap<u64, ClientState>,
    chat_futures: &mut FuturesUnordered<ChatFuture>,
) -> Result<(), SessionError> {
    let Some(send) = clients.get(&conn_id).map(|c| c.send.clone()) else {
        return Ok(());
    };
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
        return Ok(());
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
        return Ok(());
    }

    // Only update durable actor if explicitly provided; omitting `actor` preserves the stored one.
    if let Some(actor) = actor {
        agent.set_main_actor(conversation, Some(actor)).await?;
    }
    if let Some(setup) = setup {
        configure(agent, &chat, setup).await?;
    }

    if let Some(client) = clients.get_mut(&conn_id) {
        // Force fresh skills emission on (re-)follow.
        client.last_skills.remove(&conversation);
        emit_skills_for_client(agent, client, conversation).await?;
        client.push_chat_view(conn_id, conversation, view, chat_futures);
    }
    Ok(())
}

async fn handle_follow_program(
    agent: &Agent,
    conn_id: u64,
    program: TaskId,
    after: Option<EntryId>,
    clients: &mut HashMap<u64, ClientState>,
    program_futures: &mut FuturesUnordered<ProgramFuture>,
) -> Result<(), SessionError> {
    let Some(send) = clients.get(&conn_id).map(|c| c.send.clone()) else {
        return Ok(());
    };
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
        return Ok(());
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
        return Ok(());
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
        return Ok(());
    }

    if let Some(client) = clients.get_mut(&conn_id) {
        client.push_program_view(conn_id, program, view, program_futures);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn handle_bind(
    agent: &Agent,
    conn_id: u64,
    conversation: ConversationId,
    request: String,
    session: Option<String>,
    anchor: Option<String>,
    refusal: Option<String>,
    clients: &mut HashMap<u64, ClientState>,
) -> Result<(), SessionError> {
    let Some(send) = clients.get(&conn_id).map(|c| c.send.clone()) else {
        return Ok(());
    };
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
        return Ok(());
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
            return Ok(());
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
            for client in clients.values_mut() {
                if client.followed_chats.contains_key(&conversation) {
                    emit_skills_for_client(agent, client, conversation).await?;
                }
            }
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
    Ok(())
}

async fn handle_work<'a>(
    agent: &'a Agent,
    conn_id: u64,
    subject: Subject,
    request: String,
    op: Operation,
    clients: &mut HashMap<u64, ClientState>,
) -> Result<Option<BesideFuture<'a>>, SessionError> {
    let Some(send) = clients.get(&conn_id).map(|c| c.send.clone()) else {
        return Ok(None);
    };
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
                return Ok(None);
            }
            let root = agent.root_of(conversation).await?;
            (root, conversation, None)
        }
        Subject::Program { program: pid } => {
            let Some(info) = agent.program_task(pid).await? else {
                reject(format!("Program {pid} was not found."));
                return Ok(None);
            };
            let owner = info.conversation;
            let exists = agent
                .session()
                .read(move |records| records.conversation(owner))
                .await?
                .is_some();
            if !exists {
                reject(format!("Program {pid} was not found."));
                return Ok(None);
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
                    return Ok(None);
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
            return Ok(None);
        }
        Operation::AskBeside { question } => {
            if let Subject::Program { program: pid } = subject {
                reject(format!(
                    "Program {pid} cannot answer side questions (askBeside). Send askBeside to a conversation."
                ));
                return Ok(None);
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
                        return Ok(None);
                    }
                    AgentBindingState::Refused { .. } => {
                        reject(format!(
                            "Agent {target_conv} never started because host binding was refused."
                        ));
                        return Ok(None);
                    }
                    AgentBindingState::Bound { .. } => {}
                }
            }
            if reg.is_archived(target_conv) {
                reject(format!(
                    "Agent {target_conv} is archived. Restore it before asking a side question."
                ));
                return Ok(None);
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
                    "Program {pid} cannot accept messages (submit). Send messages to a conversation."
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
                    "Program {pid} cannot be reconfigured (configure). Configure a conversation instead."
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
                    "Program {pid} cannot be compacted (compact). Compact a conversation instead."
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
                    "Program {pid} cannot be continued (continue). Continue a conversation instead."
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
            let Subject::Conversation { conversation } = subject else {
                reject(
                    "Only a conversation can be archived (archive requires a conversation subject)."
                        .into(),
                );
                return Ok(None);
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
                return Ok(None);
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
                    return Ok(None);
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
                        if agent.root_of(info.conversation).await? != root {
                            reject(format!(
                                "Nothing was stopped because expected program {pid} does not belong to conversation {root}."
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
    let (receipt, outcome) = agent.execute_work(root, key, fp, action).await?;

    send(Message::Receipt {
        subject,
        request: request.clone(),
        accepted: receipt.accepted,
        reason: receipt.reason,
        value: receipt.value,
    });

    // Emit Submission frames for affected user/compact requests to every connection following
    // the conversation.
    let mut emitted_subs = HashSet::new();
    for (conv_id, req_id) in outcome.submission_updates {
        if emitted_subs.insert((conv_id, req_id.clone())) {
            emit_submission(agent, conv_id, req_id, clients).await?;
        }
    }
    if outcome.replayed
        && receipt.accepted
        && let Some(req_id) = replay_sub_req
        && emitted_subs.insert((target_conv, req_id.clone()))
    {
        emit_submission(agent, target_conv, req_id, clients).await?;
    }

    if is_configure && receipt.accepted {
        for client in clients.values_mut() {
            if client.followed_chats.contains_key(&target_conv) {
                emit_skills_for_client(agent, client, target_conv).await?;
            }
        }
    }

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

async fn emit_skills_for_client(
    agent: &Agent,
    client: &mut ClientState,
    conv_id: ConversationId,
) -> Result<(), SessionError> {
    let skills = agent.conversation(conv_id).skills().await?;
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
    Ok(())
}

async fn emit_submission(
    agent: &Agent,
    conv_id: ConversationId,
    request: String,
    clients: &HashMap<u64, ClientState>,
) -> Result<(), SessionError> {
    let chat = agent.conversation(conv_id);
    let submission = chat.submission(&request).await?;
    if let Some(SubmissionProgress::Input(progress)) = submission.map(|s| s.progress) {
        let msg = Message::Stream {
            subject: Subject::Conversation {
                conversation: conv_id,
            },
            frame: Frame::Submission { request, progress },
        };
        for client in clients.values() {
            if client.followed_chats.contains_key(&conv_id) {
                (client.send)(msg.clone());
            }
        }
    }
    Ok(())
}

async fn ask_beside(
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
        subject,
        frame: Frame::Beside {
            request,
            end,
            usage,
        },
    }])
}

async fn build_all_works(agent: &Agent) -> Result<BTreeMap<Subject, Work>, SessionError> {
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
    }
    let mut works = BTreeMap::new();
    for root in roots {
        build_tree_works(agent, root, &mut works).await?;
    }
    Ok(works)
}

async fn build_tree_works(
    agent: &Agent,
    root: ConversationId,
    works: &mut BTreeMap<Subject, Work>,
) -> Result<(), SessionError> {
    let reg = agent
        .session()
        .snapshot::<Registry>(root)
        .await?
        .unwrap_or_default();

    let main_live = agent
        .session()
        .snapshot::<Live>(root)
        .await?
        .unwrap_or_default();
    let main_settings = agent.conversation(root).settings().await?;
    let main_session = agent.main_actor(root).await?.map(|a: MainActor| a.session);
    let main_last_entry = latest_conversation_entry(agent, root).await?;
    works.insert(
        Subject::Conversation { conversation: root },
        work_for_conversation(
            Subject::Conversation { conversation: root },
            root,
            root,
            main_session,
            None,
            "main".into(),
            reg.root_archived,
            None,
            &main_live,
            &main_settings,
            main_last_entry,
        ),
    );
    for prog in &main_live.programs {
        works.insert(
            Subject::Program { program: prog.task },
            work_for_program(root, root, prog),
        );
    }

    for (&id, rec) in &reg.agents {
        let exists = agent
            .session()
            .read(move |records| records.conversation(id))
            .await?
            .is_some();
        if !exists {
            continue;
        }
        let live = agent
            .session()
            .snapshot::<Live>(id)
            .await?
            .unwrap_or_default();
        let settings = agent.conversation(id).settings().await?;
        let last_entry = latest_conversation_entry(agent, id).await?;
        works.insert(
            Subject::Conversation { conversation: id },
            work_for_registered_agent(root, id, rec, &live, &settings, last_entry),
        );
        for prog in &live.programs {
            works.insert(
                Subject::Program { program: prog.task },
                work_for_program(root, id, prog),
            );
        }
    }
    Ok(())
}

/// Latest durable conversation-owned entry ID on `conv_id` (matching `Frame::Position.after`).
async fn latest_conversation_entry(
    agent: &Agent,
    conv_id: ConversationId,
) -> Result<Option<EntryId>, SessionError> {
    let mut cursor = None;
    loop {
        let query = EntryQuery {
            conversation: conv_id,
            oldest: None,
            newest: None,
            order: Some(ScanOrder::Descending),
        };
        let page = agent
            .session()
            .read(move |records| records.scan_entries(query, 16, cursor))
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
