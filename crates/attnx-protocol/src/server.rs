use std::collections::{HashMap, HashSet, VecDeque};
use std::pin::pin;
use std::rc::Rc;

use attnx_agent::{
    Agent, AgentBindingState, BindDecision, Compact, Conversation, CreateOutcome, CreateSetup,
    ExpectedStopTarget, Input, MainActor, Registry, Settings, Skill, StopScope, StopSelection,
    WorkAction,
};
use futures::channel::oneshot;
use futures::future::{Either, LocalBoxFuture, pending, select};
use futures::stream::{FuturesUnordered, LocalBoxStream};
use futures::{FutureExt, Stream, StreamExt};
use serde_json::{Value, json};
use tireless::{
    ChangeWatch, ConversationId, EntryId, InputProgress, SessionChanges, SessionError,
    SubmissionProgress, TaskId,
};

use crate::program_view::ProgramView;
use crate::registry::{
    ProfileRegistry, REGISTRY_DOCUMENT_KINDS, RegistrySyncFuture, RegistrySyncResult,
    maybe_start_registry_sync,
};
use crate::view::{Frames, View};
use crate::wire::{
    AuthConfig, BesideEnd, Command, ForkSpec, Frame, Item, McpConfig, Message, Operation,
    PreviewScope, Setup, Subject, VERSION,
};

const EVERY_TOOL: &str = "*";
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
    NotFollowed {
        subject: Subject,
        why: String,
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

type ChatEvent = (u64, u64, ConversationId, View, Result<Frames, SessionError>);
type ProgramEvent = (u64, u64, TaskId, ProgramView, Result<Frames, SessionError>);
type ChangesFuture = LocalBoxFuture<'static, (ChangeWatch, Result<SessionChanges, SessionError>)>;
type LineFuture = LocalBoxFuture<'static, (u64, Option<String>, LocalBoxStream<'static, String>)>;
type CommandFuture<'a> = LocalBoxFuture<'a, (Lane, u64, Result<CommandEffect<'a>, SessionError>)>;
type ChatFuture = LocalBoxFuture<'static, Option<ChatEvent>>;
type ProgramFuture = LocalBoxFuture<'static, Option<ProgramEvent>>;
type BesideFuture<'a> = LocalBoxFuture<'a, (u64, Result<Vec<Message>, SessionError>)>;
type SkillsEvent = (
    u64,
    u64,
    ConversationId,
    View,
    Result<Vec<Skill>, SessionError>,
);
type SkillsFuture = LocalBoxFuture<'static, SkillsEvent>;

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
/// Nothing runs before the first accepted `Hello`, because only that brings the keys with which the
/// work of the last process goes on.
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
    // Lives on while other events are handled. Started again for each of them, it would wait for
    // commits that are newer each time, and never answer while chats are busy.
    let mut next_changes = drive_changes(agent.session().watch_changes(REGISTRY_DOCUMENT_KINDS));

    let mut lane_queues: HashMap<Lane, VecDeque<Command>> = HashMap::new();
    let mut busy_lanes: HashSet<Lane> = HashSet::new();

    let mut client_lines: FuturesUnordered<LineFuture> = FuturesUnordered::new();
    let mut command_futures: FuturesUnordered<CommandFuture<'_>> = FuturesUnordered::new();
    let mut chat_futures: FuturesUnordered<ChatFuture> = FuturesUnordered::new();
    let mut program_futures: FuturesUnordered<ProgramFuture> = FuturesUnordered::new();
    let mut questions: FuturesUnordered<BesideFuture<'_>> = FuturesUnordered::new();
    let mut skill_futures: FuturesUnordered<SkillsFuture> = FuturesUnordered::new();

    let (greet, greeted) = oneshot::channel();
    let mut greet = Some(greet);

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
                Changes(ChangeWatch, Result<SessionChanges, SessionError>),
                RegistrySyncDone(Result<RegistrySyncResult, SessionError>),
                Chat(Option<ChatEvent>),
                Program(Option<ProgramEvent>),
                Beside(u64, Result<Vec<Message>, SessionError>),
                Skills(SkillsEvent),
            }

            let event = {
                let f_conn = pin!(next_conn);
                let f_ext = pin!(next_ext);
                let f_line = pin!(next_line);
                let f_cmd = pin!(next_cmd);
                let f_chg = &mut next_changes;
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
                    Either::Left((Either::Right((Either::Left(((watch, ch), _)), _)), _)) => {
                        Event::Changes(watch, ch)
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
                    Either::Right((Either::Right((Either::Right((skills, _)), _)), _)) => {
                        Event::Skills(skills)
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
                    disconnect_client(conn_id, &mut clients, &mut registry);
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
                    if clients
                        .get(&conn_id)
                        .is_some_and(|client| client.hello_done)
                        && let Some(greet) = greet.take()
                    {
                        let _ = greet.send(());
                    }
                    if keep_open && clients.contains_key(&conn_id) {
                        client_lines.push(drive_line(conn_id, stream));
                    } else {
                        disconnect_client(conn_id, &mut clients, &mut registry);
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
                Event::Changes(watch, changes) => {
                    registry.merge_changes(changes?, registry_sync.is_some());
                    next_changes = drive_changes(watch);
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
                        Err(SessionError::Rejected(why)) => {
                            if is_current && let Some(client) = clients.get_mut(&conn_id) {
                                let conversation = conv_id;
                                client.end_follow(Subject::Conversation { conversation }, why);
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
                        // The client hears of changed skills before it hears that the chat is idle,
                        // so the view goes on after them.
                        let chat = agent.conversation(conv_id);
                        let skills = async move {
                            let skills = chat.skills().await;
                            (conn_id, follow_id, conv_id, view, skills)
                        };
                        skill_futures.push(skills.boxed_local());
                    } else {
                        client.start_chat_view(
                            conn_id,
                            follow_id,
                            conv_id,
                            view,
                            &mut chat_futures,
                        );
                    }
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
                        Err(SessionError::Rejected(why)) => {
                            if is_current && let Some(client) = clients.get_mut(&conn_id) {
                                client.end_follow(Subject::Program { program: pid }, why);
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
                        client.start_program_view(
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
                Event::Skills((conn_id, follow_id, conv_id, view, res)) => {
                    let is_current = clients.get(&conn_id).is_some_and(|c| {
                        c.followed_chats
                            .get(&conv_id)
                            .is_some_and(|(id, _)| *id == follow_id)
                    });
                    let skills = match res {
                        Ok(skills) => Some(skills),
                        Err(SessionError::Rejected(_)) => None,
                        Err(fatal) => return Err(fatal),
                    };
                    if is_current && let Some(client) = clients.get_mut(&conn_id) {
                        if let Some(skills) = skills {
                            emit_skills_if_changed(client, conv_id, skills);
                        }
                        client.start_chat_view(
                            conn_id,
                            follow_id,
                            conv_id,
                            view,
                            &mut chat_futures,
                        );
                    }
                }
            }
        }
    };

    let run = async {
        let _ = greeted.await;
        agent.runner().serve().await
    };

    match select(pin!(talk), pin!(run)).await {
        Either::Left((done, _)) => done,
        Either::Right((ended, _)) => Err(ended),
    }
}

pub(crate) struct ClientState {
    hello_done: bool,
    pub(crate) send: Rc<dyn Fn(Message)>,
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

    fn unfollow(&mut self, subject: Subject) {
        match subject {
            Subject::Conversation { conversation } => {
                self.followed_chats.remove(&conversation);
                self.last_skills.remove(&conversation);
            }
            Subject::Program { program } => {
                self.followed_programs.remove(&program);
            }
        }
    }

    /// Stops following and says why, so the client does not take the silence for a quiet chat.
    fn end_follow(&mut self, subject: Subject, why: String) {
        self.unfollow(subject);
        (self.send)(Message::FollowEnded { subject, why });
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
}

/// Forgets a client. What it asked for before it left is still carried out.
fn disconnect_client(
    conn_id: u64,
    clients: &mut HashMap<u64, ClientState>,
    registry: &mut ProfileRegistry,
) {
    clients.remove(&conn_id);
    registry.subscribers.remove(&conn_id);
    registry
        .pending_subscribers
        .retain(|(id, _)| *id != conn_id);
}

fn drive_changes(mut watch: ChangeWatch) -> ChangesFuture {
    async move {
        let changes = watch.next().await;
        (watch, changes)
    }
    .boxed_local()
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
    let queue = lane_queues.get_mut(&lane);
    let next_cmd = queue.and_then(|queue| match clients.contains_key(&conn_id) {
        true => queue.pop_front(),
        // Nobody is there to subscribe any more.
        false => std::iter::from_fn(|| queue.pop_front())
            .find(|cmd| !matches!(cmd, Command::SubscribeProfile)),
    });
    if let Some(cmd) = next_cmd {
        let send = match clients.get(&conn_id) {
            Some(client) => client.send.clone(),
            None => Rc::new(|_| {}),
        };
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
                client.unfollow(subject);
            }
        }
        CommandEffect::NotFollowed { subject, why } => {
            if let Some(client) = clients.get_mut(&conn_id) {
                client.end_follow(subject, why);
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
            // The answer to a question is not stored, so it is of no use without its client.
            if let Some(fut) = beside
                && clients.contains_key(&conn_id)
            {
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
            Err(SessionError::Rejected(why)) => Ok(CommandEffect::NotFollowed {
                subject: Subject::Conversation { conversation },
                why,
            }),
            other => other,
        },
        Command::FollowProgram { program, after } => {
            match handle_follow_program(agent, program, after, &send).await {
                Err(SessionError::Rejected(why)) => Ok(CommandEffect::NotFollowed {
                    subject: Subject::Program { program },
                    why,
                }),
                other => other,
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
        extra_tools: setup.extra_tools,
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
        return Ok(CommandEffect::NotFollowed {
            subject,
            why: format!(
                "Conversation {conversation} is not in this database. Start a new conversation instead."
            ),
        });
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
        return Ok(CommandEffect::NotFollowed {
            subject,
            why: format!(
                "Conversation {conversation} does not have position {at}. Reopen it from the start to load what is saved."
            ),
        });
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
        return Ok(CommandEffect::NotFollowed {
            subject,
            why: format!(
                "Program {program} is not in this database. Reopen the conversation to see its current programs."
            ),
        });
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
        return Ok(CommandEffect::NotFollowed {
            subject,
            why: format!(
                "Program {program} is not in this database. Reopen the conversation to see its current programs."
            ),
        });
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
        return Ok(CommandEffect::NotFollowed {
            subject,
            why: format!(
                "Program {program} does not have position {at}. Reopen it from the start to load what is saved."
            ),
        });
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
                    "Program {pid} cannot answer side questions. Send askBeside to a conversation."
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
                            "Agent {target_conv} is still starting. Try again in a moment."
                        ));
                        return Ok(CommandEffect::None);
                    }
                    AgentBindingState::Refused { .. } => {
                        reject(format!(
                            "Agent {target_conv} did not start because its session was refused."
                        ));
                        return Ok(CommandEffect::None);
                    }
                    AgentBindingState::Bound { .. } => {}
                }
            }
            if reg.is_archived(target_conv) {
                reject(format!(
                    "Conversation {target_conv} is archived. Restore it before asking a side question."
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
                    "Program {pid} cannot accept messages. Send submit to a conversation."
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
                    "Program {pid} cannot be reconfigured. Send configure to a conversation."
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
                extra_tools: setup.extra_tools,
            }
        }
        Operation::Compact { instructions } => {
            if let Some(pid) = target_program {
                reject(format!(
                    "Program {pid} cannot be compacted. Send compact to a conversation."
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
                    "Program {pid} cannot be continued. Send continue to a conversation."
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
                    "Only a running program can be moved to the background. Send move to a program."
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
                    "Only a conversation can be archived. Send archive to a conversation.".into(),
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
                    "Only a conversation can be restored. Send restore to a conversation.".into(),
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
            "Stopping a conversation and its agents works only on a root conversation. Send scope \"family\" to a root conversation."
                .into(),
        ),
        (Subject::Conversation { conversation }, None | Some(PreviewScope::Turn)) => {
            Ok(StopScope::Turn { conversation })
        }
        (Subject::Conversation { conversation }, Some(PreviewScope::Family)) => {
            if conversation != root {
                return Err(
                    "Stopping a conversation and its agents works only on a root conversation. Send scope \"family\" to a root conversation."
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
            extra_tools,
        } = setup;
        settings.cwd = cwd;
        settings.model = model.or_else(|| agent.first_model());
        settings.effort = effort;
        settings.instructions = instructions;
        let is_every = free_tools.iter().any(|tool| tool == EVERY_TOOL);
        settings.free_tools = (!is_every).then_some(free_tools);
        settings.extra_tools = extra_tools;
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
