//! Protocol 2 end-to-end tests on `attnx_protocol::serve` and `serve_profile`:
//! uniform `Subject::Conversation | Program`, multi-root `Create`/`Follow`/`FollowProgram`/`Leave`,
//! `SubscribeProfile` (`Message::Registry` with durable `lastEntry`), deferred binding, symmetric
//! root/agent archive and restore, atomic durable receipts, preview/group stops, durable usage
//! records, scoped skills, `Prune`, `Ping`, `UpdateConfig`, and F10 mid-text reconnect guard.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use attnx_agent::*;
use attnx_codemode::CodeMode;
use attnx_models::*;
use attnx_protocol::{
    AuthConfig, ClientConnection, Command, ConfigHandler, Frame, Item, McpConfig, Message,
    NoConfig, Subject, VERSION, Work, WorkPhase, serve, serve_profile,
};
use attnx_telemetry::Telemetry;
use futures::FutureExt;
use futures::channel::mpsc::{UnboundedSender, unbounded};
use futures::future::LocalBoxFuture;
use futures::stream::StreamExt;
use serde_json::{Value, json};
use tireless::{Clock, ConversationId, EntryId, TaskId};
use tireless_storage_tests::host::{Host as Machine, set_work_drain};

/// Model that routes turns by matching a substring in the request's user/system text,
/// falling back to `"default"`.
struct RoutedModel {
    queues: RefCell<HashMap<String, VecDeque<Turn>>>,
    requests: RefCell<Vec<Request>>,
}

impl RoutedModel {
    fn new(routes: impl IntoIterator<Item = (&'static str, Vec<Turn>)>) -> Rc<Self> {
        let map = routes
            .into_iter()
            .map(|(k, v)| (k.to_owned(), VecDeque::from(v)))
            .collect();
        Rc::new(Self {
            queues: RefCell::new(map),
            requests: RefCell::new(Vec::new()),
        })
    }

    fn push(&self, key: &str, turn: Turn) {
        self.queues
            .borrow_mut()
            .entry(key.to_owned())
            .or_default()
            .push_back(turn);
    }

    fn route_key(&self, request: &Request) -> String {
        let mut text = String::new();
        for msg in &request.messages {
            match msg {
                attnx_models::Message::System(s) => {
                    for sec in s.sections.values().flatten() {
                        text.push_str(sec);
                        text.push('\n');
                    }
                }
                attnx_models::Message::User(u) => {
                    for part in &u.content {
                        if let Part::Text { text: t } = part {
                            text.push_str(t);
                            text.push('\n');
                        }
                    }
                }
                _ => {}
            }
        }
        let queues = self.queues.borrow();
        let mut keys: Vec<_> = queues.keys().filter(|k| k.as_str() != "default").collect();
        keys.sort_by_key(|k| std::cmp::Reverse(k.len()));
        for key in keys {
            if text.contains(key.as_str()) {
                return key.clone();
            }
        }
        "default".to_owned()
    }
}

impl Provider for RoutedModel {
    fn name(&self) -> &str {
        "scripted"
    }

    fn models(&self) -> Vec<Model> {
        Scripted::default().models()
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        self.requests.borrow_mut().push(request.clone());
        let key = self.route_key(&request);
        let turn = self
            .queues
            .borrow_mut()
            .get_mut(&key)
            .and_then(|q| q.pop_front());
        async move {
            let turn = turn.unwrap_or_else(|| panic!("no scripted turn left for route {key:?}"));
            Scripted::new([turn]).answer(request, answer).await
        }
        .boxed_local()
    }
}

fn turn_text(text: &str) -> Turn {
    Turn::say(text).using(Usage {
        input: 10,
        output: 5,
        ..Usage::default()
    })
}

fn turn_call(id: &str, name: &str, args: Value) -> Turn {
    Turn::call(id, name, args).using(Usage {
        input: 12,
        output: 6,
        ..Usage::default()
    })
}

fn turn_fail(err: CallError) -> Turn {
    Turn::default().and_fail(err)
}

type SeenActors = Rc<RefCell<Vec<(String, Option<CallActor>)>>>;

/// Tool that records `call.actor()` on every invocation and returns it as text.
struct EchoActor {
    seen: SeenActors,
}

impl EchoActor {
    fn new() -> (Self, SeenActors) {
        let seen: SeenActors = Rc::default();
        (Self { seen: seen.clone() }, seen)
    }
}

impl Tool for EchoActor {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "echo_actor".into(),
            description: "Records the call's actor.".into(),
            parameters: json!({
                "type": "object",
                "properties": { "tag": { "type": "string" } },
            }),
        }
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let tag = call
                .arguments::<Value>()
                .ok()
                .and_then(|v| v["tag"].as_str().map(str::to_owned))
                .unwrap_or_default();
            let actor = call.actor().cloned();
            self.seen.borrow_mut().push((tag.clone(), actor.clone()));
            Ok(ToolOutput::text(
                json!({"tag": tag, "actor": actor}).to_string(),
            ))
        }
        .boxed_local()
    }
}

/// Tool that sleeps on the fake clock and writes incremental output.
struct Nap(Rc<dyn Clock>);

impl Tool for Nap {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "nap".into(),
            description: "Sleeps on the virtual clock.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "ms": { "type": "integer" },
                    "label": { "type": "string" }
                },
            }),
        }
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let args: Value = call.arguments()?;
            let ms = args["ms"].as_u64().unwrap_or(100);
            let label = args["label"].as_str().unwrap_or("napped").to_owned();
            call.put_out(&format!("start:{label}\n"));
            self.0.sleep_until(self.0.now() + ms).await;
            call.put_out(&format!("done:{label}\n"));
            Ok(ToolOutput::text(format!("slept:{label}")))
        }
        .boxed_local()
    }
}

/// Client state tracking every protocol-2 message, per-subject streams, cursors, and registry.
#[derive(Default)]
struct ProtoClient {
    messages: Vec<Message>,
    ready: bool,
    created: HashMap<String, ConversationId>,
    registry: BTreeMap<Subject, Work>,
    streams: BTreeMap<Subject, Vec<Frame>>,
    positions: BTreeMap<Subject, EntryId>,
    receipts: Vec<Message>,
    bounds: Vec<Message>,
    refused: Vec<String>,
    follows_ended: Vec<(Subject, String)>,
    unreadable: BTreeMap<Subject, String>,
    lost: Vec<Message>,
    pongs: Vec<String>,
    pruned: Vec<Message>,
    config_updated: usize,
    skills: BTreeMap<Subject, Vec<Vec<Skill>>>,
    usage_records: BTreeMap<Subject, Vec<(EntryId, AttemptUsage)>>,
}

impl ProtoClient {
    fn take(&mut self, msg: Message) {
        self.messages.push(msg.clone());
        match msg {
            Message::Ready { .. } => {
                self.ready = true;
            }
            Message::Created {
                request,
                conversation,
            } => {
                self.created.insert(request, conversation);
            }
            Message::Registry {
                full,
                changed,
                removed,
                unreadable,
                ..
            } => {
                if full {
                    self.registry.clear();
                    self.unreadable.clear();
                }
                for w in changed {
                    self.unreadable.remove(&w.subject);
                    self.registry.insert(w.subject, w);
                }
                for s in removed {
                    self.unreadable.remove(&s);
                    self.registry.remove(&s);
                }
                for chat in unreadable {
                    self.registry.remove(&chat.subject);
                    self.unreadable.insert(chat.subject, chat.why);
                }
            }
            Message::Stream { subject, frame } => {
                match &frame {
                    Frame::Position { after } => {
                        self.positions.insert(subject, *after);
                    }
                    Frame::Skills { skills } => {
                        self.skills.entry(subject).or_default().push(skills.clone());
                    }
                    Frame::UsageRecord { id, usage } => {
                        self.usage_records
                            .entry(subject)
                            .or_default()
                            .push((*id, usage.clone()));
                    }
                    _ => {}
                }
                self.streams.entry(subject).or_default().push(frame);
            }
            Message::Receipt { .. } => self.receipts.push(msg),
            Message::Bound { .. } => self.bounds.push(msg),
            Message::Refused { why, .. } => self.refused.push(why),
            Message::FollowEnded { subject, why } => self.follows_ended.push((subject, why)),
            Message::Lost { .. } => self.lost.push(msg),
            Message::Pong { id } => self.pongs.push(id),
            Message::Pruned { .. } => self.pruned.push(msg),
            Message::ConfigUpdated { .. } => self.config_updated += 1,
            Message::Event { .. } | Message::Problem { .. } | Message::McpReady { .. } => {}
        }
    }

    fn receipt(&self, request: &str) -> Option<&Message> {
        self.receipts
            .iter()
            .rev()
            .find(|m| matches!(m, Message::Receipt { request: r, .. } if r == request))
    }

    fn bound(&self, request: &str) -> Option<&Message> {
        self.bounds
            .iter()
            .rev()
            .find(|m| matches!(m, Message::Bound { request: r, .. } if r == request))
    }

    fn work_of(&self, subject: Subject) -> Option<&Work> {
        self.registry.get(&subject)
    }

    fn spawned_agents(&self, root: ConversationId) -> Vec<ConversationId> {
        self.registry
            .values()
            .filter_map(|w| match w.subject {
                Subject::Conversation { conversation }
                    if w.root == root && conversation != root =>
                {
                    Some(conversation)
                }
                _ => None,
            })
            .collect()
    }

    fn programs(&self) -> Vec<TaskId> {
        self.registry
            .keys()
            .filter_map(|s| match s {
                Subject::Program { program } => Some(*program),
                _ => None,
            })
            .collect()
    }
}

type SkillFinder = Box<dyn Fn(&Settings) -> SkillList>;

struct Rig {
    machine: Machine,
    agent: Agent,
    commands: Option<UnboundedSender<String>>,
    client: Rc<RefCell<ProtoClient>>,
    actors: SeenActors,
}

impl Rig {
    fn start(
        machine: Machine,
        model: Rc<RoutedModel>,
        binding: AgentBinding,
        skills: Option<SkillFinder>,
    ) -> Self {
        set_work_drain(attnx_codemode::wait_for_stretches);
        let client: Rc<RefCell<ProtoClient>> = Rc::default();
        let (echo, actors) = EchoActor::new();
        let clock = Rc::new(machine.clock());
        let send = {
            let client = client.clone();
            move |msg: Message| {
                let line = serde_json::to_string(&msg).unwrap();
                let parsed: Message = serde_json::from_str(&line).unwrap();
                client.borrow_mut().take(parsed);
            }
        };
        let telemetry = Telemetry::to({
            let send = send.clone();
            move |event| send(Message::Event { event })
        });
        let mut host = Host::default()
            .provider(model.clone())
            .tool(Nap(clock))
            .tool(echo)
            .tool(CodeMode)
            .with_agents(binding)
            .with_movable_programs()
            .telemetry(telemetry);
        if let Some(skills) = skills {
            host = host.skills(skills);
        }
        let agent = machine
            .run(Agent::open(machine.storage(), machine.clock(), host))
            .unwrap();
        let (commands, lines) = unbounded();
        let serve_agent = agent.clone();
        machine.spawn(async move {
            let _ = serve(&serve_agent, lines, send).await;
        });
        Self {
            machine,
            agent,
            commands: Some(commands),
            client,
            actors,
        }
    }

    fn send(&self, cmd: Value) {
        self.commands
            .as_ref()
            .unwrap()
            .unbounded_send(cmd.to_string())
            .unwrap();
        self.machine.work();
    }

    fn hello_and_subscribe(&self) {
        self.send(json!({"type": "hello", "protocol": VERSION}));
        self.send(json!({"type": "subscribeProfile"}));
    }

    fn follow(
        &self,
        conversation: ConversationId,
        after: Option<EntryId>,
        setup: Option<Value>,
        actor: Option<Value>,
    ) {
        let mut cmd = json!({
            "type": "follow",
            "conversation": conversation,
        });
        if let Some(after) = after {
            cmd["after"] = json!(after);
        }
        if let Some(setup) = setup {
            cmd["setup"] = setup;
        }
        if let Some(actor) = actor {
            cmd["actor"] = actor;
        }
        self.send(cmd);
    }

    fn follow_program(&self, program: TaskId, after: Option<EntryId>) {
        let mut cmd = json!({
            "type": "followProgram",
            "program": program,
        });
        if let Some(after) = after {
            cmd["after"] = json!(after);
        }
        self.send(cmd);
    }

    fn open_root(&self, setup: Value, actor: Option<Value>) -> ConversationId {
        self.hello_and_subscribe();
        let root = ConversationId(1);
        self.follow(root, None, Some(setup), actor);
        root
    }

    fn work(&self, subject: Subject, request: &str, op: Value) {
        let mut cmd = json!({
            "type": "work",
            "subject": subject,
            "request": request,
        });
        cmd.as_object_mut()
            .unwrap()
            .extend(op.as_object().unwrap().clone());
        self.send(cmd);
    }

    fn pass(&self, ms: u64) {
        self.machine.pass(ms);
    }

    fn crash_and_reopen(
        self,
        model: Rc<RoutedModel>,
        binding: AgentBinding,
        skills: Option<SkillFinder>,
    ) -> (Self, Rc<RefCell<ProtoClient>>) {
        let old_client = self.client;
        self.machine.crash();
        self.machine.release_disk();
        let rig = Rig::start(self.machine, model, binding, skills);
        (rig, old_client)
    }

    fn close_and_reopen(
        mut self,
        model: Rc<RoutedModel>,
        binding: AgentBinding,
        skills: Option<SkillFinder>,
    ) -> (Self, Rc<RefCell<ProtoClient>>) {
        let old_client = self.client;
        self.commands.take();
        self.machine.work();
        self.machine.run(self.agent.session().close()).unwrap();
        self.machine.release_disk();
        let rig = Rig::start(self.machine, model, binding, skills);
        (rig, old_client)
    }
}

fn setup_json(free: &[&str], cwd: Option<&str>) -> Value {
    let mut s = json!({
        "model": {"provider": "scripted", "model": "one"},
        "freeTools": free,
    });
    if let Some(cwd) = cwd {
        s["cwd"] = json!(cwd);
    }
    s
}

#[test]
fn protocol_version_and_wire_subject_strictness() {
    assert_eq!(VERSION, 2);

    // Subject strict parsing: only `{"conversation": id}` or `{"program": id}`.
    assert_eq!(
        serde_json::from_value::<Subject>(json!({"conversation": 1})).unwrap(),
        Subject::conversation(ConversationId(1))
    );
    assert_eq!(
        serde_json::from_value::<Subject>(json!({"program": 5})).unwrap(),
        Subject::program(TaskId(5))
    );
    assert!(serde_json::from_value::<Subject>(json!({"main": true})).is_err());
    assert!(serde_json::from_value::<Subject>(json!({"agent": 2})).is_err());
    assert!(serde_json::from_value::<Subject>(json!({"conversation": 2, "program": 3})).is_err());
    assert!(serde_json::from_value::<Subject>(json!({})).is_err());
    assert!(serde_json::from_value::<Subject>(json!({"conversation": 1, "extra": 1})).is_err());

    // Legacy v1 top-level command fails deserialization.
    assert!(
        serde_json::from_value::<Command>(json!({
            "type": "submit",
            "request": "r1",
            "content": [{"type": "text", "text": "hi"}]
        }))
        .is_err()
    );

    // Protocol 1 hello is refused and closes the connection.
    let model = RoutedModel::new([]);
    let rig = Rig::start(Machine::new(), model, AgentBinding::Deferred, None);
    rig.send(json!({"type": "hello", "protocol": 1}));
    let c = rig.client.borrow();
    assert_eq!(c.refused.len(), 1);
    assert!(c.refused[0].contains("protocol 2"), "{:?}", c.refused);
    assert!(!c.ready);
}

#[test]
fn follow_preflight_rejects_invalid_targets_and_cursors_without_mutating() {
    let model = RoutedModel::new([
        (
            "default",
            vec![
                turn_call(
                    "c1",
                    "agent",
                    json!({"action": "spawn", "name": "worker", "task": "WORKER_TASK"}),
                ),
                turn_call(
                    "c2",
                    "codemode",
                    json!({
                        "code": "return await tools.nap({ms: 500, label: 'bg'});",
                        "background": true,
                        "description": "Long bg nap"
                    }),
                ),
                turn_text("Launched both."),
                turn_text("Worker report noted."),
                turn_text("Background program noted."),
            ],
        ),
        ("WORKER_TASK", vec![turn_text("Worker ready.")]),
    ]);
    let rig = Rig::start(Machine::new(), model, AgentBinding::Deferred, None);
    let root = rig.open_root(
        setup_json(&["codemode", "nap", "echo_actor", "agent"], None),
        None,
    );
    rig.work(
        Subject::conversation(root),
        "start",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );
    let agent_id = rig.client.borrow().spawned_agents(root)[0];
    let bind_req = rig
        .client
        .borrow()
        .work_of(Subject::conversation(agent_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "conversation": agent_id,
        "request": bind_req,
        "session": "sess-worker",
    }));
    let prog_id = rig.client.borrow().programs()[0];
    rig.follow(agent_id, None, None, None);
    rig.follow_program(prog_id, None);
    let main_pos = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::conversation(root))
        .unwrap();
    let prog_pos = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::program(prog_id))
        .unwrap();

    // Invalid Follow / FollowProgram commands emit Lost + FollowEnded for their subject, without
    // closing the connection or stopping the live background program.
    for cmd in [
        json!({"type": "follow", "conversation": 9999}),
        json!({"type": "follow", "conversation": root, "after": 999999}),
        json!({"type": "follow", "conversation": agent_id, "after": main_pos}),
        json!({"type": "follow", "conversation": root, "after": prog_pos}),
        json!({"type": "followProgram", "program": prog_id, "after": 999999}),
        json!({"type": "followProgram", "program": 888888, "after": 1}),
    ] {
        let lost_before = rig.client.borrow().lost.len();
        rig.send(cmd.clone());
        assert_eq!(rig.client.borrow().lost.len(), lost_before + 1, "{cmd}");
        let subject = match cmd.get("program") {
            Some(program) => json!({"program": program}),
            None => json!({"conversation": cmd["conversation"]}),
        };
        let (ended, _) = rig.client.borrow().follows_ended.last().unwrap().clone();
        assert_eq!(json!(ended), subject, "{cmd}");
    }

    // The background program on root must STILL be running.
    assert_eq!(
        rig.client
            .borrow()
            .work_of(Subject::program(prog_id))
            .unwrap()
            .phase,
        WorkPhase::Background
    );
    rig.follow_program(prog_id, Some(prog_pos));
    rig.pass(500);
    let prog_frames = rig
        .client
        .borrow()
        .streams
        .get(&Subject::program(prog_id))
        .unwrap()
        .clone();
    assert!(
        prog_frames.iter().any(|f| matches!(
            f,
            Frame::Item {
                item: Item::Call {
                    tool,
                    end: Some(attnx_telemetry::ToolCallEnd::Done),
                    ..
                },
                ..
            } if tool == "nap"
        )),
        "program stream should contain its nested nap call: {prog_frames:?}"
    );
}

#[test]
fn views_txt_independent_streams_cursors_and_terminal_catchup() {
    let model = RoutedModel::new([
        (
            "default",
            vec![
                turn_call(
                    "c1",
                    "codemode",
                    json!({
                        "code": "return await tools.nap({ms: 300, label: 'bgprog'});",
                        "background": true,
                        "description": "Bg task"
                    }),
                ),
                turn_call(
                    "c2",
                    "agent",
                    json!({"action": "spawn", "name": "ephemeral", "task": "ONCE_TASK", "once": true}),
                ),
                turn_text("Main finished turn 1."),
                turn_text("Main saw bg finish."),
            ],
        ),
        (
            "ONCE_TASK",
            vec![
                turn_call("sc1", "nap", json!({"ms": 200, "label": "childnap"})),
                turn_text("Once agent done."),
            ],
        ),
    ]);

    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Deferred, None);
    let root = rig.open_root(
        setup_json(&["codemode", "nap", "echo_actor", "agent"], None),
        None,
    );
    rig.work(
        Subject::conversation(root),
        "req-1",
        json!({"op": "submit", "content": [{"type": "text", "text": "kick off"}]}),
    );
    let agent_id = rig.client.borrow().spawned_agents(root)[0];
    let bind_req = rig
        .client
        .borrow()
        .work_of(Subject::conversation(agent_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "conversation": agent_id,
        "request": bind_req,
        "session": "sess-once",
    }));
    let prog_id = rig.client.borrow().programs()[0];
    rig.follow(agent_id, None, None, None);
    rig.follow_program(prog_id, None);

    let main_after_mid = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::conversation(root))
        .unwrap();
    let agent_after_mid = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::conversation(agent_id))
        .unwrap();
    let prog_after_mid = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::program(prog_id))
        .unwrap();

    // Verify program nested call is NOT in root's stream.
    {
        let c = rig.client.borrow();
        let main_frames = c.streams.get(&Subject::conversation(root)).unwrap();
        assert!(
            !main_frames.iter().any(
                |f| matches!(f, Frame::Item { item: Item::Call { tool, .. }, .. } if tool == "nap")
            ),
            "program's nested nap must never leak into root stream"
        );
    }

    rig.pass(400);
    let (rig2, _) = rig.close_and_reopen(model, AgentBinding::Deferred, None);
    rig2.hello_and_subscribe();
    rig2.follow(root, Some(main_after_mid), None, None);
    rig2.follow(agent_id, Some(agent_after_mid), None, None);
    rig2.follow_program(prog_id, Some(prog_after_mid));

    let p = rig2.client.borrow();
    assert!(p.refused.is_empty(), "{:?}", p.refused);

    let agent_frames = p.streams.get(&Subject::conversation(agent_id)).unwrap();
    assert!(
        agent_frames
            .iter()
            .any(|f| matches!(f, Frame::Item { item: Item::Text { text }, .. } if text == "Once agent done.")),
        "{agent_frames:?}"
    );
    assert!(
        agent_frames.iter().any(|f| matches!(
            f,
            Frame::Item {
                item: Item::End(_),
                ..
            }
        )),
        "{agent_frames:?}"
    );
    assert!(*p.positions.get(&Subject::conversation(agent_id)).unwrap() > agent_after_mid);

    let prog_frames = p.streams.get(&Subject::program(prog_id)).unwrap();
    assert!(
        prog_frames.iter().any(|f| matches!(
            f,
            Frame::Item {
                item: Item::Call {
                    tool,
                    end: Some(attnx_telemetry::ToolCallEnd::Done),
                    ..
                },
                ..
            } if tool == "nap"
        )),
        "{prog_frames:?}"
    );
    assert!(matches!(
        prog_frames.last(),
        Some(Frame::Status { working: false, .. })
    ));
    assert!(*p.positions.get(&Subject::program(prog_id)).unwrap() > prog_after_mid);
}

#[test]
fn deferred_binding_actors_idempotency_conflict_and_refusal() {
    let model = RoutedModel::new([
        (
            "default",
            vec![
                turn_call("m0", "echo_actor", json!({"tag": "main"})),
                turn_call(
                    "m1",
                    "agent",
                    json!({"action": "spawn", "name": "helper", "task": "HELPER_RUN"}),
                ),
                turn_call(
                    "m2",
                    "agent",
                    json!({"action": "spawn", "name": "denied", "task": "DENIED_RUN", "once": true}),
                ),
                turn_text("All done."),
            ],
        ),
        (
            "HELPER_RUN",
            vec![
                turn_call("h1", "echo_actor", json!({"tag": "helper"})),
                turn_text("Helper finished."),
            ],
        ),
    ]);

    let rig = Rig::start(Machine::new(), model, AgentBinding::Deferred, None);
    let root = rig.open_root(
        setup_json(&["codemode", "nap", "echo_actor", "agent"], None),
        Some(json!({"session": "sess-main", "anchor": "term-main"})),
    );
    rig.work(
        Subject::conversation(root),
        "go",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );

    assert_eq!(
        rig.actors.borrow().as_slice(),
        &[(
            "main".to_owned(),
            Some(CallActor {
                root,
                conversation: root,
                session: "sess-main".into(),
                anchor: Some("term-main".into()),
            })
        )]
    );

    let helper_id = rig.client.borrow().spawned_agents(root)[0];
    let helper_work = rig
        .client
        .borrow()
        .work_of(Subject::conversation(helper_id))
        .unwrap()
        .clone();
    assert_eq!(helper_work.phase, WorkPhase::Binding);
    let bind_req = helper_work.bind_request.clone().unwrap();

    // Unbound agent rejects direct Work commands.
    rig.work(
        Subject::conversation(helper_id),
        "early-msg",
        json!({"op": "submit", "content": [{"type": "text", "text": "too early"}]}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("early-msg"),
        Some(Message::Receipt {
            accepted: false,
            ..
        })
    ));

    // Bind `helper` with session + anchor.
    rig.send(json!({
        "type": "bind",
        "conversation": helper_id,
        "request": bind_req,
        "session": "sess-helper",
        "anchor": "term-helper",
    }));
    assert!(matches!(
        rig.client.borrow().bound(&bind_req),
        Some(Message::Bound { session: Some(s), refusal: None, .. }) if s == "sess-helper"
    ));

    // Idempotent replay of exact same Bind.
    rig.send(json!({
        "type": "bind",
        "conversation": helper_id,
        "request": bind_req,
        "session": "sess-helper",
        "anchor": "term-helper",
    }));
    assert_eq!(
        rig.client
            .borrow()
            .bounds
            .iter()
            .filter(|m| matches!(m, Message::Bound { request, .. } if request == &bind_req))
            .count(),
        2
    );

    // Conflicting Bind request is rejected.
    rig.send(json!({
        "type": "bind",
        "conversation": helper_id,
        "request": bind_req,
        "session": "sess-OTHER",
    }));
    assert!(matches!(
        rig.client.borrow().receipt(&bind_req),
        Some(Message::Receipt {
            accepted: false,
            ..
        })
    ));

    assert_eq!(
        rig.actors.borrow().get(1),
        Some(&(
            "helper".to_owned(),
            Some(CallActor {
                root,
                conversation: helper_id,
                session: "sess-helper".into(),
                anchor: Some("term-helper".into()),
            })
        ))
    );

    let denied_id = rig
        .client
        .borrow()
        .spawned_agents(root)
        .into_iter()
        .find(|&id| id != helper_id)
        .unwrap();
    let deny_req = rig
        .client
        .borrow()
        .work_of(Subject::conversation(denied_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "conversation": denied_id,
        "request": deny_req,
        "refusal": "slot cap reached",
    }));
    assert!(matches!(
        rig.client.borrow().bound(&deny_req),
        Some(Message::Bound { session: None, refusal: Some(r), .. }) if r == "slot cap reached"
    ));

    let main_frames = rig
        .client
        .borrow()
        .streams
        .get(&Subject::conversation(root))
        .unwrap()
        .clone();
    assert!(
        main_frames.iter().any(
            |f| matches!(f, Frame::Item { item: Item::Text { text }, .. } if text == "All done.")
        ),
        "{main_frames:?}"
    );
}

#[test]
fn overlapping_call_ids_stale_competing_and_receipt_replay() {
    let model = RoutedModel::new([
        (
            "default",
            vec![
                turn_call(
                    "spawn-1",
                    "agent",
                    json!({"action": "spawn", "name": "sub", "task": "SUB_HOLD"}),
                ),
                turn_call(
                    "prog-1",
                    "codemode",
                    json!({
                        "code": "return await tools.nap({ms: 10, label: 'from-prog'});",
                        "background": true,
                        "description": "Gated program"
                    }),
                ),
                turn_call("same-id", "nap", json!({"ms": 10, "label": "from-main"})),
                turn_text("Main done."),
                turn_text("Main sub noted."),
                turn_text("Main bg noted."),
            ],
        ),
        (
            "SUB_HOLD",
            vec![
                turn_call("same-id", "nap", json!({"ms": 10, "label": "from-sub"})),
                turn_text("Sub done."),
            ],
        ),
    ]);

    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Deferred, None);
    let root = rig.open_root(setup_json(&["codemode", "agent"], None), None);
    rig.work(
        Subject::conversation(root),
        "r-start",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );

    let sub_id = rig.client.borrow().spawned_agents(root)[0];
    let bind_req = rig
        .client
        .borrow()
        .work_of(Subject::conversation(sub_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "conversation": sub_id,
        "request": bind_req,
        "session": "sess-sub",
    }));
    let prog_id = rig.client.borrow().programs()[0];

    let main_hold = rig
        .client
        .borrow()
        .work_of(Subject::conversation(root))
        .unwrap()
        .holds
        .first()
        .cloned()
        .expect("main hold");
    let sub_hold = rig
        .client
        .borrow()
        .work_of(Subject::conversation(sub_id))
        .unwrap()
        .holds
        .first()
        .cloned()
        .expect("sub hold");
    let prog_hold = rig
        .client
        .borrow()
        .work_of(Subject::program(prog_id))
        .unwrap()
        .holds
        .first()
        .cloned()
        .expect("prog hold");

    // 1. Unknown conversation returns rejected Receipt without closing connection.
    rig.work(
        Subject::conversation(ConversationId(999)),
        "wrong-conv",
        json!({"op": "decide", "call": main_hold.call, "task": main_hold.task, "decision": "allow"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("wrong-conv"),
        Some(Message::Receipt {
            accepted: false,
            ..
        })
    ));

    // 2. Stale `task` on agent returns rejected Receipt.
    rig.work(
        Subject::conversation(sub_id),
        "stale-task",
        json!({"op": "decide", "call": sub_hold.call, "task": TaskId(99999), "decision": "allow"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("stale-task"),
        Some(Message::Receipt {
            accepted: false,
            ..
        })
    ));

    // 3. Competing approvals: winner commits, second fails.
    rig.work(
        Subject::conversation(sub_id),
        "win-sub",
        json!({"op": "decide", "call": sub_hold.call, "task": sub_hold.task, "decision": "allow"}),
    );
    rig.work(
        Subject::conversation(sub_id),
        "lose-sub",
        json!({"op": "decide", "call": sub_hold.call, "task": sub_hold.task, "decision": "refuse", "words": "late"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("win-sub"),
        Some(Message::Receipt { accepted: true, .. })
    ));
    assert!(matches!(
        rig.client.borrow().receipt("lose-sub"),
        Some(Message::Receipt {
            accepted: false,
            ..
        })
    ));

    // 4. Decide program hold and root hold independently.
    rig.work(
        Subject::program(prog_id),
        "allow-prog",
        json!({"op": "decide", "call": prog_hold.call, "task": prog_hold.task, "decision": "allow"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("allow-prog"),
        Some(Message::Receipt { accepted: true, .. })
    ));
    rig.work(
        Subject::conversation(root),
        "allow-main",
        json!({"op": "decide", "call": main_hold.call, "task": main_hold.task, "decision": "allow"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("allow-main"),
        Some(Message::Receipt { accepted: true, .. })
    ));
    rig.pass(50);

    // 5. Crash & reconnect: replay returns cached receipt; conflict rejects.
    let (rig2, old_client) = rig.crash_and_reopen(model, AgentBinding::Deferred, None);
    let old_after = *old_client
        .borrow()
        .positions
        .get(&Subject::conversation(root))
        .unwrap();
    rig2.hello_and_subscribe();
    rig2.follow(root, Some(old_after), None, None);
    rig2.work(
        Subject::conversation(root),
        "allow-main",
        json!({"op": "decide", "call": main_hold.call, "task": main_hold.task, "decision": "allow"}),
    );
    assert!(matches!(
        rig2.client.borrow().receipt("allow-main"),
        Some(Message::Receipt { accepted: true, .. })
    ));
    rig2.work(
        Subject::conversation(root),
        "allow-main",
        json!({"op": "stop"}),
    );
    assert!(matches!(
        rig2.client.borrow().receipt("allow-main"),
        Some(Message::Receipt {
            accepted: false,
            ..
        })
    ));
}

#[test]
fn preview_stop_and_stop_group_restore_withdrawn_queued_messages() {
    let model = RoutedModel::new([
        (
            "default",
            vec![
                turn_call(
                    "s1",
                    "agent",
                    json!({"action": "spawn", "name": "sub", "task": "SUB_WORK"}),
                ),
                turn_call("m1", "nap", json!({"ms": 1000, "label": "main-long"})),
                turn_text("Should not finish."),
            ],
        ),
        (
            "SUB_WORK",
            vec![
                turn_call("c1", "nap", json!({"ms": 1000, "label": "sub-long"})),
                turn_text("Sub should not finish."),
            ],
        ),
    ]);

    let rig = Rig::start(Machine::new(), model, AgentBinding::Deferred, None);
    let root = rig.open_root(
        setup_json(&["codemode", "nap", "echo_actor", "agent"], None),
        None,
    );
    rig.work(
        Subject::conversation(root),
        "m-req-1",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );
    let sub_id = rig.client.borrow().spawned_agents(root)[0];
    let bind_req = rig
        .client
        .borrow()
        .work_of(Subject::conversation(sub_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "conversation": sub_id,
        "request": bind_req,
        "session": "sess-sub",
    }));
    rig.follow(sub_id, None, None, None);

    rig.work(
        Subject::conversation(root),
        "draft-main",
        json!({"op": "submit", "mode": "followUp", "content": [{"type": "text", "text": "main draft"}]}),
    );
    rig.work(
        Subject::conversation(sub_id),
        "draft-sub",
        json!({"op": "submit", "mode": "followUp", "content": [{"type": "text", "text": "sub draft"}]}),
    );

    rig.work(
        Subject::conversation(root),
        "prev-1",
        json!({"op": "previewStop", "scope": "family"}),
    );
    let preview_val = match rig.client.borrow().receipt("prev-1").unwrap() {
        Message::Receipt {
            accepted: true,
            value: Some(v),
            ..
        } => v.clone(),
        other => panic!("expected preview receipt, got {other:?}"),
    };
    let main_run = rig
        .client
        .borrow()
        .work_of(Subject::conversation(root))
        .unwrap()
        .run
        .unwrap();
    let sub_run = rig
        .client
        .borrow()
        .work_of(Subject::conversation(sub_id))
        .unwrap()
        .run
        .unwrap();
    assert_eq!(preview_val["agents"].as_array().unwrap().len(), 1);

    // Stale expected rejects without stopping.
    rig.work(
        Subject::conversation(root),
        "stop-stale",
        json!({
            "op": "stopGroup",
            "scope": "family",
            "expected": [{"subject": {"conversation": root}, "run": 99999}],
            "selected": [],
        }),
    );
    assert!(matches!(
        rig.client.borrow().receipt("stop-stale"),
        Some(Message::Receipt {
            accepted: false,
            ..
        })
    ));

    // Fresh StopGroup stops both and returns both withdrawn drafts.
    let sub_operation = preview_val["agents"][0]["operation"].clone();
    rig.work(
        Subject::conversation(root),
        "stop-ok",
        json!({
            "op": "stopGroup",
            "scope": "family",
            "expected": [
                {"subject": {"conversation": root}, "run": main_run},
                {"subject": {"conversation": sub_id}, "run": sub_run},
            ],
            "selected": [
                {"conversation": sub_id, "operation": sub_operation, "allowShared": true}
            ],
        }),
    );
    let stop_val = match rig.client.borrow().receipt("stop-ok").unwrap() {
        Message::Receipt {
            accepted: true,
            value: Some(v),
            ..
        } => v.clone(),
        other => panic!("expected stopGroup receipt, got {other:?}"),
    };
    let withdrawn = stop_val["withdrawn"].as_object().expect("withdrawn map");
    assert_eq!(withdrawn[&root.0.to_string()], json!(["draft-main"]));
    assert_eq!(withdrawn[&sub_id.0.to_string()], json!(["draft-sub"]));

    let c = rig.client.borrow();
    assert!(
        c.streams
            .get(&Subject::conversation(root))
            .unwrap()
            .iter()
            .any(|f| {
                matches!(
                    f,
                    Frame::Submission {
                        request,
                        progress: tireless::InputProgress::Unanswered { why, .. }
                    } if request == "draft-main" && why.reason == "aborted"
                )
            })
    );
    assert!(
        c.streams
            .get(&Subject::conversation(sub_id))
            .unwrap()
            .iter()
            .any(|f| {
                matches!(
                    f,
                    Frame::Submission {
                        request,
                        progress: tireless::InputProgress::Unanswered { why, .. }
                    } if request == "draft-sub" && why.reason == "aborted"
                )
            })
    );
}

#[test]
fn durable_usage_records_dedup_on_reconnect_beside_ephemeral_and_fork_totals() {
    let model = RoutedModel::new([(
        "default",
        vec![
            turn_fail(CallError::passing("brief blip")),
            turn_text(&"Answer one. ".repeat(10_000)),
            turn_text(&"Answer two. ".repeat(10_000)),
            turn_text("Compact summary."),
            turn_text("Side answer."),
        ],
    )]);

    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Deferred, None);
    let root = rig.open_root(
        setup_json(&["codemode", "nap", "echo_actor", "agent"], None),
        None,
    );

    rig.work(
        Subject::conversation(root),
        "q1",
        json!({"op": "submit", "content": [{"type": "text", "text": "hello"}]}),
    );
    rig.pass(60_000);
    rig.work(
        Subject::conversation(root),
        "q2",
        json!({"op": "submit", "content": [{"type": "text", "text": "more"}]}),
    );
    rig.work(
        Subject::conversation(root),
        "c1",
        json!({"op": "compact", "instructions": "keep key facts"}),
    );
    let after_compact = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::conversation(root))
        .unwrap();

    let usage_before_beside = rig
        .client
        .borrow()
        .usage_records
        .get(&Subject::conversation(root))
        .cloned()
        .unwrap_or_default();
    assert!(
        usage_before_beside
            .iter()
            .any(|(_, u)| u.kind == UsageKind::Generation)
    );
    assert!(
        usage_before_beside
            .iter()
            .any(|(_, u)| u.kind == UsageKind::Compaction)
    );

    rig.work(
        Subject::conversation(root),
        "b1",
        json!({"op": "askBeside", "question": "quick question"}),
    );
    assert_eq!(
        rig.client
            .borrow()
            .usage_records
            .get(&Subject::conversation(root))
            .cloned()
            .unwrap_or_default(),
        usage_before_beside
    );

    // Crash & replay from start -> identical EntryIds for dedup.
    let (rig2, _) = rig.crash_and_reopen(model.clone(), AgentBinding::Deferred, None);
    rig2.hello_and_subscribe();
    rig2.follow(root, None, None, None);
    assert_eq!(
        rig2.client
            .borrow()
            .usage_records
            .get(&Subject::conversation(root))
            .cloned()
            .unwrap_or_default(),
        usage_before_beside
    );

    // Fork via `Create { fork }` resets Totals.models.
    model.push("default", turn_text("After fork."));
    rig2.send(json!({
        "type": "create",
        "request": "fork-1",
        "setup": setup_json(&["*"], None),
        "fork": {"from": root, "after": after_compact},
    }));
    let forked_root = rig2.client.borrow().created["fork-1"];
    assert_ne!(forked_root, root);
    rig2.work(
        Subject::conversation(forked_root),
        "q-fork",
        json!({"op": "submit", "content": [{"type": "text", "text": "on fork"}]}),
    );
    let totals = rig2
        .machine
        .run(rig2.agent.conversation(forked_root).usage())
        .unwrap();
    let total_input: u64 = totals.models.values().map(|u| u.input).sum();
    assert_eq!(total_input, 10, "{totals:?}");
}

#[test]
fn scoped_skills_per_conversation_clear_isolation_and_no_program_skills() {
    let finder = || -> SkillFinder {
        Box::new(|settings: &Settings| {
            let list = match settings.cwd.as_deref() {
                Some("/repo-a") => vec![Skill {
                    name: "skill-a".into(),
                    description: "For repo A".into(),
                }],
                Some("/repo-b") => vec![Skill {
                    name: "skill-b".into(),
                    description: "For repo B".into(),
                }],
                _ => vec![],
            };
            futures::future::ready(list).boxed_local()
        })
    };

    let model = RoutedModel::new([
        (
            "default",
            vec![
                turn_call(
                    "s1",
                    "agent",
                    json!({"action": "spawn", "name": "sub", "task": "SUB_SKILLS"}),
                ),
                turn_call(
                    "p1",
                    "codemode",
                    json!({
                        "code": "return await tools.nap({ms: 50, label: 'prog'});",
                        "background": true,
                        "description": "Skill check prog"
                    }),
                ),
                turn_text("Done."),
                turn_text("Sub noted."),
                turn_text("Prog noted."),
            ],
        ),
        ("SUB_SKILLS", vec![turn_text("Sub ready.")]),
    ]);

    let rig = Rig::start(
        Machine::new(),
        model,
        AgentBinding::Deferred,
        Some(finder()),
    );
    let root = rig.open_root(setup_json(&["*"], Some("/repo-a")), None);

    assert_eq!(
        rig.client.borrow().skills[&Subject::conversation(root)]
            .last()
            .unwrap()
            .iter()
            .map(|s| s.name.as_str())
            .collect::<Vec<_>>(),
        vec!["skill-a"]
    );

    rig.work(
        Subject::conversation(root),
        "go",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );
    let sub_id = rig.client.borrow().spawned_agents(root)[0];
    let bind_req = rig
        .client
        .borrow()
        .work_of(Subject::conversation(sub_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "conversation": sub_id,
        "request": bind_req,
        "session": "sess-sub",
    }));
    let prog_id = rig.client.borrow().programs()[0];
    rig.follow(sub_id, None, None, None);
    rig.follow_program(prog_id, None);

    rig.work(
        Subject::conversation(sub_id),
        "cfg-b",
        json!({"op": "configure", "setup": setup_json(&["*"], Some("/repo-b"))}),
    );
    assert_eq!(
        rig.client.borrow().skills[&Subject::conversation(sub_id)]
            .last()
            .unwrap()
            .iter()
            .map(|s| s.name.as_str())
            .collect::<Vec<_>>(),
        vec!["skill-b"]
    );

    let main_emissions_before = rig.client.borrow().skills[&Subject::conversation(root)].len();
    rig.work(
        Subject::conversation(sub_id),
        "cfg-empty",
        json!({"op": "configure", "setup": setup_json(&["*"], Some("/empty"))}),
    );
    assert!(
        rig.client.borrow().skills[&Subject::conversation(sub_id)]
            .last()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        rig.client.borrow().skills[&Subject::conversation(root)].len(),
        main_emissions_before
    );

    rig.pass(100);
    assert!(
        !rig.client
            .borrow()
            .skills
            .contains_key(&Subject::program(prog_id))
    );
}

#[test]
fn streaming_text_deltas_with_many_agents_skip_registry_rebuilds() {
    let mut default_turns = Vec::new();
    let mut routes: Vec<(&'static str, Vec<Turn>)> = Vec::new();
    let names = [
        ("w1", "W1_INIT"),
        ("w2", "W2_INIT"),
        ("w3", "W3_INIT"),
        ("w4", "W4_INIT"),
        ("w5", "W5_INIT"),
        ("w6", "W6_INIT"),
        ("w7", "W7_INIT"),
        ("w8", "W8_INIT"),
    ];
    for (i, (name, marker)) in names.iter().enumerate() {
        default_turns.push(turn_call(
            &format!("sp-{i}"),
            "agent",
            json!({"action": "spawn", "name": name, "task": marker}),
        ));
        routes.push((marker, vec![turn_text("ready")]));
    }
    default_turns.push(turn_text("All 8 spawned."));
    for _ in 0..8 {
        default_turns.push(turn_text("Noted."));
    }
    let mut streamed = Turn::default();
    for i in 0..100 {
        streamed = streamed.and_say(&format!("chunk-{i} "));
    }
    default_turns.push(streamed);
    routes.push(("default", default_turns));

    let model = RoutedModel::new(routes);
    let rig = Rig::start(Machine::new(), model, AgentBinding::Immediate, None);
    let root = rig.open_root(setup_json(&["*"], None), None);
    rig.work(
        Subject::conversation(root),
        "spawn-all",
        json!({"op": "submit", "content": [{"type": "text", "text": "spawn 8"}]}),
    );
    assert_eq!(rig.client.borrow().spawned_agents(root).len(), 8);

    let reg_before = rig
        .client
        .borrow()
        .messages
        .iter()
        .filter(|m| matches!(m, Message::Registry { .. }))
        .count();
    rig.work(
        Subject::conversation(root),
        "stream-100",
        json!({"op": "submit", "content": [{"type": "text", "text": "stream 100 chunks"}]}),
    );
    let reg_after = rig
        .client
        .borrow()
        .messages
        .iter()
        .filter(|m| matches!(m, Message::Registry { .. }))
        .count();
    // Only durable commit transitions (working/idle/lastEntry), NOT 100 per-chunk rebuilds.
    assert!(
        reg_after - reg_before <= 6,
        "expected <= 6 Registry updates for 100-chunk stream, got {}",
        reg_after - reg_before
    );
}

#[test]
fn symmetric_root_and_agent_archive_restore_and_durable_actor_preserve() {
    let model = RoutedModel::new([
        (
            "default",
            vec![
                turn_call("e1", "echo_actor", json!({"tag": "before-reconnect"})),
                turn_call(
                    "s1",
                    "agent",
                    json!({"action": "spawn", "name": "helper", "task": "HELP_BG"}),
                ),
                turn_text("Spawned helper."),
                turn_call("e2", "echo_actor", json!({"tag": "after-reconnect"})),
                turn_text("After reconnect done."),
            ],
        ),
        (
            "HELP_BG",
            vec![
                turn_call("hn", "nap", json!({"ms": 300, "label": "help-nap"})),
                turn_text("Helper completed while root archived."),
            ],
        ),
    ]);

    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Immediate, None);
    rig.hello_and_subscribe();

    // Create a new independent root with durable actor.
    rig.send(json!({
        "type": "create",
        "request": "create-root-a",
        "setup": setup_json(&["*"], None),
        "actor": {"session": "sess-root-a", "anchor": "term-root-a"},
    }));
    let root_a = rig.client.borrow().created["create-root-a"];

    // Idempotent Create replay returns the exact same conversation ID.
    rig.send(json!({
        "type": "create",
        "request": "create-root-a",
        "setup": setup_json(&["*"], None),
        "actor": {"session": "sess-root-a", "anchor": "term-root-a"},
    }));
    assert_eq!(rig.client.borrow().created["create-root-a"], root_a);

    // Conflicting Create request ID is refused without creating a conversation.
    rig.send(json!({
        "type": "create",
        "request": "create-root-a",
        "setup": setup_json(&["read"], None),
    }));
    assert!(!rig.client.borrow().refused.is_empty());

    rig.follow(root_a, None, None, None);
    rig.work(
        Subject::conversation(root_a),
        "turn-1",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );
    let helper_id = rig.client.borrow().spawned_agents(root_a)[0];
    let root_after_turn1 = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::conversation(root_a))
        .unwrap();

    // Detach (`Leave`) and archive the ROOT while its helper is still sleeping.
    rig.send(json!({"type": "leave", "subject": {"conversation": root_a}}));
    rig.work(
        Subject::conversation(root_a),
        "arch-root",
        json!({"op": "archive"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("arch-root"),
        Some(Message::Receipt { accepted: true, .. })
    ));
    assert_eq!(
        rig.client
            .borrow()
            .work_of(Subject::conversation(root_a))
            .unwrap()
            .phase,
        WorkPhase::Archived
    );

    // Helper finishes while root is archived and detached -> passively appends entry to root,
    // advancing `Work.last_entry` in `Message::Registry` past `root_after_turn1`.
    rig.pass(400);
    let root_work = rig
        .client
        .borrow()
        .work_of(Subject::conversation(root_a))
        .unwrap()
        .clone();
    assert_eq!(root_work.phase, WorkPhase::Archived);
    assert!(
        root_work.last_entry.is_some_and(|e| e > root_after_turn1),
        "passive report on archived root must advance Registry.lastEntry: {root_work:?} vs {root_after_turn1}"
    );
    // Helper is still live (not archived), and we can archive & restore it symmetrically too.
    assert!(
        !rig.client
            .borrow()
            .work_of(Subject::conversation(helper_id))
            .unwrap()
            .archived
    );
    rig.work(
        Subject::conversation(helper_id),
        "arch-helper",
        json!({"op": "archive"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("arch-helper"),
        Some(Message::Receipt { accepted: true, .. })
    ));
    rig.work(
        Subject::conversation(helper_id),
        "rest-helper",
        json!({"op": "restore", "name": "helper-v2"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("rest-helper"),
        Some(Message::Receipt { accepted: true, .. })
    ));
    assert_eq!(
        rig.client
            .borrow()
            .work_of(Subject::conversation(helper_id))
            .unwrap()
            .title,
        "helper-v2"
    );

    // Renaming root on Restore is rejected.
    rig.work(
        Subject::conversation(root_a),
        "rest-root-rename",
        json!({"op": "restore", "name": "renamed"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("rest-root-rename"),
        Some(Message::Receipt {
            accepted: false,
            ..
        })
    ));

    // Restoring root without a name succeeds.
    rig.work(
        Subject::conversation(root_a),
        "rest-root",
        json!({"op": "restore"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("rest-root"),
        Some(Message::Receipt { accepted: true, .. })
    ));

    // Close and reopen WITHOUT passing `actor` on Follow -> persisted durable MainActor MUST NOT
    // be cleared.
    let (rig2, _) = rig.close_and_reopen(model.clone(), AgentBinding::Immediate, None);
    rig2.hello_and_subscribe();
    rig2.follow(root_a, Some(root_after_turn1), None, None);
    rig2.work(
        Subject::conversation(root_a),
        "turn-2",
        json!({"op": "submit", "content": [{"type": "text", "text": "check actor"}]}),
    );
    assert!(
        matches!(
            rig2.client.borrow().receipt("turn-2"),
            Some(Message::Receipt { accepted: true, .. })
        ),
        "turn-2 receipt: {:?}, refused: {:?}",
        rig2.client.borrow().receipt("turn-2"),
        rig2.client.borrow().refused
    );
    assert_eq!(
        rig2.actors.borrow().as_slice(),
        &[(
            "after-reconnect".to_owned(),
            Some(CallActor {
                root: root_a,
                conversation: root_a,
                session: "sess-root-a".into(),
                anchor: Some("term-root-a".into()),
            })
        )],
        "turn-2 messages: {:?}, requests: {:?}",
        rig2.client.borrow().messages,
        model.requests.borrow().len()
    );
}

#[test]
fn profile_prune_ping_and_update_config_over_protocol2() {
    type ConfigCall = (Option<AuthConfig>, Option<Value>, Option<McpConfig>);
    struct TestConfig {
        calls: RefCell<Vec<ConfigCall>>,
    }
    impl ConfigHandler for TestConfig {
        fn apply(
            &self,
            auth: Option<AuthConfig>,
            catalog: Option<Value>,
            mcp: Option<McpConfig>,
        ) -> Result<(), String> {
            if catalog == Some(json!("bad")) {
                return Err("Invalid catalog".into());
            }
            self.calls.borrow_mut().push((auth, catalog, mcp));
            Ok(())
        }
    }

    let machine = Machine::new();
    let model = RoutedModel::new([("default", vec![turn_text("One."), turn_text("Two.")])]);
    let host = Host::default().provider(model);
    let agent = machine
        .run(Agent::open(machine.storage(), machine.clock(), host))
        .unwrap();
    let config = Rc::new(TestConfig {
        calls: RefCell::default(),
    });
    let client: Rc<RefCell<ProtoClient>> = Rc::default();
    let (tx, rx) = unbounded::<String>();
    let conn = ClientConnection {
        lines: rx.boxed_local(),
        send: Rc::new({
            let client = client.clone();
            move |msg: Message| client.borrow_mut().take(msg)
        }),
    };
    let serve_agent = agent.clone();
    let serve_cfg = config.clone();
    machine.spawn(async move {
        let _ = serve_profile(
            &serve_agent,
            &*serve_cfg,
            futures::stream::once(futures::future::ready(conn)),
            futures::stream::pending(),
        )
        .await;
    });

    let send = |v: Value| {
        tx.unbounded_send(v.to_string()).unwrap();
        machine.work();
    };

    send(json!({"type": "hello", "protocol": VERSION}));
    send(json!({"type": "subscribeProfile"}));

    // Ping answered on the Session loop.
    send(json!({"type": "ping", "id": "p-1"}));
    assert_eq!(client.borrow().pongs, vec!["p-1"]);

    // UpdateConfig accepted and invalid catalog refused.
    send(json!({
        "type": "updateConfig",
        "auth": {"openaiApiKey": "sk-test", "reloadChatgpt": true},
        "catalog": "reload",
        "mcp": {"servers": {"notes": {"url": "http://127.0.0.1:9999/mcp"}}},
    }));
    assert_eq!(client.borrow().config_updated, 1);
    assert_eq!(config.calls.borrow().len(), 1);
    send(json!({"type": "updateConfig", "catalog": "bad"}));
    assert_eq!(client.borrow().refused.len(), 1);

    // Create parent root, give it an entry, fork child root from it, then prune parent (deferred)
    // then prune child + retry empty list (parent cascades).
    send(json!({"type": "create", "request": "c-parent", "setup": setup_json(&["*"], None)}));
    let parent = client.borrow().created["c-parent"];
    send(json!({
        "type": "work",
        "subject": {"conversation": parent},
        "request": "m1",
        "op": "submit",
        "content": [{"type": "text", "text": "hello"}],
    }));
    let parent_entry = client
        .borrow()
        .work_of(Subject::conversation(parent))
        .unwrap()
        .last_entry
        .unwrap();
    send(json!({
        "type": "create",
        "request": "c-fork",
        "setup": setup_json(&["*"], None),
        "fork": {"from": parent, "after": parent_entry},
    }));
    let fork = client.borrow().created["c-fork"];

    // Prune parent while fork lives -> deferred.
    send(json!({"type": "prune", "conversations": [parent]}));
    assert!(matches!(
        client.borrow().pruned.last(),
        Some(Message::Pruned { deleted, deferred, .. }) if deleted.is_empty() && deferred == &vec![parent]
    ));

    // Prune fork -> deletes BOTH fork and previously-deferred parent.
    send(json!({"type": "prune", "conversations": [fork]}));
    match client.borrow().pruned.last().unwrap() {
        Message::Pruned {
            deleted, deferred, ..
        } => {
            assert!(
                deleted.contains(&fork) && deleted.contains(&parent),
                "{deleted:?}"
            );
            assert!(deferred.is_empty(), "{deferred:?}");
        }
        other => panic!("expected Pruned, got {other:?}"),
    }
    assert!(
        client
            .borrow()
            .work_of(Subject::conversation(parent))
            .is_none()
    );
    assert!(
        client
            .borrow()
            .work_of(Subject::conversation(fork))
            .is_none()
    );
}

/// F10: If a server crashes mid-text and the resumed generation fails without committing a
/// `Note::Answer` before reconnect (`live.run == None`), reconnecting emits
/// `Frame::Answer { answer: generation, texts: 0 }` before `Item::End`, so clients clear any
/// uncommitted orphan half-text.
#[test]
fn mid_text_crash_to_fail_emits_answer_zero_guard() {
    let model1 = RoutedModel::new([("default", vec![Turn::say("Half-written").and_hang()])]);
    let rig = Rig::start(Machine::new(), model1, AgentBinding::Immediate, None);
    let root = rig.open_root(setup_json(&["*"], None), None);

    rig.work(
        Subject::conversation(root),
        "r1",
        json!({"op": "submit", "content": [{"type": "text", "text": "write"}]}),
    );
    // Client saw uncommitted partial text `"Half-written"` with item ID `{gen}.0`.
    let partial_gen: TaskId = {
        let c = rig.client.borrow();
        let id = c.streams[&Subject::conversation(root)]
            .iter()
            .find_map(|f| match f {
                Frame::Item {
                    id,
                    item: Item::Text { text },
                } if text == "Half-written" => Some(id.clone()),
                _ => None,
            })
            .expect("client received partial text");
        TaskId(id.split('.').next().unwrap().parse().unwrap())
    };
    let saved_after = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::conversation(root))
        .unwrap();

    // Crash mid-text. On restart, the retried generation fails with a lasting error and NO text
    // (committing Note::RunEnd without Note::Answer) BEFORE the client follows.
    let model2 = RoutedModel::new([(
        "default",
        vec![turn_fail(CallError::new(
            "key rejected",
            Remedy::KeyRefused,
        ))],
    )]);
    let (rig2, _) = rig.crash_and_reopen(model2, AgentBinding::Immediate, None);
    // Drive the retry backoff to completion while client is NOT following yet.
    rig2.hello_and_subscribe();
    rig2.pass(60_000);

    // Now client follows from `saved_after` (with `live.run == None`).
    rig2.follow(root, Some(saved_after), None, None);

    let frames = rig2
        .client
        .borrow()
        .streams
        .get(&Subject::conversation(root))
        .unwrap()
        .clone();
    let answer_zero_pos = frames
        .iter()
        .position(|f| matches!(f, Frame::Answer { answer, texts: 0 } if *answer == partial_gen))
        .unwrap_or_else(|| panic!("missing Frame::Answer({partial_gen}, 0) guard in {frames:?}"));
    let end_pos = frames
        .iter()
        .position(|f| {
            matches!(
                f,
                Frame::Item {
                    item: Item::End(_),
                    ..
                }
            )
        })
        .expect("missing Item::End");
    assert!(
        answer_zero_pos < end_pos,
        "Answer(texts: 0) must precede Item::End: {frames:?}"
    );
}

/// A clock that holds back work which lets others go first, until the test lets it go on.
#[derive(Clone)]
struct Gate {
    clock: Rc<dyn Clock>,
    /// Those who wait, while the gate is closed.
    waiting: Rc<RefCell<Option<Vec<Waker>>>>,
}

impl Gate {
    fn open(&self) {
        let waiting = self.waiting.take();
        waiting.into_iter().flatten().for_each(Waker::wake);
    }
}

impl Clock for Gate {
    fn now(&self) -> u64 {
        self.clock.now()
    }

    fn sleep_until(&self, time: u64) -> LocalBoxFuture<'static, ()> {
        if time > 0 {
            return self.clock.sleep_until(time);
        }
        let waiting = self.waiting.clone();
        poll_fn(move |context| match &mut *waiting.borrow_mut() {
            Some(waiting) => {
                waiting.push(context.waker().clone());
                Poll::Pending
            }
            None => Poll::Ready(()),
        })
        .boxed_local()
    }
}

/// A server with a connection for each client, and a disk that can wait.
struct Clients {
    machine: Machine,
    agent: Agent,
    connections: UnboundedSender<ClientConnection>,
}

impl Clients {
    fn start(model: Rc<RoutedModel>) -> Self {
        let machine = Machine::new();
        let clock = machine.clock();
        Self::start_on(machine, clock, model)
    }

    fn start_on(machine: Machine, clock: impl Clock + 'static, model: Rc<RoutedModel>) -> Self {
        set_work_drain(attnx_codemode::wait_for_stretches);
        let host = Host::default()
            .provider(model)
            .tool(Nap(Rc::new(machine.clock())))
            .tool(CodeMode)
            .with_movable_programs();
        let agent = machine
            .run(Agent::open(machine.storage(), clock, host))
            .unwrap();
        let (connections, coming) = unbounded();
        let served = agent.clone();
        machine.spawn(async move {
            let _ = serve_profile(&served, &NoConfig, coming, futures::stream::pending()).await;
        });
        Self {
            machine,
            agent,
            connections,
        }
    }

    fn connect(&self) -> (UnboundedSender<String>, Rc<RefCell<ProtoClient>>) {
        let client: Rc<RefCell<ProtoClient>> = Rc::default();
        let (commands, lines) = unbounded::<String>();
        let heard = client.clone();
        let connection = ClientConnection {
            lines: lines.boxed_local(),
            send: Rc::new(move |msg| heard.borrow_mut().take(msg)),
        };
        self.connections.unbounded_send(connection).unwrap();
        for command in [
            json!({"type": "hello", "protocol": VERSION}),
            json!({"type": "subscribeProfile"}),
        ] {
            commands.unbounded_send(command.to_string()).unwrap();
        }
        self.machine.work();
        (commands, client)
    }

    /// Adds an entry to a chat as its own work would, and does not wait for the disk.
    fn add_entry(&self, chat: ConversationId) {
        let session = self.agent.session().clone();
        let added = self.machine.start(async move {
            session
                .commit(async |tx| tx.append_entry(chat, tireless::NewEntry::default()).await)
                .await
                .unwrap();
        });
        // It goes on without anybody who asks for its answer.
        std::mem::forget(added);
    }

    /// The disk finishes one write after the other, and each time `chat` already has the next one.
    fn busy_disk(&self, chat: ConversationId, writes: usize) {
        for _ in 0..writes {
            self.add_entry(chat);
            self.machine.finish_one_sync();
        }
    }

    fn create_root(&self) -> ConversationId {
        self.machine.run(self.agent.create_root()).unwrap().id()
    }

    fn last_entry(&self, chat: ConversationId) -> Option<EntryId> {
        let entries = self
            .machine
            .run(self.agent.conversation(chat).entries(None));
        entries.unwrap().last().map(|entry| entry.id)
    }
}

/// A view that has something new when its client follows again from an earlier position must not take
/// the place of the new view: the client would miss what lies between the two. When that happens
/// depends on what the disk has finished, so the client follows again at each moment of a write.
#[test]
fn a_second_follow_loses_nothing_that_the_first_view_had_shown() {
    let model = RoutedModel::new([(
        "default",
        vec![turn_text("First answer."), turn_text("Second answer.")],
    )]);
    let clients = Clients::start(model);
    let other = clients.create_root();
    let root = ConversationId(1);
    let chat = Subject::conversation(root);
    let (commands, client) = clients.connect();
    let send = |command: Value| commands.unbounded_send(command.to_string()).unwrap();
    send(json!({"type": "follow", "conversation": root, "setup": setup_json(&["*"], None)}));
    let mut after_first = None;
    for request in ["t1", "t2"] {
        let content = json!([{"type": "text", "text": request}]);
        send(json!({
            "type": "work", "subject": chat, "request": request, "op": "submit", "content": content,
        }));
        clients.machine.work();
        after_first = after_first.or(client.borrow().positions.get(&chat).copied());
    }

    for leaves in [true, false] {
        for moment in 0..8 {
            client.borrow_mut().streams.clear();
            clients.machine.hold_disk();
            clients.add_entry(root);
            clients.busy_disk(other, moment);
            if leaves {
                send(json!({"type": "leave", "subject": chat}));
            }
            send(json!({"type": "follow", "conversation": root, "after": after_first}));
            clients.machine.work();
            clients.busy_disk(other, 12);
            clients.machine.release_disk();
            let texts: Vec<String> = client.borrow().streams[&chat]
                .iter()
                .filter_map(|frame| match frame {
                    Frame::Item {
                        item: Item::Text { text },
                        ..
                    } => Some(text.clone()),
                    _ => None,
                })
                .collect();
            assert_eq!(
                texts,
                ["Second answer."],
                "leaves: {leaves}, moment {moment}"
            );
        }
    }
}

/// The same for the stream of a program.
#[test]
fn a_second_follow_of_a_program_loses_nothing_that_the_first_view_had_shown() {
    for moment in 0..8 {
        let program = json!({
            "code": "await tools.nap({ms: 50, label: 'p1'}); await tools.nap({ms: 500, label: 'p2'});"
        });
        let model = RoutedModel::new([(
            "default",
            vec![turn_call("cm1", "codemode", program), turn_text("Done.")],
        )]);
        let clients = Clients::start(model);
        let other = clients.create_root();
        let (commands, client) = clients.connect();
        let send = |command: Value| commands.unbounded_send(command.to_string()).unwrap();
        let chat = Subject::conversation(ConversationId(1));
        send(json!({"type": "follow", "conversation": 1, "setup": setup_json(&["*"], None)}));
        let content = json!([{"type": "text", "text": "go"}]);
        send(json!({
            "type": "work", "subject": chat, "request": "t1", "op": "submit", "content": content,
        }));
        clients.machine.work();
        let pid = client.borrow().programs()[0];
        let subject = Subject::program(pid);
        let follow = json!({"type": "followProgram", "program": pid});
        send(follow.clone());
        clients.machine.pass(60);

        client.borrow_mut().streams.clear();
        clients.machine.hold_disk();
        // The move adds an entry to the program.
        send(
            json!({"type": "work", "subject": chat, "request": "c", "op": "configure",
            "setup": setup_json(&["*"], None)}),
        );
        send(json!({"type": "work", "subject": subject, "request": "mv", "op": "move"}));
        clients.machine.work();
        clients.busy_disk(other, moment);
        send(follow);
        clients.machine.work();
        clients.busy_disk(other, 16);
        clients.machine.release_disk();
        let first_nap_is_shown = client.borrow().streams[&subject].iter().any(|frame| {
            matches!(
                frame,
                Frame::Item {
                    item: Item::Call { tool, status: SlotStatus::Done, .. },
                    ..
                } if tool == "nap"
            )
        });
        assert!(first_nap_is_shown, "moment {moment}");
    }
}

/// The first subscriber leaves while the registry loads, and a chat changes that the load has read.
#[test]
fn a_change_during_a_load_that_nobody_waits_for_reaches_the_next_subscriber() {
    let machine = Machine::new();
    let gate = Gate {
        clock: Rc::new(machine.clock()),
        waiting: Rc::new(RefCell::new(Some(Vec::new()))),
    };
    let clients = Clients::start_on(machine, gate.clone(), RoutedModel::new([]));
    // Enough chats that the load stops on its way to let others go first.
    for _ in 0..40 {
        clients.create_root();
    }
    let first = ConversationId(1);
    let (commands, leaves) = clients.connect();
    assert!(leaves.borrow().registry.is_empty(), "the load is over");
    drop(commands);
    clients.machine.work();
    clients.add_entry(first);
    gate.open();
    clients.machine.work();

    let (_commands, client) = clients.connect();
    let known = client.borrow().registry[&Subject::conversation(first)].last_entry;
    assert_eq!(known, clients.last_entry(first));
    assert!(known.is_some());
}

/// Other chats commit all the time, and events of clients come in between.
#[test]
fn registry_updates_arrive_while_other_chats_are_busy() {
    let clients = Clients::start(RoutedModel::new([]));
    let quiet = ConversationId(1);
    let busy = clients.create_root();
    let (commands, client) = clients.connect();
    clients.machine.hold_disk();
    clients.add_entry(quiet);
    for _ in 0..10 {
        clients.add_entry(busy);
        let ping = json!({"type": "ping", "id": "p"});
        commands.unbounded_send(ping.to_string()).unwrap();
        clients.machine.work();
        clients.machine.finish_one_sync();
    }
    let known = client.borrow().registry[&Subject::conversation(quiet)].last_entry;
    assert!(known.is_some());
}

/// As a pipe does that writes its commands and closes.
#[test]
fn commands_read_before_the_end_of_a_connection_are_carried_out() {
    let machine = Machine::new();
    let model = RoutedModel::new([("default", vec![turn_text("Hello.")])]);
    let agent = machine
        .run(Agent::open(
            machine.storage(),
            machine.clock(),
            Host::default().provider(model),
        ))
        .unwrap();
    let chat = agent.conversation(ConversationId(1));
    let mut lines = vec![json!({"type": "hello", "protocol": VERSION}).to_string()];
    let requests = ["m1", "m2", "m3"];
    for request in requests {
        let line = json!({
            "type": "work",
            "subject": {"conversation": 1},
            "request": request,
            "op": "submit",
            "content": [{"type": "text", "text": request}],
        });
        lines.push(line.to_string());
    }
    machine
        .run(serve(&agent, futures::stream::iter(lines), |_| {}))
        .unwrap();
    for request in requests {
        let submission = machine.run(chat.submission(request)).unwrap();
        assert!(submission.is_some(), "{request} was lost");
    }
}

#[test]
fn a_follow_that_fails_or_cannot_go_on_names_its_subject() {
    let model = RoutedModel::new([("default", vec![turn_text("Hello.")])]);
    let rig = Rig::start(Machine::new(), model, AgentBinding::Immediate, None);
    let root = rig.open_root(setup_json(&["*"], None), None);
    let chat = Subject::conversation(root);
    let hello = json!({"op": "submit", "content": [{"type": "text", "text": "hi"}]});
    rig.work(chat, "t1", hello);
    let ended = || {
        let ended = std::mem::take(&mut rig.client.borrow_mut().follows_ended);
        let subjects = ended.into_iter().map(|(subject, _)| subject);
        subjects.collect::<Vec<_>>()
    };
    assert_eq!(ended(), []);

    let unreadable = tireless::NewEntry {
        model: Some(vec![json!({"role": "nobody"})]),
        ..Default::default()
    };
    let entry = rig
        .machine
        .run(
            rig.agent
                .session()
                .commit(async |tx| tx.append_entry(root, unreadable.clone()).await),
        )
        .unwrap();
    rig.machine.work();
    assert_eq!(ended(), [chat], "the view was running");
    rig.follow(root, Some(entry), None, None);
    assert_eq!(ended(), [chat], "the follow never began");
    assert!(rig.client.borrow().refused.is_empty());
}

/// `SessionError::Rejected` (e.g., an unreadable future-version document on one
/// conversation) must NEVER end the server for sibling chats; the registry skips and reports it,
/// and `askBeside` emits `Frame::Beside { end: Failed }` instead of hanging after its accepted
/// receipt.
#[test]
fn rejected_errors_never_kill_server_and_ask_beside_reports_failed() {
    use serde::{Deserialize, Serialize};
    use tireless::{Document, History, Place, RewindableFork};

    #[derive(Clone, Debug, Default, Serialize, Deserialize)]
    struct FutureSettings {
        future_field: String,
    }
    impl Document for FutureSettings {
        const KIND: &'static str = "agent";
        const VERSION: u32 = 999;
        type Of = ConversationId;
        fn place(of: ConversationId) -> Place {
            Place::conversation(of, History::Rewindable(RewindableFork::AsOf))
        }
        fn checkpoint(&self, _: &[tireless::delta::Op], _: usize) -> bool {
            true
        }
    }

    let model = RoutedModel::new([("default", vec![turn_text("Healthy chat works.")])]);
    let rig = Rig::start(Machine::new(), model, AgentBinding::Immediate, None);

    // Create a broken root with a future-version `agent` (Settings) document, and a healthy root.
    let broken_conv = rig
        .machine
        .run(rig.agent.session().commit(async |tx| {
            let conv = tx.create_conversation(None).await?;
            tx.doc(conv, FutureSettings::default).await?.future_field = "v999".into();
            Ok::<_, tireless::SessionError>(conv)
        }))
        .unwrap();

    rig.hello_and_subscribe();

    // Each subscriber hears which chat the registry could not read, also a later one.
    for _ in 0..2 {
        let unreadable = std::mem::take(&mut rig.client.borrow_mut().unreadable);
        let subjects: Vec<Subject> = unreadable.into_keys().collect();
        assert_eq!(subjects, [Subject::conversation(broken_conv)]);
        rig.send(json!({"type": "subscribeProfile"}));
    }
    assert!(rig.client.borrow().refused.is_empty());
    assert!(
        rig.client
            .borrow()
            .work_of(Subject::conversation(ConversationId(1)))
            .is_some(),
        "healthy root 1 must still appear in Registry"
    );

    // `askBeside` on `broken_conv`: accepts receipt (Registry is valid), then hits
    // `SessionError::Rejected` reading FutureSettings -> MUST send `BesideEnd::Failed` instead of
    // silently dropping or crashing the server.
    rig.work(
        Subject::conversation(broken_conv),
        "beside-broken",
        json!({"op": "askBeside", "question": "status?"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("beside-broken"),
        Some(Message::Receipt { accepted: true, .. })
    ));
    let beside_frames = rig
        .client
        .borrow()
        .streams
        .get(&Subject::conversation(broken_conv))
        .cloned()
        .unwrap_or_default();
    assert!(
        beside_frames.iter().any(|f| matches!(
            f,
            Frame::Beside {
                request,
                end: attnx_protocol::BesideEnd::Failed { .. },
                ..
            } if request == "beside-broken"
        )),
        "askBeside hitting SessionError::Rejected must emit Frame::Beside Failed: {beside_frames:?}"
    );

    // Server is still alive: Ping succeeds and a healthy root completes a turn cleanly.
    rig.send(json!({"type": "ping", "id": "still-up"}));
    assert!(rig.client.borrow().pongs.contains(&"still-up".to_owned()));

    rig.follow(
        ConversationId(1),
        None,
        Some(setup_json(&["*"], None)),
        None,
    );
    rig.work(
        Subject::conversation(ConversationId(1)),
        "healthy-turn",
        json!({"op": "submit", "content": [{"type": "text", "text": "hello"}]}),
    );
    assert!(
        rig.client.borrow().streams[&Subject::conversation(ConversationId(1))]
            .iter()
            .any(|f| matches!(
                f,
                Frame::Item {
                    item: Item::Text { text },
                    ..
                } if text == "Healthy chat works."
            )),
        "healthy sibling chat must work unaffected"
    );
}

#[test]
fn a_run_of_the_last_process_waits_for_the_hello_that_brings_the_keys() {
    let model = RoutedModel::new([("default", vec![turn_call("m1", "nap", json!({"ms": 1000}))])]);
    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Immediate, None);
    let root = rig.open_root(setup_json(&["nap"], None), None);
    rig.work(
        Subject::conversation(root),
        "ask",
        json!({"op": "submit", "content": [{"type": "text", "text": "wait"}]}),
    );
    assert_eq!(model.requests.borrow().len(), 1);

    model.push("default", turn_text("Went on."));
    let (rig, _) = rig.crash_and_reopen(model.clone(), AgentBinding::Immediate, None);
    rig.pass(5000);
    assert_eq!(model.requests.borrow().len(), 1);

    rig.hello_and_subscribe();
    rig.pass(5000);
    assert_eq!(model.requests.borrow().len(), 2);
}
