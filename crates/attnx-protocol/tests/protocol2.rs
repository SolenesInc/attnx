//! Protocol 2 end-to-end tests on `attnx_protocol::serve`:
//! target addressing, family snapshots/deltas, deferred binding, independent conversation/program
//! streams and cursors (`views.txt`), atomic durable receipts, preview/group stops returning
//! withdrawn queued messages, durable usage records, scoped skills, and clean close/resume.

#[path = "../../attnx-sqlite/tests/host/mod.rs"]
mod machine;

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::rc::Rc;

use attnx_agent::*;
use attnx_codemode::CodeMode;
use attnx_kernel::{Clock, ConversationId, EntryId, TaskId};
use attnx_models::*;
use attnx_protocol::{Command, Frame, Item, Message, Subject, VERSION, Work, WorkPhase, serve};
use attnx_telemetry::Telemetry;
use futures::FutureExt;
use futures::channel::mpsc::{UnboundedSender, unbounded};
use futures::future::LocalBoxFuture;
use machine::Host as Machine;
use serde_json::{Value, json};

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

/// Client state tracking every protocol-2 message, per-subject streams, cursors, and family state.
#[derive(Default)]
struct ProtoClient {
    messages: Vec<Message>,
    root: Option<ConversationId>,
    family: BTreeMap<Subject, Work>,
    streams: BTreeMap<Subject, Vec<Frame>>,
    positions: BTreeMap<Subject, EntryId>,
    receipts: Vec<Message>,
    bounds: Vec<Message>,
    refused: Vec<String>,
    lost: Vec<Message>,
    skills: BTreeMap<Subject, Vec<Vec<Skill>>>,
    usage_records: BTreeMap<Subject, Vec<(EntryId, AttemptUsage)>>,
}

impl ProtoClient {
    fn take(&mut self, msg: Message) {
        self.messages.push(msg.clone());
        match msg {
            Message::Opened { conversation, .. } => {
                self.root = Some(conversation);
            }
            Message::Family {
                full,
                changed,
                removed,
                ..
            } => {
                if full {
                    self.family.clear();
                }
                for w in changed {
                    self.family.insert(w.subject, w);
                }
                for s in removed {
                    self.family.remove(&s);
                }
            }
            Message::Stream { subject, frame, .. } => {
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
            Message::Refused { why } => self.refused.push(why),
            Message::Lost { .. } => self.lost.push(msg),
            Message::Event { .. } | Message::Problem { .. } => {}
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
        self.family.get(&subject)
    }

    fn agents(&self) -> Vec<ConversationId> {
        self.family
            .keys()
            .filter_map(|s| match s {
                Subject::Agent { agent } => Some(*agent),
                _ => None,
            })
            .collect()
    }

    fn programs(&self) -> Vec<TaskId> {
        self.family
            .keys()
            .filter_map(|s| match s {
                Subject::Program { program } => Some(*program),
                _ => None,
            })
            .collect()
    }

    fn resume_work_cursors(&self) -> Vec<Value> {
        self.positions
            .iter()
            .filter(|(s, _)| !matches!(s, Subject::Main))
            .map(|(s, after)| json!({"subject": s, "after": after}))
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
        machine::set_work_drain(attnx_codemode::wait_for_stretches);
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

    fn open(&self, extra: Value) {
        let mut open = json!({
            "type": "open",
            "protocol": VERSION,
            "setup": {
                "model": {"provider": "scripted", "model": "one"},
                "freeTools": ["codemode", "nap", "echo_actor", "agent"],
            }
        });
        if let Some(map) = extra.as_object() {
            open.as_object_mut().unwrap().extend(map.clone());
        }
        self.send(open);
    }

    fn work(&self, root: ConversationId, subject: Subject, request: &str, op: Value) {
        let mut cmd = json!({
            "type": "work",
            "root": root,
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

    // Subject strict parsing: rejects main:false, mixed keys, empty object.
    assert_eq!(
        serde_json::from_value::<Subject>(json!({"main": true})).unwrap(),
        Subject::Main
    );
    assert!(serde_json::from_value::<Subject>(json!({"main": false})).is_err());
    assert!(serde_json::from_value::<Subject>(json!({"main": true, "agent": 2})).is_err());
    assert!(serde_json::from_value::<Subject>(json!({"agent": 2, "program": 3})).is_err());
    assert!(serde_json::from_value::<Subject>(json!({})).is_err());
    assert!(serde_json::from_value::<Subject>(json!({"main": true, "extra": 1})).is_err());

    // Legacy v1 top-level command fails deserialization.
    assert!(
        serde_json::from_value::<Command>(json!({
            "type": "submit",
            "request": "r1",
            "content": [{"type": "text", "text": "hi"}]
        }))
        .is_err()
    );

    // Protocol 1 open is refused.
    let model = RoutedModel::new([]);
    let rig = Rig::start(Machine::new(), model, AgentBinding::Deferred, None);
    rig.send(json!({
        "type": "open",
        "protocol": 1,
        "setup": setup_json(&["*"], None),
    }));
    let c = rig.client.borrow();
    assert_eq!(c.refused.len(), 1);
    assert!(c.refused[0].contains("protocol 2"), "{:?}", c.refused);
    assert!(c.root.is_none());
}

#[test]
fn open_preflight_rejects_invalid_root_and_cursors_without_mutating() {
    // 1. Spawn a bound subagent and a running background program under root 1.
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
    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Deferred, None);
    rig.open(json!({}));
    let root = rig.client.borrow().root.unwrap();
    rig.work(
        root,
        Subject::Main,
        "start",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );
    let agent_id = rig.client.borrow().agents()[0];
    let bind_req = rig
        .client
        .borrow()
        .work_of(Subject::agent(agent_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "root": root,
        "agent": agent_id,
        "request": bind_req,
        "session": "sess-worker",
    }));
    let prog_id = rig.client.borrow().programs()[0];
    let main_pos = *rig.client.borrow().positions.get(&Subject::Main).unwrap();
    let _agent_pos = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::agent(agent_id))
        .unwrap();

    // Helper: open a second concurrent server on the SAME live machine/agent with invalid Open,
    // verifying `Refused` + `Lost` and verifying the existing root & running background program
    // were NOT stopped or mutated!
    let check_preflight_refusal = |open_cmd: Value, expect_lost: bool| {
        let probe: Rc<RefCell<ProtoClient>> = Rc::default();
        let send = {
            let probe = probe.clone();
            move |msg: Message| probe.borrow_mut().take(msg)
        };
        let (tx, rx) = unbounded();
        let serve_agent = rig.agent.clone();
        rig.machine.spawn(async move {
            let _ = serve(&serve_agent, rx, send).await;
        });
        tx.unbounded_send(open_cmd.to_string()).unwrap();
        rig.machine.work();
        let p = probe.borrow();
        assert_eq!(
            p.refused.len(),
            1,
            "expected refusal for {open_cmd}: {:?}",
            p.messages
        );
        if expect_lost {
            assert!(
                !p.lost.is_empty(),
                "expected Lost before Refused for {open_cmd}"
            );
        }
        assert!(p.root.is_none());
        p.refused[0].clone()
    };

    // a) Owned subagent as root is refused without mutating.
    let owned_refusal = check_preflight_refusal(
        json!({"type": "open", "protocol": VERSION, "conversation": agent_id, "setup": setup_json(&["*"], None)}),
        false,
    );
    assert!(
        owned_refusal.contains("helper agent and cannot be opened as the main conversation")
            && !owned_refusal.to_ascii_lowercase().contains("subagent"),
        "unexpected owned-agent open refusal: {owned_refusal}"
    );
    // b) Nonexistent conversation is refused with Lost.
    check_preflight_refusal(
        json!({"type": "open", "protocol": VERSION, "conversation": 9999, "setup": setup_json(&["*"], None)}),
        true,
    );
    // c) Nonexistent `after` on main is refused with Lost.
    check_preflight_refusal(
        json!({"type": "open", "protocol": VERSION, "conversation": root, "after": 999999, "setup": setup_json(&["*"], None)}),
        true,
    );
    // d) `fork: true` without `after` is refused, and `fork: true` with `resumeWork` is refused.
    check_preflight_refusal(
        json!({"type": "open", "protocol": VERSION, "conversation": root, "fork": true, "setup": setup_json(&["*"], None)}),
        false,
    );
    let fork_resume_refusal = check_preflight_refusal(
        json!({
            "type": "open",
            "protocol": VERSION,
            "conversation": root,
            "after": main_pos,
            "fork": true,
            "resumeWork": [{"subject": {"agent": agent_id}}],
            "setup": setup_json(&["*"], None),
        }),
        false,
    );
    assert!(
        fork_resume_refusal
            .contains("cannot include saved agent or program positions (resumeWork)")
            && !fork_resume_refusal
                .to_ascii_lowercase()
                .contains("subagent"),
        "unexpected fork+resumeWork refusal: {fork_resume_refusal}"
    );
    // e) Parent's `main_pos` passed as subagent's cursor in `resumeWork` is refused with Lost (`views.txt`).
    check_preflight_refusal(
        json!({
            "type": "open",
            "protocol": VERSION,
            "conversation": root,
            "after": main_pos,
            "resumeWork": [{"subject": {"agent": agent_id}, "after": main_pos}],
            "setup": setup_json(&["*"], None),
        }),
        true,
    );
    // f) Bogus cursor for program in `resumeWork` is refused with Lost.
    check_preflight_refusal(
        json!({
            "type": "open",
            "protocol": VERSION,
            "conversation": root,
            "after": main_pos,
            "resumeWork": [{"subject": {"program": prog_id}, "after": 999999}],
            "setup": setup_json(&["*"], None),
        }),
        true,
    );
    // g) Unknown program ID in `resumeWork` is refused with Lost.
    check_preflight_refusal(
        json!({
            "type": "open",
            "protocol": VERSION,
            "conversation": root,
            "resumeWork": [{"subject": {"program": 888888}, "after": 1}],
            "setup": setup_json(&["*"], None),
        }),
        true,
    );
    // h) Program's cursor passed as `main`'s `after` is refused with Lost (symmetric cursor isolation).
    let prog_pos = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::program(prog_id))
        .unwrap();
    check_preflight_refusal(
        json!({
            "type": "open",
            "protocol": VERSION,
            "conversation": root,
            "after": prog_pos,
            "setup": setup_json(&["*"], None),
        }),
        true,
    );

    // The background program on root 1 must STILL be running (not stopped by failed opens)!
    assert_eq!(
        rig.client
            .borrow()
            .work_of(Subject::program(prog_id))
            .unwrap()
            .phase,
        WorkPhase::Background
    );
    // Now advance clock so it finishes normally.
    rig.pass(500);
    // Confirm the program stream saw its nested `nap` call and ended cleanly.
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
    // Exercises all 3 `views.txt` invariants on real `attnx_protocol::serve`:
    // 1. Subagent and main have independent cursors; parent cursor is rejected by child.
    // 2. Program nested calls appear ONLY on `Subject::Program`, never leak into main's stream
    //    or below main's `Item::End`.
    // 3. When a `once` subagent archives and a background program finishes while the client is
    //    disconnected, reconnecting with old `resumeWork` cursors replays remaining entries +
    //    terminal frames + `Position` + `Status { working: false }` and drops watches cleanly.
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
                // Turn triggered by background program completion after client disconnected:
                turn_text("Main saw bg finish."),
            ],
        ),
        (
            "ONCE_TASK",
            vec![
                turn_call("sc1", "nap", json!({"ms": 200, "label": "childnap"})),
                turn_text("Once subagent done."),
            ],
        ),
    ]);

    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Deferred, None);
    rig.open(json!({}));
    let root = rig.client.borrow().root.unwrap();
    rig.work(
        root,
        Subject::Main,
        "req-1",
        json!({"op": "submit", "content": [{"type": "text", "text": "kick off"}]}),
    );
    let agent_id = rig.client.borrow().agents()[0];
    let bind_req = rig
        .client
        .borrow()
        .work_of(Subject::agent(agent_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "root": root,
        "agent": agent_id,
        "request": bind_req,
        "session": "sess-once",
    }));

    let prog_id = rig.client.borrow().programs()[0];

    // Snapshot client cursors BEFORE either the `once` subagent or background program finishes!
    let main_after_mid = *rig.client.borrow().positions.get(&Subject::Main).unwrap();
    let agent_after_mid = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::agent(agent_id))
        .unwrap();
    let prog_after_mid = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::program(prog_id))
        .unwrap();

    // Verify program nested call is NOT in main's stream!
    {
        let c = rig.client.borrow();
        let main_frames = c.streams.get(&Subject::Main).unwrap();
        let main_nested_naps: Vec<_> = main_frames
            .iter()
            .filter(
                |f| matches!(f, Frame::Item { item: Item::Call { tool, .. }, .. } if tool == "nap"),
            )
            .collect();
        assert!(
            main_nested_naps.is_empty(),
            "program's nested nap must never leak into main stream: {main_nested_naps:?}"
        );
    }

    // Simulate client disconnecting while the server finishes BOTH the `once` subagent and
    // the background program, then cleanly close and reopen with the saved mid-run cursors!
    rig.pass(400);
    let (rig2, _) = rig.close_and_reopen(model, AgentBinding::Deferred, None);
    rig2.open(json!({
        "conversation": root,
        "after": main_after_mid,
        "resumeWork": [
            {"subject": {"agent": agent_id}, "after": agent_after_mid},
            {"subject": {"program": prog_id}, "after": prog_after_mid},
        ],
        "setup": setup_json(&["*"], None),
    }));

    let p = rig2.client.borrow();
    assert!(
        p.refused.is_empty(),
        "reconnect should succeed: {:?}",
        p.refused
    );

    // Archived `once` subagent caught up and delivered its final answer + End + Position + Status(false).
    let agent_frames = p.streams.get(&Subject::agent(agent_id)).unwrap();
    assert!(
        agent_frames
            .iter()
            .any(|f| matches!(f, Frame::Item { item: Item::Text { text }, .. } if text == "Once subagent done.")),
        "archived subagent must replay remaining text: {agent_frames:?}"
    );
    assert!(
        agent_frames.iter().any(|f| matches!(
            f,
            Frame::Item {
                item: Item::End(_),
                ..
            }
        )),
        "archived subagent must replay End: {agent_frames:?}"
    );
    assert!(
        matches!(
            agent_frames
                .iter()
                .rev()
                .find(|f| matches!(f, Frame::Status { .. })),
            Some(Frame::Status { working: false, .. })
        ),
        "archived subagent catch-up should end idle: {agent_frames:?}"
    );
    assert!(*p.positions.get(&Subject::agent(agent_id)).unwrap() > agent_after_mid);

    // Finished background program caught up and delivered its completed nested nap + Position + Status(false).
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
        "finished program must replay completed nested call: {prog_frames:?}"
    );
    assert!(
        matches!(
            prog_frames.last(),
            Some(Frame::Status { working: false, .. })
        ),
        "finished program catch-up should end idle: {prog_frames:?}"
    );
    assert!(*p.positions.get(&Subject::program(prog_id)).unwrap() > prog_after_mid);

    // Main never had the program's nested `nap` call leak into its stream.
    let main_frames = p.streams.get(&Subject::Main).unwrap();
    assert!(
        !main_frames.iter().any(
            |f| matches!(f, Frame::Item { item: Item::Call { tool, .. }, .. } if tool == "nap")
        ),
        "nested program call leaked into main on reconnect: {main_frames:?}"
    );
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

    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Deferred, None);
    rig.open(json!({
        "mainActor": { "session": "sess-main", "anchor": "term-main" }
    }));
    let root = rig.client.borrow().root.unwrap();

    rig.work(
        root,
        Subject::Main,
        "go",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );

    // Main called `echo_actor` with its `Open.mainActor`.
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

    // First subagent (`helper`) is waiting in `phase: "binding"` with a `bindRequest`.
    let helper_id = rig.client.borrow().agents()[0];
    let helper_work = rig
        .client
        .borrow()
        .work_of(Subject::agent(helper_id))
        .unwrap()
        .clone();
    assert_eq!(helper_work.phase, WorkPhase::Binding);
    let bind_req = helper_work.bind_request.clone().unwrap();

    // Unbound agent rejects direct Work commands (cannot fall back to main).
    rig.work(
        root,
        Subject::agent(helper_id),
        "early-msg",
        json!({"op": "submit", "content": [{"type": "text", "text": "too early"}]}),
    );
    let early = rig.client.borrow().receipt("early-msg").unwrap().clone();
    assert!(
        matches!(
            early,
            Message::Receipt {
                accepted: false,
                ..
            }
        ),
        "unbound agent must reject submit: {early:?}"
    );
    rig.work(
        root,
        Subject::agent(helper_id),
        "early-cfg",
        json!({"op": "configure", "setup": setup_json(&["*"], Some("/tmp"))}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("early-cfg"),
        Some(Message::Receipt {
            accepted: false,
            ..
        })
    ));

    // Bind `helper` with session + anchor.
    rig.send(json!({
        "type": "bind",
        "root": root,
        "agent": helper_id,
        "request": bind_req,
        "session": "sess-helper",
        "anchor": "term-helper",
    }));
    assert!(matches!(
        rig.client.borrow().bound(&bind_req),
        Some(Message::Bound { session: Some(s), refusal: None, .. }) if s == "sess-helper"
    ));

    // Re-sending the exact same Bind is idempotent.
    rig.send(json!({
        "type": "bind",
        "root": root,
        "agent": helper_id,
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

    // Re-sending the same Bind request with a CONFLICTING session is rejected.
    rig.send(json!({
        "type": "bind",
        "root": root,
        "agent": helper_id,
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

    // Helper ran `echo_actor` and received its own bound actor (NOT main's!).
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

    // Second subagent (`denied`) is now awaiting bind; refuse it cleanly.
    let denied_id = rig
        .client
        .borrow()
        .agents()
        .into_iter()
        .find(|&id| id != helper_id)
        .unwrap();
    let deny_req = rig
        .client
        .borrow()
        .work_of(Subject::agent(denied_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "root": root,
        "agent": denied_id,
        "request": deny_req,
        "refusal": "slot cap reached",
    }));
    assert!(matches!(
        rig.client.borrow().bound(&deny_req),
        Some(Message::Bound { session: None, refusal: Some(r), .. }) if r == "slot cap reached"
    ));

    // Main received the tool error from refusing `denied` and finished cleanly.
    let main_frames = rig
        .client
        .borrow()
        .streams
        .get(&Subject::Main)
        .unwrap()
        .clone();
    assert!(
        main_frames.iter().any(
            |f| matches!(f, Frame::Item { item: Item::Text { text }, .. } if text == "All done.")
        ),
        "main should complete after refused bind: {main_frames:?}"
    );
}

#[test]
fn overlapping_call_ids_wrong_root_stale_competing_and_receipt_replay() {
    // Main, a bound subagent, and a background program all issue a gated `nap` call with the
    // IDENTICAL model call ID `"same-id"`. Each hold must be addressable solely by
    // `(root, subject, call, task)`.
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
    // Notice `nap` is NOT in `freeTools`, so every `nap` call pauses in `asking`.
    rig.open(json!({
        "setup": setup_json(&["codemode", "agent"], None),
    }));
    let root = rig.client.borrow().root.unwrap();
    rig.work(
        root,
        Subject::Main,
        "r-start",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );

    let sub_id = rig.client.borrow().agents()[0];
    let bind_req = rig
        .client
        .borrow()
        .work_of(Subject::agent(sub_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "root": root,
        "agent": sub_id,
        "request": bind_req,
        "session": "sess-sub",
    }));

    let prog_id = rig.client.borrow().programs()[0];

    // All three subjects now have an active hold (`SlotStatus::Asking`).
    let main_hold = rig
        .client
        .borrow()
        .work_of(Subject::Main)
        .unwrap()
        .holds
        .first()
        .cloned()
        .expect("main hold");
    let sub_hold = rig
        .client
        .borrow()
        .work_of(Subject::agent(sub_id))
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

    // 1. Wrong `root` returns a scoped rejected Receipt WITHOUT closing the connection.
    rig.work(
        ConversationId(999),
        Subject::Main,
        "wrong-root",
        json!({"op": "decide", "call": main_hold.call, "task": main_hold.task, "decision": "allow"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("wrong-root"),
        Some(Message::Receipt {
            root: ConversationId(999),
            accepted: false,
            ..
        })
    ));
    assert!(rig.client.borrow().refused.is_empty());

    // 2. Stale `task` on subagent returns rejected Receipt (no silent fallback to main).
    rig.work(
        root,
        Subject::agent(sub_id),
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

    // 3. Competing approvals on subagent hold: winner commits, second (different request) fails.
    rig.work(
        root,
        Subject::agent(sub_id),
        "win-sub",
        json!({"op": "decide", "call": sub_hold.call, "task": sub_hold.task, "decision": "allow"}),
    );
    rig.work(
        root,
        Subject::agent(sub_id),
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

    // 4. Decide the program's nested hold and main's hold independently.
    rig.work(
        root,
        Subject::program(prog_id),
        "allow-prog",
        json!({"op": "decide", "call": prog_hold.call, "task": prog_hold.task, "decision": "allow"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("allow-prog"),
        Some(Message::Receipt { accepted: true, .. })
    ));
    rig.work(
        root,
        Subject::Main,
        "allow-main",
        json!({"op": "decide", "call": main_hold.call, "task": main_hold.task, "decision": "allow"}),
    );
    assert!(matches!(
        rig.client.borrow().receipt("allow-main"),
        Some(Message::Receipt { accepted: true, .. })
    ));

    rig.pass(50);

    // 5. Crash & reconnect: replaying `allow-main` with identical payload returns cached
    //    `accepted: true` receipt; reusing `allow-main` with a DIFFERENT op/payload returns
    //    `accepted: false`!
    let (rig2, old_client) = rig.crash_and_reopen(model, AgentBinding::Deferred, None);
    let old_after = *old_client.borrow().positions.get(&Subject::Main).unwrap();
    rig2.open(json!({
        "conversation": root,
        "after": old_after,
        "setup": setup_json(&["codemode", "agent"], None),
    }));
    rig2.work(
        root,
        Subject::Main,
        "allow-main",
        json!({"op": "decide", "call": main_hold.call, "task": main_hold.task, "decision": "allow"}),
    );
    assert!(matches!(
        rig2.client.borrow().receipt("allow-main"),
        Some(Message::Receipt { accepted: true, .. })
    ));
    rig2.work(root, Subject::Main, "allow-main", json!({"op": "stop"}));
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
    rig.open(json!({}));
    let root = rig.client.borrow().root.unwrap();

    // Start main -> spawns subagent.
    rig.work(
        root,
        Subject::Main,
        "m-req-1",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );
    let sub_id = rig.client.borrow().agents()[0];
    let bind_req = rig
        .client
        .borrow()
        .work_of(Subject::agent(sub_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "root": root,
        "agent": sub_id,
        "request": bind_req,
        "session": "sess-sub",
    }));

    // Both main and sub are mid-nap. Queue follow-up user drafts on BOTH!
    rig.work(
        root,
        Subject::Main,
        "draft-main",
        json!({"op": "submit", "mode": "followUp", "content": [{"type": "text", "text": "main draft"}]}),
    );
    rig.work(
        root,
        Subject::agent(sub_id),
        "draft-sub",
        json!({"op": "submit", "mode": "followUp", "content": [{"type": "text", "text": "sub draft"}]}),
    );

    // 1. PreviewStop in `family` scope.
    rig.work(
        root,
        Subject::Main,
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
        .work_of(Subject::Main)
        .unwrap()
        .run
        .unwrap();
    let sub_run = rig
        .client
        .borrow()
        .work_of(Subject::agent(sub_id))
        .unwrap()
        .run
        .unwrap();
    assert_eq!(preview_val["agents"].as_array().unwrap().len(), 1);

    // 2. Stale `expected` in StopGroup is rejected without stopping anything (both primary and
    //    non-primary mismatches, AND idle-expectation `run: null` when actually running!).
    rig.work(
        root,
        Subject::Main,
        "stop-stale",
        json!({
            "op": "stopGroup",
            "scope": "family",
            "expected": [{"subject": {"main": true}, "run": 99999}],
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
    rig.work(
        root,
        Subject::Main,
        "stop-stale-idle",
        json!({
            "op": "stopGroup",
            "scope": "family",
            "expected": [{"subject": {"main": true}, "run": null}],
            "selected": [],
        }),
    );
    assert!(matches!(
        rig.client.borrow().receipt("stop-stale-idle"),
        Some(Message::Receipt {
            accepted: false,
            ..
        })
    ));
    rig.work(
        root,
        Subject::Main,
        "stop-stale-sub",
        json!({
            "op": "stopGroup",
            "scope": "family",
            "expected": [
                {"subject": {"main": true}, "run": main_run},
                {"subject": {"agent": sub_id}, "run": 99999},
            ],
            "selected": [],
        }),
    );
    assert!(matches!(
        rig.client.borrow().receipt("stop-stale-sub"),
        Some(Message::Receipt {
            accepted: false,
            ..
        })
    ));
    assert_eq!(
        rig.client.borrow().work_of(Subject::Main).unwrap().phase,
        WorkPhase::Working
    );

    // 3. Fresh StopGroup stops both main and sub atomically and returns BOTH withdrawn drafts!
    let sub_operation = preview_val["agents"][0]["operation"].clone();
    rig.work(
        root,
        Subject::Main,
        "stop-ok",
        json!({
            "op": "stopGroup",
            "scope": "family",
            "expected": [
                {"subject": {"main": true}, "run": main_run},
                {"subject": {"agent": sub_id}, "run": sub_run},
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
    assert_eq!(
        withdrawn[&root.0.to_string()],
        json!(["draft-main"]),
        "main draft missing from stopGroup receipt: {withdrawn:?}"
    );
    assert_eq!(
        withdrawn[&sub_id.0.to_string()],
        json!(["draft-sub"]),
        "sub draft missing from stopGroup receipt: {withdrawn:?}"
    );
    assert!(
        preview_val["agents"][0]["operation"]["runOrigin"].is_u64(),
        "StopOperation::ActiveTurn must use camelCase runOrigin: {preview_val}"
    );

    // Each stream also received `Frame::Submission { status: "unanswered", reason: "aborted" }`.
    let c = rig.client.borrow();
    let main_aborted = c.streams.get(&Subject::Main).unwrap().iter().any(|f| {
        matches!(
            f,
            Frame::Submission {
                request,
                progress: attnx_kernel::InputProgress::Unanswered { why, .. }
            } if request == "draft-main" && why.reason == "aborted"
        )
    });
    let sub_aborted = c
        .streams
        .get(&Subject::agent(sub_id))
        .unwrap()
        .iter()
        .any(|f| {
            matches!(
                f,
                Frame::Submission {
                    request,
                    progress: attnx_kernel::InputProgress::Unanswered { why, .. }
                } if request == "draft-sub" && why.reason == "aborted"
            )
        });
    assert!(main_aborted, "main stream missing aborted submission");
    assert!(sub_aborted, "sub stream missing aborted submission");
}

#[test]
fn durable_usage_records_dedup_on_reconnect_beside_ephemeral_and_fork_totals() {
    let model = RoutedModel::new([(
        "default",
        vec![
            turn_fail(CallError::passing("brief blip")),
            turn_text(&"Answer one. ".repeat(10_000)),
            turn_text(&"Answer two. ".repeat(10_000)),
            // Manual compaction turn:
            turn_text("Compact summary."),
            // Ephemeral askBeside turn:
            turn_text("Side answer."),
        ],
    )]);

    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Deferred, None);
    rig.open(json!({}));
    let root = rig.client.borrow().root.unwrap();

    // 1. Run with retry -> commits durable usage records on failure + success.
    rig.work(
        root,
        Subject::Main,
        "q1",
        json!({"op": "submit", "content": [{"type": "text", "text": "hello"}]}),
    );
    // Advance clock past retry backoff.
    rig.pass(60_000);

    // Second turn so conversation is long enough to compact.
    rig.work(
        root,
        Subject::Main,
        "q2",
        json!({"op": "submit", "content": [{"type": "text", "text": "more"}]}),
    );

    // 2. Manual compaction -> commits durable compaction usage record.
    rig.work(
        root,
        Subject::Main,
        "c1",
        json!({"op": "compact", "instructions": "keep key facts"}),
    );
    let after_compact = *rig.client.borrow().positions.get(&Subject::Main).unwrap();

    // 3. AskBeside -> emits `Frame::Beside`, NOT `Frame::UsageRecord`.
    let usage_before_beside = rig
        .client
        .borrow()
        .usage_records
        .get(&Subject::Main)
        .cloned()
        .unwrap_or_default();
    assert!(
        usage_before_beside
            .iter()
            .any(|(_, u)| u.kind == UsageKind::Generation),
        "missing generation usage record: {usage_before_beside:?}"
    );
    assert!(
        usage_before_beside
            .iter()
            .any(|(_, u)| u.kind == UsageKind::Compaction),
        "missing compaction usage record: {usage_before_beside:?}"
    );

    rig.work(
        root,
        Subject::Main,
        "b1",
        json!({"op": "askBeside", "question": "quick question"}),
    );
    let usage_after_beside = rig
        .client
        .borrow()
        .usage_records
        .get(&Subject::Main)
        .cloned()
        .unwrap_or_default();
    assert_eq!(
        usage_before_beside, usage_after_beside,
        "askBeside must not emit durable UsageRecord"
    );
    assert!(
        rig.client
            .borrow()
            .streams
            .get(&Subject::Main)
            .unwrap()
            .iter()
            .any(|f| matches!(f, Frame::Beside { request, .. } if request == "b1"))
    );

    // 4. Crash and replay from start (after: None) -> exact same committed EntryIds for dedup.
    let (rig2, _) = rig.crash_and_reopen(model.clone(), AgentBinding::Deferred, None);
    rig2.open(json!({ "conversation": root }));
    let replayed_usage = rig2
        .client
        .borrow()
        .usage_records
        .get(&Subject::Main)
        .cloned()
        .unwrap_or_default();
    assert_eq!(
        replayed_usage, usage_before_beside,
        "replayed usage records must keep identical EntryIds for client deduplication"
    );

    // 5. Fork from `after_compact` -> fork resets Totals.models (confirmed by next run's End report).
    let (rig3, _) = rig2.crash_and_reopen(model.clone(), AgentBinding::Deferred, None);
    model.push("default", turn_text("After fork."));
    rig3.open(json!({
        "conversation": root,
        "after": after_compact,
        "fork": true,
    }));
    let forked_root = rig3.client.borrow().root.unwrap();
    assert_ne!(forked_root, root);
    rig3.work(
        forked_root,
        Subject::Main,
        "q-fork",
        json!({"op": "submit", "content": [{"type": "text", "text": "on fork"}]}),
    );
    // Only the single post-fork generation turn (input=10, output=5) should be in Totals.models!
    let totals = rig3
        .machine
        .run(rig3.agent.conversation(forked_root).usage())
        .unwrap();
    let total_input: u64 = totals.models.values().map(|u| u.input).sum();
    assert_eq!(
        total_input, 10,
        "fork should reset Totals.models: {totals:?}"
    );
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
    rig.open(json!({
        "setup": setup_json(&["*"], Some("/repo-a")),
    }));
    let root = rig.client.borrow().root.unwrap();

    // Main received skill-a on open.
    assert_eq!(
        rig.client.borrow().skills[&Subject::Main]
            .last()
            .unwrap()
            .iter()
            .map(|s| s.name.as_str())
            .collect::<Vec<_>>(),
        vec!["skill-a"]
    );

    // Spawn subagent and background program.
    rig.work(
        root,
        Subject::Main,
        "go",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );
    let sub_id = rig.client.borrow().agents()[0];
    let bind_req = rig
        .client
        .borrow()
        .work_of(Subject::agent(sub_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "root": root,
        "agent": sub_id,
        "request": bind_req,
        "session": "sess-sub",
    }));
    let prog_id = rig.client.borrow().programs()[0];

    // Configure subagent to `/repo-b` -> sub gets `skill-b`, main stays on `skill-a`.
    rig.work(
        root,
        Subject::agent(sub_id),
        "cfg-b",
        json!({"op": "configure", "setup": setup_json(&["*"], Some("/repo-b"))}),
    );
    assert_eq!(
        rig.client.borrow().skills[&Subject::agent(sub_id)]
            .last()
            .unwrap()
            .iter()
            .map(|s| s.name.as_str())
            .collect::<Vec<_>>(),
        vec!["skill-b"]
    );

    // Clear ONLY subagent's skills by moving it to `/empty` -> emits `skills: []` on sub,
    // without touching main's skills!
    let main_emissions_before = rig.client.borrow().skills[&Subject::Main].len();
    rig.work(
        root,
        Subject::agent(sub_id),
        "cfg-empty",
        json!({"op": "configure", "setup": setup_json(&["*"], Some("/empty"))}),
    );
    assert!(
        rig.client.borrow().skills[&Subject::agent(sub_id)]
            .last()
            .unwrap()
            .is_empty(),
        "subagent must receive explicit empty skills list when cleared"
    );
    assert_eq!(
        rig.client.borrow().skills[&Subject::Main].len(),
        main_emissions_before,
        "clearing subagent skills must not affect main"
    );

    // Programs NEVER emit `Frame::Skills`.
    rig.pass(100);
    assert!(
        !rig.client
            .borrow()
            .skills
            .contains_key(&Subject::program(prog_id)),
        "programs must never emit Skills frames"
    );
}

#[test]
fn whole_family_close_and_resume_preserves_holds_and_queued_input() {
    let model = RoutedModel::new([
        (
            "default",
            vec![
                turn_call(
                    "s1",
                    "agent",
                    json!({"action": "spawn", "name": "sub", "task": "SUB_RESUME"}),
                ),
                turn_call("m-hold", "nap", json!({"ms": 10, "label": "main-hold"})),
                turn_text("Main resumed cleanly."),
                turn_text("Main got sub report 1."),
                turn_text("Main got sub report 2."),
            ],
        ),
        (
            "SUB_RESUME",
            vec![
                turn_call("c-hold", "nap", json!({"ms": 10, "label": "sub-hold"})),
                turn_text("Sub resumed first."),
                turn_text("Sub handled queued."),
            ],
        ),
    ]);

    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Deferred, None);
    // `nap` is gated (not in freeTools).
    rig.open(json!({
        "setup": setup_json(&["agent", "codemode"], None),
    }));
    let root = rig.client.borrow().root.unwrap();

    rig.work(
        root,
        Subject::Main,
        "m-go",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );
    let sub_id = rig.client.borrow().agents()[0];
    let bind_req = rig
        .client
        .borrow()
        .work_of(Subject::agent(sub_id))
        .unwrap()
        .bind_request
        .clone()
        .unwrap();
    rig.send(json!({
        "type": "bind",
        "root": root,
        "agent": sub_id,
        "request": bind_req,
        "session": "sess-sub",
    }));

    // Queue a message on subagent while subagent is holding on `nap`.
    rig.work(
        root,
        Subject::agent(sub_id),
        "sub-queued",
        json!({"op": "submit", "mode": "followUp", "content": [{"type": "text", "text": "after resume"}]}),
    );
    assert_eq!(
        rig.client
            .borrow()
            .work_of(Subject::Main)
            .unwrap()
            .holds
            .len(),
        1
    );
    assert_eq!(
        rig.client
            .borrow()
            .work_of(Subject::agent(sub_id))
            .unwrap()
            .holds
            .len(),
        1
    );

    // Cleanly close the entire family (like `attnx serve` EOF) and reopen with saved cursors!
    let (rig2, old_client) = rig.close_and_reopen(model, AgentBinding::Deferred, None);
    let main_after = *old_client.borrow().positions.get(&Subject::Main).unwrap();
    let resume_work = old_client.borrow().resume_work_cursors();

    rig2.open(json!({
        "conversation": root,
        "after": main_after,
        "resumeWork": resume_work,
        "setup": setup_json(&["agent", "codemode"], None),
    }));

    // Both holds survived close + reopen intact!
    let main_hold = rig2
        .client
        .borrow()
        .work_of(Subject::Main)
        .unwrap()
        .holds
        .first()
        .cloned()
        .expect("main hold survived close/reopen");
    let sub_hold = rig2
        .client
        .borrow()
        .work_of(Subject::agent(sub_id))
        .unwrap()
        .holds
        .first()
        .cloned()
        .expect("sub hold survived close/reopen");

    // Allow both holds -> both runs finish AND subagent processes its preserved queued message.
    rig2.work(
        root,
        Subject::Main,
        "allow-m",
        json!({"op": "decide", "call": main_hold.call, "task": main_hold.task, "decision": "allow"}),
    );
    rig2.work(
        root,
        Subject::agent(sub_id),
        "allow-s",
        json!({"op": "decide", "call": sub_hold.call, "task": sub_hold.task, "decision": "allow"}),
    );
    rig2.pass(50);

    let c2 = rig2.client.borrow();
    assert!(
        c2.streams
            .get(&Subject::Main)
            .unwrap()
            .iter()
            .any(|f| matches!(f, Frame::Item { item: Item::Text { text }, .. } if text == "Main resumed cleanly.")),
        "main did not finish after resume"
    );
    let sub_texts: Vec<_> = c2
        .streams
        .get(&Subject::agent(sub_id))
        .unwrap()
        .iter()
        .filter_map(|f| match f {
            Frame::Item {
                item: Item::Text { text },
                ..
            } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        sub_texts.contains(&"Sub resumed first.") && sub_texts.contains(&"Sub handled queued."),
        "sub did not preserve queued message across close/resume: {sub_texts:?}"
    );
}

/// Streaming text deltas on one conversation while 8 subagents are registered must not trigger
/// per-delta `Family` rebuilds or emit spurious `Family` messages.
#[test]
fn streaming_text_deltas_with_many_agents_skip_family_rebuilds() {
    use std::time::Instant;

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
    // Room for subagent report turns if any fire before our streaming turn:
    for _ in 0..8 {
        default_turns.push(turn_text("Noted."));
    }
    // Now a streaming turn with 100 separate text chunks!
    let mut streamed = Turn::default();
    for i in 0..100 {
        streamed = streamed.and_say(&format!("chunk-{i} "));
    }
    default_turns.push(streamed);
    routes.push(("default", default_turns));

    let model = RoutedModel::new(routes);
    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Immediate, None);
    rig.open(json!({}));
    let root = rig.client.borrow().root.unwrap();

    // Spawn all 8 subagents and let them settle.
    rig.work(
        root,
        Subject::Main,
        "spawn-all",
        json!({"op": "submit", "content": [{"type": "text", "text": "spawn 8"}]}),
    );
    assert_eq!(rig.client.borrow().agents().len(), 8);

    // Measure the 100-chunk streaming turn on main while all 8 subagents exist in the family.
    let family_before = rig
        .client
        .borrow()
        .messages
        .iter()
        .filter(|m| matches!(m, Message::Family { .. }))
        .count();
    let started = Instant::now();
    rig.work(
        root,
        Subject::Main,
        "stream-100",
        json!({"op": "submit", "content": [{"type": "text", "text": "stream 100 chunks"}]}),
    );
    let elapsed = started.elapsed();

    let family_after = rig
        .client
        .borrow()
        .messages
        .iter()
        .filter(|m| matches!(m, Message::Family { .. }))
        .count();
    let delta_family_msgs = family_after - family_before;
    // Only the working->idle transitions (at most a handful, NOT 100+ per-chunk rebuilds).
    assert!(
        delta_family_msgs <= 4,
        "expected <= 4 Family updates for a 100-chunk stream with 8 agents, got {delta_family_msgs} in {elapsed:?}"
    );
}

#[test]
fn forked_subagent_does_not_replay_parent_usage_and_archive_restore_use_numeric_ids() {
    let model = RoutedModel::new([
        (
            "default",
            vec![
                turn_text("Main pre-fork answer."),
                turn_call(
                    "sf1",
                    "agent",
                    json!({"action": "spawn", "name": "forked", "task": "FORK_SUB", "context": "fork"}),
                ),
                turn_text("Main post-spawn."),
                turn_text("Main noted fork report."),
            ],
        ),
        ("FORK_SUB", vec![turn_text("Forked child answer.")]),
    ]);
    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Immediate, None);
    rig.open(json!({}));
    let root = rig.client.borrow().root.unwrap();

    // Turn 1 on main commits a pre-fork Note::Usage entry.
    rig.work(
        root,
        Subject::Main,
        "m1",
        json!({"op": "submit", "content": [{"type": "text", "text": "first"}]}),
    );
    let main_pre_fork_usage_ids: Vec<EntryId> = rig
        .client
        .borrow()
        .usage_records
        .get(&Subject::Main)
        .unwrap()
        .iter()
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(main_pre_fork_usage_ids.len(), 1);

    // Turn 2 spawns a forked subagent (`context: "fork"`).
    rig.work(
        root,
        Subject::Main,
        "m2",
        json!({"op": "submit", "content": [{"type": "text", "text": "spawn forked"}]}),
    );
    let sub_id = rig.client.borrow().agents()[0];

    // Forked subagent must emit ONLY its own usage record, NEVER main's pre-fork entry ID!
    let sub_usage_ids: Vec<EntryId> = rig
        .client
        .borrow()
        .usage_records
        .get(&Subject::agent(sub_id))
        .unwrap()
        .iter()
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(
        sub_usage_ids.len(),
        1,
        "expected only child's own usage: {sub_usage_ids:?}"
    );
    assert!(
        !sub_usage_ids.contains(&main_pre_fork_usage_ids[0]),
        "forked subagent replayed parent pre-fork UsageRecord!"
    );

    // Archive and Restore receipts carry numeric `agent` and `parent` IDs (not strings).
    rig.work(
        root,
        Subject::agent(sub_id),
        "arch-1",
        json!({"op": "archive"}),
    );
    let arch_val = match rig.client.borrow().receipt("arch-1").unwrap() {
        Message::Receipt {
            accepted: true,
            value: Some(v),
            ..
        } => v.clone(),
        other => panic!("expected archive receipt: {other:?}"),
    };
    assert_eq!(arch_val["agent"], json!(sub_id.0));
    assert_eq!(arch_val["parent"], json!(root.0));
    assert_eq!(arch_val["archived"], json!(true));

    rig.work(
        root,
        Subject::agent(sub_id),
        "rest-1",
        json!({"op": "restore", "name": "forked-back"}),
    );
    let rest_val = match rig.client.borrow().receipt("rest-1").unwrap() {
        Message::Receipt {
            accepted: true,
            value: Some(v),
            ..
        } => v.clone(),
        other => panic!("expected restore receipt: {other:?}"),
    };
    assert_eq!(rest_val["agent"], json!(sub_id.0));
    assert_eq!(rest_val["parent"], json!(root.0));
    assert_eq!(rest_val["name"], json!("forked-back"));
    assert_eq!(rest_val["archived"], json!(false));

    // Archive and Restore on `main` are refused with helper-agent wording.
    rig.work(root, Subject::Main, "arch-main", json!({"op": "archive"}));
    match rig.client.borrow().receipt("arch-main").unwrap() {
        Message::Receipt {
            accepted: false,
            reason: Some(reason),
            ..
        } => {
            assert_eq!(
                reason,
                "Only a helper agent can be archived (archive requires an agent subject)."
            );
        }
        other => panic!("expected rejected archive receipt on main: {other:?}"),
    }
    rig.work(root, Subject::Main, "rest-main", json!({"op": "restore"}));
    match rig.client.borrow().receipt("rest-main").unwrap() {
        Message::Receipt {
            accepted: false,
            reason: Some(reason),
            ..
        } => {
            assert_eq!(
                reason,
                "Only a helper agent can be restored (restore requires an agent subject)."
            );
        }
        other => panic!("expected rejected restore receipt on main: {other:?}"),
    }
}

/// R1 (case 1): A quick program with nested calls that starts and finishes between `Watch<Live>`
/// looks must still appear in `Family` (before `main`'s `Position` past `ProgramStart`) and
/// deliver every nested call on `Subject::Program` to a connected client.
#[test]
fn quick_program_with_nested_calls_reaches_connected_client() {
    let model = RoutedModel::new([(
        "default",
        vec![
            turn_call(
                "qp1",
                "codemode",
                json!({
                    "code": "const r = await tools.echo_actor({tag: 'fast-nested'}); return r;",
                    "description": "Quick nested program"
                }),
            ),
            turn_text("Quick program done."),
        ],
    )]);
    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Immediate, None);
    rig.open(json!({}));
    let root = rig.client.borrow().root.unwrap();

    rig.work(
        root,
        Subject::Main,
        "q-fast",
        json!({"op": "submit", "content": [{"type": "text", "text": "run fast program"}]}),
    );

    let c = rig.client.borrow();
    // 1. A `Family` message must have named the program at least once.
    let prog_id = c
        .messages
        .iter()
        .find_map(|m| match m {
            Message::Family { changed, .. } => changed.iter().find_map(|w| match w.subject {
                Subject::Program { program } => Some(program),
                _ => None,
            }),
            _ => None,
        })
        .expect("connected client must hear about quick program in Family");

    // 2. That `Family` message must arrive BEFORE any `Position` of `main` past the tool result
    //    (specifically before `main` reports its final `End` position).
    let first_prog_family_idx = c
        .messages
        .iter()
        .position(|m| {
            matches!(m, Message::Family { changed, .. }
                if changed.iter().any(|w| w.subject == Subject::Program { program: prog_id }))
        })
        .unwrap();
    let main_end_pos_idx = c
        .messages
        .iter()
        .rposition(|m| {
            matches!(
                m,
                Message::Stream {
                    subject: Subject::Main,
                    frame: Frame::Position { .. },
                    ..
                }
            )
        })
        .unwrap();
    assert!(
        first_prog_family_idx < main_end_pos_idx,
        "Family naming quick program must precede main Position past start"
    );

    // 3. The program stream must contain its nested `echo_actor` call + done + Position + idle.
    let prog_frames = c
        .streams
        .get(&Subject::program(prog_id))
        .expect("quick program must emit stream frames");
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
            } if tool == "echo_actor"
        )),
        "quick program stream missing nested echo_actor call: {prog_frames:?}"
    );
    assert!(
        prog_frames
            .iter()
            .any(|f| matches!(f, Frame::Status { working: false, .. })),
        "quick program stream must settle idle: {prog_frames:?}"
    );
    // 4. Once finished, the program is removed from `Family`.
    assert!(
        !c.family.contains_key(&Subject::program(prog_id)),
        "finished quick program should be removed from live Family"
    );
    drop(c);

    // 5. Even when `Live.programs` is already empty (simulating Watch<Live> coalescing a quick
    //    program that started and finished before the next look, or a fresh client replaying
    //    from `after: None`), the server MUST still discover the program from committed
    //    `ProgramStart` entries, name it in `Family` before main's `Position`, and stream its
    //    nested calls on `Subject::Program`!
    let (rig2, _) = rig.close_and_reopen(model, AgentBinding::Immediate, None);
    rig2.open(json!({
        "conversation": root,
        "setup": setup_json(&["*"], None),
    }));
    let c2 = rig2.client.borrow();
    let prog_frames2 = c2
        .streams
        .get(&Subject::program(prog_id))
        .expect("replaying from start must discover finished program from ProgramStart entries");
    assert!(
        prog_frames2.iter().any(|f| matches!(
            f,
            Frame::Item {
                item: Item::Call {
                    tool,
                    end: Some(attnx_telemetry::ToolCallEnd::Done),
                    ..
                },
                ..
            } if tool == "echo_actor"
        )),
        "finished program replay missing nested echo_actor call: {prog_frames2:?}"
    );
}

/// R1 (case 2): A program that ended before the client stored its first `Position` must replay
/// from the start when reopened with `resumeWork: [{"subject": {"program": id}}]` (absent `after`).
#[test]
fn program_ended_before_first_cursor_saved_replays_on_reopen() {
    let model = RoutedModel::new([(
        "default",
        vec![
            turn_call(
                "bg1",
                "codemode",
                json!({
                    "code": "return await tools.nap({ms: 50, label: 'before-cursor'});",
                    "background": true,
                    "description": "Fast bg"
                }),
            ),
            turn_text("Launched bg."),
            turn_text("Bg finished."),
        ],
    )]);
    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Immediate, None);
    rig.open(json!({}));
    let root = rig.client.borrow().root.unwrap();

    rig.work(
        root,
        Subject::Main,
        "r-bg",
        json!({"op": "submit", "content": [{"type": "text", "text": "go"}]}),
    );
    let prog_id = rig.client.borrow().programs()[0];
    // Program finishes while client has NOT saved any cursor for `prog_id`.
    rig.pass(100);
    let main_after = *rig.client.borrow().positions.get(&Subject::Main).unwrap();

    let (rig2, _) = rig.close_and_reopen(model, AgentBinding::Immediate, None);
    rig2.open(json!({
        "conversation": root,
        "after": main_after,
        "resumeWork": [
            {"subject": {"program": prog_id}}
        ],
        "setup": setup_json(&["*"], None),
    }));

    let c2 = rig2.client.borrow();
    assert!(
        c2.refused.is_empty(),
        "open with absent cursor.after must succeed: {:?}",
        c2.refused
    );
    let prog_frames = c2
        .streams
        .get(&Subject::program(prog_id))
        .expect("finished program must replay from start when cursor.after is absent");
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
        "replayed program missing nested nap call: {prog_frames:?}"
    );
    assert!(
        prog_frames
            .iter()
            .any(|f| matches!(f, Frame::Status { working: false, .. })),
        "replayed finished program must end idle: {prog_frames:?}"
    );
}

/// R1 (case 3): An agent that archived before the client saved its first `Position` must replay
/// from the start on reopen (even when omitted from `resumeWork`).
#[test]
fn agent_archived_before_first_cursor_saved_replays_on_reopen() {
    let model = RoutedModel::new([
        (
            "default",
            vec![
                turn_call(
                    "sp1",
                    "agent",
                    json!({"action": "spawn", "name": "brief", "task": "BRIEF_ONCE", "once": true}),
                ),
                turn_text("Main got brief result."),
            ],
        ),
        (
            "BRIEF_ONCE",
            vec![
                turn_call("bc1", "echo_actor", json!({"tag": "brief"})),
                turn_text("Brief agent finished."),
            ],
        ),
    ]);
    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Immediate, None);
    rig.open(json!({}));
    let root = rig.client.borrow().root.unwrap();

    rig.work(
        root,
        Subject::Main,
        "r-once",
        json!({"op": "submit", "content": [{"type": "text", "text": "spawn brief"}]}),
    );
    let agent_id = rig.client.borrow().agents()[0];
    let main_after = *rig.client.borrow().positions.get(&Subject::Main).unwrap();

    // Client crashes/reopens having saved ONLY main's `after` and NO cursor for `agent_id`
    // (which already archived and is idle).
    let (rig2, _) = rig.close_and_reopen(model, AgentBinding::Immediate, None);
    rig2.open(json!({
        "conversation": root,
        "after": main_after,
        "resumeWork": [],
        "setup": setup_json(&["*"], None),
    }));

    let c2 = rig2.client.borrow();
    assert!(
        c2.refused.is_empty(),
        "reopen must succeed: {:?}",
        c2.refused
    );
    let agent_frames = c2
        .streams
        .get(&Subject::agent(agent_id))
        .expect("archived agent without stored cursor must replay from start");
    assert!(
        agent_frames.iter().any(|f| matches!(
            f,
            Frame::Item {
                item: Item::Text { text },
                ..
            } if text == "Brief agent finished."
        )),
        "archived agent missing its final answer on replay: {agent_frames:?}"
    );
    assert!(
        agent_frames.iter().any(|f| matches!(
            f,
            Frame::Item {
                item: Item::End(_),
                ..
            }
        )),
        "archived agent missing End on replay: {agent_frames:?}"
    );
}

/// R2: An answer stopped midway with partial usage commits a durable `Note::Usage` record
/// (`end: "aborted"`) in the same transaction as `keep_partial`, so the sum of `UsageRecord`s
/// matches `RunReport.usage` and `Totals`.
#[test]
fn stopped_partial_answer_commits_aborted_usage_record() {
    struct PartialUsageProvider(Usage);

    impl Provider for PartialUsageProvider {
        fn name(&self) -> &str {
            "scripted"
        }

        fn models(&self) -> Vec<Model> {
            Scripted::default().models()
        }

        fn answer<'a>(
            &'a self,
            _request: Request,
            answer: &'a Answer,
        ) -> LocalBoxFuture<'a, Result<(), CallError>> {
            let usage = self.0;
            async move {
                answer.message.change(|message| {
                    message.content.push(Block::Text {
                        text: "Half an answer...".into(),
                        text_signature: None,
                    });
                    message.usage = usage;
                });
                futures::future::pending::<()>().await;
                Ok(())
            }
            .boxed_local()
        }
    }

    let partial_usage = Usage {
        input: 77,
        output: 19,
        ..Usage::default()
    };
    let machine = Machine::new();
    let client: Rc<RefCell<ProtoClient>> = Rc::default();
    let send = {
        let client = client.clone();
        move |msg: Message| {
            let line = serde_json::to_string(&msg).unwrap();
            client
                .borrow_mut()
                .take(serde_json::from_str(&line).unwrap());
        }
    };
    let host = Host::default().provider(PartialUsageProvider(partial_usage));
    let agent = machine
        .run(Agent::open(machine.storage(), machine.clock(), host))
        .unwrap();
    let (commands, lines) = unbounded();
    let serve_agent = agent.clone();
    machine.spawn(async move {
        let _ = serve(&serve_agent, lines, send).await;
    });
    let send_cmd = |cmd: Value| {
        commands.unbounded_send(cmd.to_string()).unwrap();
        machine.work();
    };
    send_cmd(json!({
        "type": "open",
        "protocol": VERSION,
        "setup": setup_json(&["*"], None),
    }));
    let root = client.borrow().root.unwrap();

    send_cmd(json!({
        "type": "work",
        "root": root,
        "subject": {"main": true},
        "request": "req-partial",
        "op": "submit",
        "content": [{"type": "text", "text": "start answering"}],
    }));
    // Advance clock past partial-save cadence so `Live.attempt.message` holds the partial answer
    // with its usage before the client stops it midway.
    machine.pass(2_000);
    send_cmd(json!({
        "type": "work",
        "root": root,
        "subject": {"main": true},
        "request": "stop-partial",
        "op": "stop",
    }));

    let c = client.borrow();
    let usage_records = c
        .usage_records
        .get(&Subject::Main)
        .expect("stopped partial answer must emit UsageRecord");
    assert_eq!(usage_records.len(), 1, "{usage_records:?}");
    let (_, rec) = &usage_records[0];
    assert_eq!(rec.kind, UsageKind::Generation);
    assert_eq!(rec.end, attnx_telemetry::ModelCallEnd::Aborted);
    assert_eq!(rec.usage, partial_usage);
    assert_eq!(rec.billing, Billing::default());
    assert!(
        rec.milliseconds >= 2_000,
        "partial aborted attempt usage must record elapsed duration, got {}ms",
        rec.milliseconds
    );

    let end_report = c
        .streams
        .get(&Subject::Main)
        .unwrap()
        .iter()
        .rev()
        .find_map(|f| match f {
            Frame::Item {
                item: Item::End(report),
                ..
            } => Some(report.clone()),
            _ => None,
        })
        .expect("run end report");
    assert_eq!(end_report.end, attnx_telemetry::RunEnd::Aborted);
    assert_eq!(end_report.usage, partial_usage);
}

/// R5a: A forked agent's `entries()` begins with its parent's pre-fork entries. Discovering
/// `ProgramStart` only for entries owned by `self.chat.id()` prevents a forked agent from
/// re-naming and re-streaming its parent's already-finished programs.
#[test]
fn forked_agent_does_not_replay_parent_finished_programs() {
    let model = RoutedModel::new([
        (
            "default",
            vec![
                turn_call(
                    "p1",
                    "codemode",
                    json!({
                        "code": "return await tools.echo_actor({tag: 'parent-prog'});",
                        "description": "Parent program"
                    }),
                ),
                turn_text("Parent program done."),
                turn_call(
                    "sp1",
                    "agent",
                    json!({
                        "action": "spawn",
                        "name": "forked",
                        "task": "FORKED_CHECK",
                        "context": "fork",
                        "once": true
                    }),
                ),
                turn_text("Forked agent done."),
            ],
        ),
        (
            "FORKED_CHECK",
            vec![turn_text("Forked child finished without programs.")],
        ),
    ]);

    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Immediate, None);
    rig.open(json!({}));
    let root = rig.client.borrow().root.unwrap();

    // Turn 1: main runs a program to completion.
    rig.work(
        root,
        Subject::Main,
        "r-prog",
        json!({"op": "submit", "content": [{"type": "text", "text": "run program"}]}),
    );
    let prog_id = rig
        .client
        .borrow()
        .messages
        .iter()
        .find_map(|m| match m {
            Message::Family { changed, .. } => changed.iter().find_map(|w| match w.subject {
                Subject::Program { program } => Some(program),
                _ => None,
            }),
            _ => None,
        })
        .expect("main's program must appear in Family");
    let prog_frames_before = rig
        .client
        .borrow()
        .streams
        .get(&Subject::program(prog_id))
        .map(|v| v.len())
        .unwrap_or(0);
    let prog_family_before = rig
        .client
        .borrow()
        .messages
        .iter()
        .filter(|m| {
            matches!(m, Message::Family { changed, .. }
                if changed.iter().any(|w| w.subject == Subject::program(prog_id)))
        })
        .count();

    // Turn 2 (same connection): main spawns a forked agent.
    rig.work(
        root,
        Subject::Main,
        "r-fork",
        json!({"op": "submit", "content": [{"type": "text", "text": "spawn forked"}]}),
    );

    let c = rig.client.borrow();
    let prog_frames_after = c
        .streams
        .get(&Subject::program(prog_id))
        .map(|v| v.len())
        .unwrap_or(0);
    let prog_family_after = c
        .messages
        .iter()
        .filter(|m| {
            matches!(m, Message::Family { changed, .. }
                if changed.iter().any(|w| w.subject == Subject::program(prog_id)))
        })
        .count();
    assert_eq!(
        prog_frames_after, prog_frames_before,
        "forked agent must not replay parent's finished program frames"
    );
    assert_eq!(
        prog_family_after, prog_family_before,
        "forked agent must not re-add parent's finished program to Family"
    );

    // Also verify after a fresh reopen at main's latest cursor (where `attached_programs` is
    // empty), spawning a second forked agent still does not replay the parent's program.
    let main_after = *c.positions.get(&Subject::Main).unwrap();
    let existing_agents: Vec<Value> = c
        .positions
        .iter()
        .filter(|(s, _)| matches!(s, Subject::Agent { .. }))
        .map(|(s, after)| json!({"subject": s, "after": after}))
        .collect();
    drop(c);

    model.push(
        "default",
        turn_call(
            "sp2",
            "agent",
            json!({
                "action": "spawn",
                "name": "forked2",
                "task": "FORKED_CHECK_2",
                "context": "fork",
                "once": true
            }),
        ),
    );
    model.push("default", turn_text("Second fork done."));
    model.push("FORKED_CHECK_2", turn_text("Second forked child done."));

    let (rig2, _) = rig.close_and_reopen(model, AgentBinding::Immediate, None);
    rig2.open(json!({
        "conversation": root,
        "after": main_after,
        "resumeWork": existing_agents,
        "setup": setup_json(&["*"], None),
    }));
    rig2.work(
        root,
        Subject::Main,
        "r-fork-2",
        json!({"op": "submit", "content": [{"type": "text", "text": "spawn second fork"}]}),
    );
    let c2 = rig2.client.borrow();
    assert!(
        !c2.streams.contains_key(&Subject::program(prog_id)),
        "forked agent after reopen must not replay parent's finished program: {:?}",
        c2.streams.get(&Subject::program(prog_id))
    );
    assert!(
        !c2.messages.iter().any(|m| matches!(
            m,
            Message::Family { changed, .. }
                if changed.iter().any(|w| w.subject == Subject::program(prog_id))
        )),
        "forked agent after reopen must not re-add parent's finished program to Family"
    );
}

/// R5b: Reopening with `resumeWork` holding a finished program's last position and an older
/// `after` on its owner must not rediscover and replay the program from the start.
#[test]
fn resumed_finished_program_does_not_replay_when_owner_after_is_older() {
    let model = RoutedModel::new([(
        "default",
        vec![
            turn_text("First turn done."),
            turn_call(
                "p1",
                "codemode",
                json!({
                    "code": "return await tools.echo_actor({tag: 'already-seen'});",
                    "description": "Finished program"
                }),
            ),
            turn_text("Second turn done."),
        ],
    )]);

    let rig = Rig::start(Machine::new(), model.clone(), AgentBinding::Immediate, None);
    rig.open(json!({}));
    let root = rig.client.borrow().root.unwrap();

    // Turn 1: record an owner cursor strictly before the program starts.
    rig.work(
        root,
        Subject::Main,
        "r-1",
        json!({"op": "submit", "content": [{"type": "text", "text": "turn one"}]}),
    );
    let main_before_prog = *rig.client.borrow().positions.get(&Subject::Main).unwrap();

    // Turn 2: run the program to completion and save its last position.
    rig.work(
        root,
        Subject::Main,
        "r-2",
        json!({"op": "submit", "content": [{"type": "text", "text": "turn two"}]}),
    );
    let prog_id = rig
        .client
        .borrow()
        .messages
        .iter()
        .find_map(|m| match m {
            Message::Family { changed, .. } => changed.iter().find_map(|w| match w.subject {
                Subject::Program { program } => Some(program),
                _ => None,
            }),
            _ => None,
        })
        .expect("program id");
    let prog_last_pos = *rig
        .client
        .borrow()
        .positions
        .get(&Subject::program(prog_id))
        .expect("program last position");

    // Reopen with main's older cursor (before ProgramStart) and the program's final cursor.
    let (rig2, _) = rig.close_and_reopen(model, AgentBinding::Immediate, None);
    rig2.open(json!({
        "conversation": root,
        "after": main_before_prog,
        "resumeWork": [
            {"subject": {"program": prog_id}, "after": prog_last_pos}
        ],
        "setup": setup_json(&["*"], None),
    }));

    let c2 = rig2.client.borrow();
    assert!(c2.refused.is_empty(), "reopen refused: {:?}", c2.refused);
    assert!(
        !c2.streams.contains_key(&Subject::program(prog_id)),
        "finished program resumed at its last position must emit no frames again: {:?}",
        c2.streams.get(&Subject::program(prog_id))
    );
    assert!(
        !c2.messages.iter().any(|m| matches!(
            m,
            Message::Family { changed, .. }
                if changed.iter().any(|w| w.subject == Subject::program(prog_id))
        )),
        "finished program resumed at its last position must not be re-added to Family"
    );
}
