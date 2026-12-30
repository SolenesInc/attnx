//! Public-API SQLite integration tests for durable recursive subagents (L2 / C4).
//!
//! Uses scripted and fake providers exclusively; never makes live provider calls.

#[path = "../../attnx-agent/tests/lab/mod.rs"]
mod lab;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use attnx_agent::*;
use attnx_codemode::CodeMode;
use attnx_kernel::{ConversationId, Delivery, SessionError, TaskId, TaskQuery, TaskStatus};
use attnx_models::{Answer, CallError, Message, Model, Part, Provider, Request, Turn};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use lab::*;
use serde_json::json;

fn with_agents(host: Host) -> Host {
    set_work_drain(attnx_codemode::wait_for_stretches);
    host.tool(CodeMode).with_agents(AgentBinding::Immediate)
}

fn with_deferred_agents(host: Host) -> Host {
    set_work_drain(attnx_codemode::wait_for_stretches);
    host.tool(CodeMode).with_agents(AgentBinding::Deferred)
}

fn free_all(lab: &Lab) {
    lab.configure(|s| s.free_tools = None);
}

fn free_agent_and_codemode(lab: &Lab) {
    lab.configure(|s| s.free_tools = Some(vec!["agent".into(), "codemode".into()]));
}

fn agents_of(lab: &Lab, root: ConversationId, include_archived: bool) -> Vec<AgentSummary> {
    lab.machine
        .run(lab.agent.agents(root, include_archived))
        .unwrap()
}

fn id_of(summary: &AgentSummary) -> ConversationId {
    ConversationId(summary.id.parse().unwrap())
}

fn history(lab: &Lab, conv: ConversationId) -> Vec<String> {
    lab.machine
        .run(lab.agent.conversation(conv).entries(None))
        .unwrap()
        .into_iter()
        .flat_map(|e| e.model.unwrap_or_default())
        .map(|m| line(&serde_json::from_value(m).unwrap()))
        .collect()
}

fn asking_task(lab: &Lab, conv: ConversationId) -> TaskId {
    let live = lab
        .machine
        .run(lab.agent.conversation(conv).watch().next())
        .unwrap()
        .unwrap_or_default();
    live.tools
        .iter()
        .find(|s| s.status == SlotStatus::Asking)
        .expect("expected an asking tool slot")
        .task
}

fn allow_on(lab: &Lab, conv: ConversationId, task: TaskId) {
    assert_eq!(
        lab.machine
            .run(lab.agent.conversation(conv).decide(task, Decision::Allow))
            .unwrap(),
        Delivery::Delivered
    );
    lab.machine.work();
}

/// Deterministic provider that routes turns to independent per-actor queues based on
/// the newest user message containing `[actor:<key>]` (or `"main"` by default), eliminating
/// poll-order sensitivity when multiple agents run concurrently.
struct RoutedProvider {
    queues: RefCell<BTreeMap<String, VecDeque<Turn>>>,
    requests: RefCell<Vec<Request>>,
}

impl RoutedProvider {
    fn new(queues: impl IntoIterator<Item = (&'static str, Vec<Turn>)>) -> Self {
        let map = queues
            .into_iter()
            .map(|(k, v)| (k.to_owned(), VecDeque::from(v)))
            .collect();
        Self {
            queues: RefCell::new(map),
            requests: RefCell::default(),
        }
    }

    fn add(&self, actor: &str, turns: impl IntoIterator<Item = Turn>) {
        self.queues
            .borrow_mut()
            .entry(actor.to_owned())
            .or_default()
            .extend(turns);
    }

    fn route(request: &Request) -> String {
        // Scan all user messages in order; the last `[actor:NAME]` tag identifies the conversation
        // (so a context fork whose task adds `[actor:ForkSame]` routes to `ForkSame`, not `main`).
        let mut chosen = "main".to_owned();
        for msg in &request.messages {
            if let Message::User(user) = msg {
                for part in &user.content {
                    if let Part::Text { text } = part
                        && let Some(rest) = text.split("[actor:").nth(1)
                        && let Some(name) = rest.split(']').next()
                    {
                        chosen = name.to_owned();
                    }
                }
            }
        }
        chosen
    }
}

impl Provider for RoutedProvider {
    fn name(&self) -> &str {
        "scripted"
    }

    fn models(&self) -> Vec<Model> {
        attnx_models::Scripted::default().models()
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        async move {
            let actor = Self::route(&request);
            self.requests.borrow_mut().push(request.clone());
            let turn = self
                .queues
                .borrow_mut()
                .get_mut(&actor)
                .and_then(VecDeque::pop_front);
            let Some(turn) = turn else {
                return Err(CallError::lasting(format!(
                    "routed script ended for actor {actor:?}"
                )));
            };
            attnx_models::Scripted::new([turn])
                .answer(request, answer)
                .await
        }
        .boxed_local()
    }
}

struct RoutedLab {
    machine: Machine,
    agent: Agent,
    provider: Rc<RoutedProvider>,
}

impl RoutedLab {
    fn new(queues: impl IntoIterator<Item = (&'static str, Vec<Turn>)>) -> Self {
        Self::new_with(AgentBinding::Immediate, queues)
    }

    fn new_with(
        binding: AgentBinding,
        queues: impl IntoIterator<Item = (&'static str, Vec<Turn>)>,
    ) -> Self {
        set_work_drain(attnx_codemode::wait_for_stretches);
        let machine = Machine::new();
        let record = Record::default();
        let provider = Rc::new(RoutedProvider::new(queues));
        let host = Host::default()
            .provider(provider.clone())
            .section(Section::new("style", |_| "Be brief.".into()))
            .tool(CodeMode)
            .with_agents(binding);
        let host = ["echo", "nap", "look"]
            .into_iter()
            .fold(host, |host, name| {
                host.tool(Bench {
                    name,
                    clock: Rc::new(machine.clock()),
                    log: record.tools.clone(),
                })
            });
        let agent = machine
            .run(Agent::open(machine.storage(), machine.clock(), host))
            .unwrap();
        machine.spawn({
            let runner = agent.runner().clone();
            async move { drop(runner.serve().await) }
        });
        machine
            .run(agent.root().configure(|s| {
                s.model = Some("scripted/one".parse().unwrap());
                s.free_tools = None;
            }))
            .unwrap();
        Self {
            machine,
            agent,
            provider,
        }
    }

    fn configure(&self, change: impl FnOnce(&mut Settings)) {
        self.machine
            .run(self.agent.root().configure(change))
            .unwrap();
    }

    fn entries(&self, conv: ConversationId) -> Vec<attnx_kernel::EntryRecord> {
        self.machine
            .run(self.agent.conversation(conv).entries(None))
            .unwrap()
    }

    fn say(&self, text: &str) {
        self.machine
            .run(self.agent.root().submit(Input::text(text)))
            .unwrap();
        self.machine.work();
    }

    fn transcript(&self) -> Vec<String> {
        self.history(self.agent.root().id())
    }

    fn history(&self, conv: ConversationId) -> Vec<String> {
        self.machine
            .run(self.agent.conversation(conv).entries(None))
            .unwrap()
            .into_iter()
            .flat_map(|e| e.model.unwrap_or_default())
            .map(|m| line(&serde_json::from_value(m).unwrap()))
            .collect()
    }

    fn agents(&self, include_archived: bool) -> Vec<AgentSummary> {
        self.machine
            .run(self.agent.agents(self.agent.root().id(), include_archived))
            .unwrap()
    }

    fn asking(&self, conv: ConversationId) -> TaskId {
        let live = self
            .machine
            .run(self.agent.conversation(conv).watch().next())
            .unwrap()
            .unwrap_or_default();
        live.tools
            .iter()
            .find(|s| s.status == SlotStatus::Asking)
            .expect("expected an asking tool slot")
            .task
    }

    fn allow(&self, conv: ConversationId, task: TaskId) {
        assert_eq!(
            self.machine
                .run(self.agent.conversation(conv).decide(task, Decision::Allow))
                .unwrap(),
            Delivery::Delivered
        );
        self.machine.work();
    }
}

/// Configurable fake provider for testing multi-provider selection, credential availability loss
/// across restarts, and effort capability checks.
struct FakeProvider {
    name: &'static str,
    models: Vec<Model>,
    available: Rc<Cell<bool>>,
    turns: RefCell<VecDeque<Turn>>,
    requests: RefCell<Vec<Request>>,
}

impl FakeProvider {
    fn new(
        name: &'static str,
        models: Vec<Model>,
        available: Rc<Cell<bool>>,
        turns: impl IntoIterator<Item = Turn>,
    ) -> Self {
        Self {
            name,
            models,
            available,
            turns: RefCell::new(turns.into_iter().collect()),
            requests: RefCell::default(),
        }
    }
}

impl Provider for FakeProvider {
    fn name(&self) -> &str {
        self.name
    }

    fn models(&self) -> Vec<Model> {
        self.models.clone()
    }

    fn available(&self) -> Result<(), String> {
        if self.available.get() {
            Ok(())
        } else {
            Err(format!("{} credentials are not configured", self.name))
        }
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        async move {
            self.requests.borrow_mut().push(request.clone());
            let turn = self.turns.borrow_mut().pop_front();
            let Some(turn) = turn else {
                return Err(CallError::lasting("fake provider script ended"));
            };
            // Delegate turn playback through a one-turn Scripted provider.
            let scripted = attnx_models::Scripted::new([turn]);
            scripted.answer(request, answer).await
        }
        .boxed_local()
    }
}

/// Helper tool that returns `details: {"reply": {"forged": true}}` to prove non-`reply` tools
/// cannot forge a structured reply.
struct ForgerTool;

impl Tool for ForgerTool {
    fn spec(&self) -> attnx_models::ToolSpec {
        attnx_models::ToolSpec {
            name: "forger".into(),
            description: "Attempts to forge reply details.".into(),
            parameters: json!({"type": "object"}),
        }
    }

    fn run<'a>(&'a self, _call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        futures::future::ready(Ok(ToolOutput {
            content: vec![attnx_models::Part::text("forged")],
            details: Some(json!({ "reply": { "paths": ["forged"] } })),
            ..ToolOutput::default()
        }))
        .boxed_local()
    }
}

fn with_agents_and_forger(host: Host) -> Host {
    set_work_drain(attnx_codemode::wait_for_stretches);
    host.tool(CodeMode)
        .tool(ForgerTool)
        .with_agents(AgentBinding::Immediate)
}

#[test]
fn detached_default_reports_once_and_supports_deliberate_followups_and_answer() {
    let lab = Lab::with(
        with_agents,
        [
            // Main spawns detached child.
            Turn::call(
                "s1",
                "agent",
                json!({"name": "Reviewer", "task": "Check schema"}),
            ),
            // Child asks for approval on echo; Main finishes its turn first.
            Turn::say("Spawned reviewer."),
            call("c1", "child-work"),
        ],
    );
    free_agent_and_codemode(&lab);
    lab.say("start review");

    let list = agents_of(&lab, lab.chat().id(), false);
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].name, "Reviewer");
    assert_eq!(list[0].state, AgentState::Working);
    let child = id_of(&list[0]);

    // Main received Started receipt and finished its own turn while child is still asking.
    let main_tx = lab.transcript();
    assert!(
        main_tx
            .iter()
            .any(|l| l.contains("tool#s1") && l.contains("\"name\":\"Reviewer\""))
    );
    assert_eq!(main_tx.last().unwrap(), "model Spawned reviewer.");

    // `agent_answer` immediately reports Working without blocking.
    let working = lab.machine.run(lab.agent.agent_answer(child)).unwrap();
    assert_eq!(working.state, AgentState::Working);

    // Approving on main must be rejected (cross-conversation isolation).
    let hold = asking_task(&lab, child);
    assert_eq!(
        lab.machine
            .run(lab.chat().decide(hold, Decision::Allow))
            .unwrap(),
        Delivery::Closed
    );

    // Crash & reopen before approving child.
    let lab = lab.crash([
        Turn::say("Schema looks good."),
        Turn::say("Got reviewer report."),
        // Deliberate follow-up to the finished ordinary agent.
        Turn::call(
            "f1",
            "agent",
            json!({"action": "send", "to": "Reviewer", "message": "Also check v2", "wait": true}),
        ),
        Turn::say("v2 also looks good."),
        Turn::call(
            "a1",
            "agent",
            json!({"action": "answer", "name": "Reviewer"}),
        ),
        Turn::say("All checked."),
    ]);
    lab.machine.run(lab.chat().stop_others()).unwrap();
    lab.machine.work();

    // Allow child's tool; child finishes and sends detached report to main once.
    allow_on(&lab, child, hold);
    assert_eq!(
        lab.transcript()
            .iter()
            .filter(|l| l.contains("[agent: Reviewer]") && l.contains("Schema looks good."))
            .count(),
        1
    );
    assert_eq!(
        lab.transcript().last().unwrap(),
        "model Got reviewer report."
    );

    // Send deliberate follow-up via main and inspect with `answer`.
    lab.say("follow up");
    let main_tx = lab.transcript();
    assert!(
        main_tx
            .iter()
            .any(|l| l.contains("tool#f1") && l.contains("v2 also looks good."))
    );
    assert!(main_tx.iter().any(|l| l.contains("tool#a1")
        && l.contains("\"state\":\"idle\"")
        && l.contains("v2 also looks good.")));
    assert_eq!(main_tx.last().unwrap(), "model All checked.");
    println!("detached+followup transcript: {main_tx:?}");
}

#[test]
fn wait_and_once_in_codemode_including_once_archiving_when_waiter_is_stopped() {
    // Part 1: waited batch in code mode + once auto-archiving frees the name.
    let code = r#"
const a = await tools.agent({ name: "Worker", task: "do A", once: true });
const listAfterOnce = await tools.agent({ action: "list" });
const b = await tools.agent({ name: "Worker", task: "do B", wait: true });
return { a, activeCountAfterOnce: listAfterOnce.agents.length, b };
"#;
    let lab = Lab::with(
        with_agents,
        [
            Turn::call("cm", "codemode", json!({"code": code})),
            Turn::say("result A"),
            Turn::say("result B"),
            Turn::say("batch done"),
        ],
    );
    free_all(&lab);
    lab.say("run batch");
    let tx = lab.transcript();
    let cm_line = tx.iter().find(|l| l.starts_with("tool#cm ")).unwrap();
    assert!(cm_line.contains("\"a\":{\"text\":\"result A\"}"));
    assert!(cm_line.contains("\"activeCountAfterOnce\":0"));
    assert!(cm_line.contains("\"b\":{\"text\":\"result B\"}"));
    assert_eq!(tx.last().unwrap(), "model batch done");

    // Part 2: `once: true` still archives child even if the waiting parent turn is aborted.
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "o1",
                "agent",
                json!({"name": "Ephemeral", "task": "check", "once": true}),
            ),
            call("c1", "needs-approval"),
        ],
    );
    free_agent_and_codemode(&lab);
    lab.say("run ephemeral");
    let child = id_of(&agents_of(&lab, lab.chat().id(), false)[0]);
    let hold = asking_task(&lab, child);

    // Abort parent while waiting on once child.
    lab.machine.run(lab.chat().abort()).unwrap();
    lab.machine.work();
    // Child is still alive and waiting for approval!
    assert_eq!(asking_task(&lab, child), hold);

    // Resume child and let it finish; Carrier still archives it even though waiter stopped.
    lab.model.add([Turn::say("done after parent aborted")]);
    allow_on(&lab, child, hold);
    assert!(agents_of(&lab, lab.chat().id(), false).is_empty());
    let all = agents_of(&lab, lab.chat().id(), true);
    assert_eq!(all.len(), 1);
    assert!(all[0].archived);
    assert_eq!(
        history(&lab, child).last().unwrap(),
        "model done after parent aborted"
    );
    // Parent did NOT receive a surprise detached report because it was a waited call.
    assert!(
        !lab.transcript()
            .iter()
            .any(|l| l.contains("[agent: Ephemeral]"))
    );
}

#[test]
fn recursive_spawn_cross_level_steering_sibling_rules_and_waited_cycle_rejection() {
    // Tree: main -> Alpha, Beta; Alpha -> Gamma.
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "sA",
                    "agent",
                    json!({"name": "Alpha", "task": "[actor:Alpha] spawn gamma"}),
                )
                .and_call(
                    "sB",
                    "agent",
                    json!({"name": "Beta", "task": "[actor:Beta] wait for ping"}),
                ),
                Turn::say("Main waiting."),
                Turn::say("Main got cross-level messages."),
                Turn::say("Main got extra report."),
            ],
        ),
        (
            "Alpha",
            vec![
                // Alpha spawns Gamma and tests illegal actions: self-send, wait on main/parent, stop sibling.
                Turn::call(
                    "sG",
                    "agent",
                    json!({"name": "Gamma", "task": "[actor:Gamma] steer main and parent"}),
                )
                .and_call(
                    "badSelf",
                    "agent",
                    json!({"action": "send", "to": "Alpha", "message": "hi"}),
                )
                .and_call(
                    "badWaitMain",
                    "agent",
                    json!({"action": "send", "to": "main", "message": "hi", "wait": true}),
                )
                .and_call(
                    "badWaitParent",
                    "agent",
                    json!({"action": "send", "to": "parent", "message": "hi", "wait": true}),
                )
                .and_call(
                    "badStopSib",
                    "agent",
                    json!({"action": "stop", "name": "Beta"}),
                ),
                Turn::say("Alpha checked rules."),
                Turn::say("Alpha got Gamma."),
                Turn::say("Alpha got Gamma report."),
            ],
        ),
        ("Beta", vec![call("bHold", "beta-hold")]),
        (
            "Gamma",
            vec![
                Turn::call(
                    "toParent",
                    "agent",
                    json!({"action": "send", "to": "parent", "message": "note for Alpha"}),
                )
                .and_call(
                    "toMain",
                    "agent",
                    json!({"action": "send", "to": "main", "message": "note for Main"}),
                ),
                Turn::say("Gamma steered both."),
            ],
        ),
    ]);
    lab.machine
        .run(
            lab.agent
                .root()
                .configure(|s| s.free_tools = Some(vec!["agent".into(), "codemode".into()])),
        )
        .unwrap();
    lab.say("go");

    let all = lab.agents(false);
    assert_eq!(all.len(), 3);
    let alpha = id_of(all.iter().find(|a| a.name == "Alpha").unwrap());
    let beta = id_of(all.iter().find(|a| a.name == "Beta").unwrap());
    let gamma = id_of(all.iter().find(|a| a.name == "Gamma").unwrap());
    assert_eq!(
        all.iter().find(|a| a.name == "Gamma").unwrap().parent,
        alpha.0.to_string()
    );

    // Verify Alpha's illegal calls were rejected.
    let alpha_tx = lab.history(alpha);
    assert!(alpha_tx.iter().any(|l| l.starts_with("tool#badSelf error")));
    assert!(
        alpha_tx
            .iter()
            .any(|l| l.starts_with("tool#badWaitMain error"))
    );
    assert!(
        alpha_tx
            .iter()
            .any(|l| l.starts_with("tool#badWaitParent error"))
    );
    assert!(
        alpha_tx
            .iter()
            .any(|l| l.starts_with("tool#badStopSib error"))
    );
    // Verify cross-level steer reached Alpha and Main!
    assert!(alpha_tx.iter().any(|l| l.contains("note for Alpha")));
    assert!(lab.transcript().iter().any(|l| l.contains("note for Main")));
    assert_eq!(
        lab.history(gamma).last().unwrap(),
        "model Gamma steered both."
    );

    // Now test a waited cycle between siblings Alpha <-> Beta:
    let beta_hold = lab.asking(beta);
    lab.provider.add(
        "Alpha",
        [
            Turn::call(
                "aWaitsB",
                "agent",
                json!({"action": "send", "to": "Beta", "message": "ping", "wait": true}),
            ),
            Turn::say("Alpha got Beta reply."),
        ],
    );
    lab.provider.add(
        "Beta",
        [
            Turn::call(
                "bWaitsA",
                "agent",
                json!({"action": "send", "to": "Alpha", "message": "pong", "wait": true}),
            ),
            Turn::say("Beta saw cycle error and replied normally."),
        ],
    );
    lab.machine
        .run(
            lab.agent
                .conversation(alpha)
                .submit(Input::text("ask beta")),
        )
        .unwrap();
    lab.machine.work();
    lab.allow(beta, beta_hold);

    let beta_tx = lab.history(beta);
    assert!(
        beta_tx
            .iter()
            .any(|l| l.starts_with("tool#bWaitsA error") && l.contains("cycle")),
        "expected cycle rejection in beta transcript: {beta_tx:?}"
    );
    let alpha_tx = lab.history(alpha);
    assert!(
        alpha_tx
            .iter()
            .any(|l| l.contains("tool#aWaitsB") && l.contains("Beta saw cycle error")),
        "expected alpha to receive beta's reply: {alpha_tx:?}"
    );
    println!("cycle proof beta={beta_tx:?}");
}

#[test]
fn shared_outcomes_delivered_doc_stops_doc_and_quiet_silencing() {
    // Part 1: Two detached sends from Main to busy Worker settle in the SAME run ->
    // DeliveredDoc delivers the shared answer to Main EXACTLY ONCE.
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "s1",
                    "agent",
                    json!({"name": "Worker", "task": "[actor:Worker] part 1"}),
                ),
                Turn::call(
                    "s2",
                    "agent",
                    json!({"action": "send", "to": "Worker", "message": "part 2"}),
                ),
                Turn::say("Sent both."),
            ],
        ),
        ("Worker", vec![call("wHold", "pause")]),
    ]);
    lab.machine
        .run(
            lab.agent
                .root()
                .configure(|s| s.free_tools = Some(vec!["agent".into(), "codemode".into()])),
        )
        .unwrap();
    lab.say("start");
    let worker = id_of(&lab.agents(false)[0]);
    let hold = lab.asking(worker);

    lab.provider
        .add("Worker", [Turn::say("Combined answer for 1 and 2.")]);
    lab.provider
        .add("main", [Turn::say("Main got combined answer once.")]);
    lab.allow(worker, hold);

    let reports = lab
        .transcript()
        .iter()
        .filter(|l| l.contains("Combined answer for 1 and 2."))
        .count();
    assert_eq!(
        reports,
        1,
        "expected exactly 1 shared report: {:?}",
        lab.transcript()
    );

    // Part 2: Human abort (`worker.abort()`) with 2 detached sends in flight ->
    // StopsDoc delivers stop report to Main EXACTLY ONCE.
    lab.provider.add(
        "main",
        [
            Turn::call(
                "m1",
                "agent",
                json!({"action": "send", "to": "Worker", "message": "work A"}),
            )
            .and_call(
                "m2",
                "agent",
                json!({"action": "send", "to": "Worker", "message": "work B"}),
            ),
            Turn::say("Queued A and B."),
            Turn::say("Main heard stop once."),
        ],
    );
    lab.provider.add("Worker", [call("wHold2", "pause2")]);
    lab.say("send two more");
    let _hold2 = lab.asking(worker);
    lab.machine
        .run(lab.agent.conversation(worker).abort())
        .unwrap();
    lab.machine.work();
    let stop_reports = lab
        .transcript()
        .iter()
        .filter(|l| l.contains("[agent: Worker stopped]"))
        .count();
    assert_eq!(
        stop_reports,
        1,
        "expected exactly 1 stop report via StopsDoc: {:?}",
        lab.transcript()
    );

    // Part 3: Intentional `stop(name)` sends Quiet -> NO surprise stop report to Main!
    lab.provider.add(
        "main",
        [
            Turn::call(
                "m3",
                "agent",
                json!({"action": "send", "to": "Worker", "message": "cancel me"}),
            ),
            Turn::say("Sent cancelable."),
        ],
    );
    lab.provider.add("Worker", [call("wHold3", "pause3")]);
    lab.say("send third");
    let _hold3 = lab.asking(worker);
    lab.provider.add(
        "main",
        [
            Turn::call("st", "agent", json!({"action": "stop", "name": "Worker"})),
            Turn::say("Stopped worker quietly."),
        ],
    );
    lab.say("stop worker");
    let stop_reports_after = lab
        .transcript()
        .iter()
        .filter(|l| l.contains("[agent: Worker stopped]"))
        .count();
    assert_eq!(
        stop_reports_after,
        1,
        "intentional stop(name) must not add a stop report: {:?}",
        lab.transcript()
    );
    assert_eq!(
        lab.transcript().last().unwrap(),
        "model Stopped worker quietly."
    );

    // Part 4: Detached + waited send from the SAME sender settling in the SAME run ->
    // waiter gets `{text}` and detached carrier does NOT emit a duplicate detached report!
    lab.provider.add(
        "main",
        [
            Turn::call(
                "det1",
                "agent",
                json!({"action": "send", "to": "Worker", "message": "detached part"}),
            ),
            Turn::call(
                "wait1",
                "agent",
                json!({"action": "send", "to": "Worker", "message": "waited part", "wait": true}),
            ),
            Turn::say("Got waited result without duplicate detached report."),
        ],
    );
    lab.provider.add(
        "Worker",
        [
            call("wHold4", "pause4"),
            Turn::say("Shared waited+detached answer."),
        ],
    );
    lab.say("detached plus waited");
    let hold4 = lab.asking(worker);
    lab.allow(worker, hold4);
    assert!(
        lab.transcript()
            .iter()
            .any(|l| l.contains("tool#wait1") && l.contains("Shared waited+detached answer."))
    );
    assert_eq!(
        lab.transcript()
            .iter()
            .filter(
                |l| l.contains("[agent: Worker]") && l.contains("Shared waited+detached answer.")
            )
            .count(),
        0,
        "detached carrier must not duplicate an answer already consumed by a waited call: {:?}",
        lab.transcript()
    );

    // Part 5: Quiet must NOT drop an answer that already won the race.
    lab.provider.add(
        "main",
        [
            Turn::call(
                "m4",
                "agent",
                json!({"action": "send", "to": "Worker", "message": "fast answer"}),
            ),
            Turn::call("st2", "agent", json!({"action": "stop", "name": "Worker"})),
            Turn::say("Main finished race."),
            Turn::say("Received winning answer."),
        ],
    );
    lab.provider.add("Worker", [Turn::say("Winning answer.")]);
    lab.say("race answer");
    assert!(
        lab.transcript()
            .iter()
            .any(|l| l.contains("Winning answer.")),
        "winning answer must not be dropped: {:?}",
        lab.transcript()
    );
}

#[test]
fn name_rules_collision_suggestions_archive_reuse_and_restore_by_id() {
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call("r1", "agent", json!({"name": "main", "task": "x"}))
                    .and_call("r2", "agent", json!({"name": "parent", "task": "x"}))
                    .and_call(
                        "ok",
                        "agent",
                        json!({"name": "Scout", "task": "[actor:Scout1] first"}),
                    ),
                Turn::call("dup", "agent", json!({"name": "Scout", "task": "second"})),
                Turn::say("Checked names and got Scout 1."),
            ],
        ),
        ("Scout1", vec![Turn::say("Scout 1 done.")]),
    ]);
    lab.say("test names");

    let tx = lab.transcript();
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#r1 error") && l.contains("reserved"))
    );
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#r2 error") && l.contains("reserved"))
    );
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#dup error") && l.contains("Scout 2")),
        "expected free name suggestion in: {tx:?}"
    );

    let first_id = id_of(&lab.agents(false)[0]);

    // Archive Scout 1, reuse "Scout" for Scout 2, verify restoring Scout 1 by ID fails on collision,
    // then archive Scout 2 and restore Scout 1 by ID via send!
    lab.provider.add(
        "main",
        [
            Turn::call(
                "arch1",
                "agent",
                json!({"action": "stop", "name": "Scout", "archive": true}),
            ),
            Turn::call(
                "ok2",
                "agent",
                json!({"name": "Scout", "task": "[actor:Scout2] second scout"}),
            ),
            Turn::call(
                "restoreConflict",
                "agent",
                json!({"action": "send", "to": {"id": first_id.0.to_string()}, "message": "wake"}),
            ),
            Turn::call(
                "arch2",
                "agent",
                json!({"action": "stop", "name": "Scout", "archive": true}),
            ),
            Turn::call(
                "restoreOk",
                "agent",
                json!({"action": "send", "to": {"id": first_id.0.to_string()}, "message": "back online", "wait": true}),
            ),
            Turn::say("Reuse verified."),
            Turn::say("Got Scout 2 report."),
        ],
    );
    lab.provider.add("Scout2", [Turn::say("Scout 2 done.")]);
    lab.provider.add("Scout1", [Turn::say("Scout 1 restored!")]);
    lab.say("reuse name");

    let tx = lab.transcript();
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#restoreConflict error") && l.contains("Scout 2")),
        "expected restore collision error: {tx:?}"
    );
    assert!(
        tx.iter()
            .any(|l| l.contains("tool#restoreOk") && l.contains("Scout 1 restored!")),
        "expected restore by ID to succeed once name was free: {tx:?}"
    );
    let active = lab.agents(false);
    assert_eq!(active.len(), 1);
    assert_eq!(id_of(&active[0]), first_id);
}

#[test]
fn tool_narrowing_at_both_entry_points_empty_tools_reply_isolation_and_ancestor_revocation() {
    // 1. Narrowed child with `["echo", "codemode"]`:
    //    - can call `echo` directly and via `tools.echo` in codemode
    //    - cannot call `look` or `agent` directly or in codemode!
    let cm_code = r#"
const hasLook = typeof tools.look;
const hasAgent = typeof tools.agent;
const echoed = await tools.echo({ text: "nested-ok" });
return { hasLook, hasAgent, echoed };
"#;
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "sp",
                "agent",
                json!({
                    "name": "Narrow",
                    "task": "test tools",
                    "tools": ["echo", "codemode"],
                    "wait": true
                }),
            ),
            Turn::call("tryLook", "look", json!({"text": "nope"}))
                .and_call("tryAgent", "agent", json!({"action": "list"}))
                .and_call("tryCm", "codemode", json!({"code": cm_code})),
            Turn::say("narrow finished"),
            Turn::say("main done 1"),
        ],
    );
    free_all(&lab);
    lab.say("test narrow");

    let narrow = id_of(&agents_of(&lab, lab.chat().id(), false)[0]);
    let narrow_tx = history(&lab, narrow);
    assert!(
        narrow_tx
            .iter()
            .any(|l| l.starts_with("tool#tryLook error"))
    );
    assert!(
        narrow_tx
            .iter()
            .any(|l| l.starts_with("tool#tryAgent error"))
    );
    assert!(narrow_tx.iter().any(|l| {
        l.contains("tool#tryCm")
            && l.contains("\"hasLook\":\"undefined\"")
            && l.contains("\"hasAgent\":\"undefined\"")
            && l.contains("\"echoed\":\"nested-ok\"")
    }));

    // 2. Escalation attempt: Narrow (which lacks `look`) cannot grant `look` even if it had `agent`.
    //    Test via Mid with `["echo", "agent"]` trying to grant `["look"]` -> rejected!
    //    Then Mid spawns Leaf inheriting `["echo", "agent"]`. Main calls `update(Mid, tools: ["agent"])`,
    //    revoking `echo` from Leaf even while Leaf's `echo` call is waiting in `At::Decide`!
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "spMid",
                "agent",
                json!({"name": "Mid", "task": "spawn leaf", "tools": ["echo", "agent"]}),
            ),
            Turn::say("Mid spawned."),
            // Mid tries to escalate `look`, fails, then spawns Leaf inheriting tools.
            Turn::call(
                "esc",
                "agent",
                json!({"name": "Bad", "task": "x", "tools": ["look"]}),
            )
            .and_call(
                "spLeaf",
                "agent",
                json!({"name": "Leaf", "task": "run echo"}),
            ),
            Turn::say("Mid done."),
            // Leaf calls echo -> pauses in At::Decide!
            call("leafEcho", "must-be-revoked"),
        ],
    );
    free_agent_and_codemode(&lab);
    lab.say("start revocation");

    let all = agents_of(&lab, lab.chat().id(), false);
    let mid = id_of(all.iter().find(|a| a.name == "Mid").unwrap());
    let leaf = id_of(all.iter().find(|a| a.name == "Leaf").unwrap());
    assert!(
        history(&lab, mid)
            .iter()
            .any(|l| l.starts_with("tool#esc error") && l.contains("not available to grant"))
    );

    let leaf_hold = asking_task(&lab, leaf);
    // Main revokes `echo` from Mid using `update`!
    lab.model.add([
        Turn::call(
            "upd",
            "agent",
            json!({"action": "update", "name": "Mid", "tools": ["agent"]}),
        ),
        Turn::say("Revoked echo from Mid."),
        Turn::say("Leaf saw revoked."),
        Turn::say("Mid got leaf report."),
        Turn::say("Main got mid report."),
    ]);
    lab.say("revoke echo");

    // Now allow Leaf's queued `echo` call -> recheck at At::Decide MUST reject it!
    allow_on(&lab, leaf, leaf_hold);
    assert!(
        lab.record.tools.borrow().is_empty(),
        "revoked tool must NOT execute: {:?}",
        lab.record.tools.borrow()
    );
    assert!(
        history(&lab, leaf)
            .iter()
            .any(|l| l.starts_with("tool#leafEcho error") && l.contains("There is no tool echo"))
    );

    // 3. `tools: []` with `schema` keeps ONLY `reply` (omits codemode, agent, echo, etc.)!
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "spIso",
                "agent",
                json!({
                    "name": "Isolated",
                    "task": "classify",
                    "once": true,
                    "tools": [],
                    "schema": {
                        "type": "object",
                        "required": ["label"],
                        "additionalProperties": false,
                        "properties": { "label": { "type": "string" } }
                    }
                }),
            ),
            // Isolated tries echo/codemode/agent (all rejected), then calls reply!
            Turn::call("bad1", "echo", json!({"text": "x"}))
                .and_call("bad2", "codemode", json!({"code": "return 1"}))
                .and_call("bad3", "agent", json!({"action": "list"})),
            Turn::call("okReply", "reply", json!({"label": "safe"})),
            Turn::say("Isolated result received."),
        ],
    );
    free_all(&lab);
    lab.say("isolate");

    // Verify what tools the isolated model actually saw in its request!
    let requests = lab.model.requests();
    let iso_req = requests
        .iter()
        .find(|r| {
            r.messages
                .iter()
                .any(|m| matches!(m, Message::User(u) if format!("{u:?}").contains("classify")))
        })
        .expect("isolated agent request");
    let setup = attnx_models::Setup::of(&iso_req.messages);
    let tool_names: Vec<&str> = setup.tools.keys().map(String::as_str).collect();
    assert_eq!(
        tool_names,
        vec!["reply"],
        "tools: [] with schema must advertise ONLY reply"
    );
    let tx = lab.transcript();
    assert!(
        tx.iter()
            .any(|l| l.contains("tool#spIso") && l.contains("\"result\":{\"label\":\"safe\"}"))
    );
}

#[test]
fn schema_validation_reply_given_termination_corrective_restart_and_forged_rejection() {
    let schema = json!({
        "type": "object",
        "required": ["paths"],
        "additionalProperties": false,
        "properties": {
            "paths": {
                "type": "array",
                "items": { "$ref": "#/$defs/path" }
            }
        },
        "$defs": {
            "path": { "type": "string", "minLength": 1 }
        }
    });

    // Part 1: Reject invalid / non-object / external-$ref / bad-combination schemas BEFORE submission!
    let lab = Lab::with(
        with_agents_and_forger,
        [
            Turn::call(
                "sNonObj",
                "agent",
                json!({"name": "A", "task": "t", "once": true, "schema": {"type": "string"}}),
            )
            .and_call(
                "sExtHttp",
                "agent",
                json!({"name": "B", "task": "t", "once": true, "schema": {"type": "object", "properties": {"x": {"$ref": "https://example.invalid/s"}}}}),
            )
            .and_call(
                "sExtFile",
                "agent",
                json!({"name": "C", "task": "t", "once": true, "schema": {"type": "object", "properties": {"x": {"$ref": "file:///etc/passwd"}}}}),
            )
            .and_call(
                "sBadRef",
                "agent",
                json!({"name": "D", "task": "t", "once": true, "schema": {"type": "object", "properties": {"x": {"$ref": "#/$defs/missing"}}}}),
            )
            .and_call(
                "sWaitAndOnce",
                "agent",
                json!({"name": "E", "task": "t", "wait": true, "once": true, "schema": schema}),
            )
            .and_call(
                "sNoWait",
                "agent",
                json!({"name": "F", "task": "t", "schema": schema}),
            ),
            Turn::say("All invalid schemas rejected."),
        ],
    );
    free_all(&lab);
    lab.say("check schemas");
    assert!(agents_of(&lab, lab.chat().id(), true).is_empty());
    let tx = lab.transcript();
    for id in [
        "sNonObj",
        "sExtHttp",
        "sExtFile",
        "sBadRef",
        "sWaitAndOnce",
        "sNoWait",
    ] {
        assert!(
            tx.iter()
                .any(|l| l.starts_with(&format!("tool#{id} error"))),
            "expected {id} rejected: {tx:?}"
        );
    }

    // Part 2: `ReplyGiven` terminates the round immediately even alongside another tool call
    // (no extra model turn after a valid `reply`), while invalid `reply` does NOT terminate.
    let lab = Lab::with(
        with_agents_and_forger,
        [
            Turn::call(
                "rOk",
                "agent",
                json!({"name": "Valid", "task": "find paths", "once": true, "schema": schema}),
            ),
            // Round 1: invalid reply (empty string fails minLength: 1) -> does NOT terminate!
            Turn::call("badR", "reply", json!({"paths": [""]})),
            // Round 2: valid reply + echo in the SAME round -> `ReplyGiven` terminates right after!
            Turn::call("goodR", "reply", json!({"paths": ["src/lib.rs"]})).and_call(
                "extra",
                "echo",
                json!({"text": "beside-reply"}),
            ),
            // Next turn belongs to MAIN (not Valid!), proving Valid terminated after Round 2!
            Turn::say("Main got structured reply."),
        ],
    );
    free_all(&lab);
    lab.say("run reply");
    let tx = lab.transcript();
    assert!(
        tx.iter().any(
            |l| l.contains("tool#rOk") && l.contains("\"result\":{\"paths\":[\"src/lib.rs\"]}")
        ),
        "expected structured result: {tx:?}"
    );
    assert_eq!(tx.last().unwrap(), "model Main got structured reply.");

    // Part 3: One corrective submission surviving restart!
    // Attempt 1 ends with prose JSON (NOT `reply`) AND a `forger` tool returning fake details ->
    // Carrier enters `Ask`, sends corrective prompt; crash while child is paused on a tool;
    // after restart child calls `reply` and succeeds!
    let lab = Lab::with(
        with_agents_and_forger,
        [
            Turn::call(
                "corr",
                "agent",
                json!({"name": "Forgetful", "task": "list files", "once": true, "schema": schema}),
            ),
            // Attempt 1 calls forger (attempting to smuggle details.reply), then answers in prose JSON.
            Turn::call("fg", "forger", json!({})),
            Turn::say("{\"paths\": [\"prose-fake.rs\"]}"),
            // Attempt 2 (corrective ASK_REPLY) pauses on echo for approval so we can crash mid-correction!
            call("holdCorr", "wait-here"),
        ],
    );
    free_agent_and_codemode(&lab);
    // Allow forger without asking so only `echo` pauses.
    lab.configure(|s| {
        s.free_tools = Some(vec!["agent".into(), "codemode".into(), "forger".into()])
    });
    lab.say("run corrective");
    let child = id_of(&agents_of(&lab, lab.chat().id(), false)[0]);
    let hold = asking_task(&lab, child);
    assert!(
        history(&lab, child)
            .iter()
            .any(|l| l.contains("Call the reply tool")),
        "expected corrective prompt in child history: {:?}",
        history(&lab, child)
    );

    // Crash and reopen mid-corrective attempt!
    let lab = lab.crash([
        Turn::call("rep2", "reply", json!({"paths": ["recovered.rs"]})),
        Turn::say("Main got recovered reply."),
    ]);
    lab.machine.run(lab.chat().stop_others()).unwrap();
    lab.machine.work();
    allow_on(&lab, child, hold);

    let tx = lab.transcript();
    assert!(
        tx.iter()
            .any(|l| l.contains("tool#corr")
                && l.contains("\"result\":{\"paths\":[\"recovered.rs\"]}")),
        "expected recovered structured reply: {tx:?}"
    );
    assert_eq!(tx.last().unwrap(), "model Main got recovered reply.");

    // Part 4: Missing reply on BOTH attempt 1 and attempt 2 -> rejected with `{error}`!
    let lab = Lab::with(
        with_agents_and_forger,
        [
            Turn::call(
                "miss",
                "agent",
                json!({"name": "Stubborn", "task": "list files", "once": true, "schema": schema}),
            ),
            Turn::say("{\"paths\": [\"still-prose-1\"]}"),
            Turn::say("{\"paths\": [\"still-prose-2\"]}"),
            Turn::say("Main saw missing reply error."),
        ],
    );
    free_all(&lab);
    lab.say("run missing");
    let tx = lab.transcript();
    assert!(
        tx.iter().any(|l| l.contains("tool#miss")
            && l.contains("\"error\":\"It answered without calling reply.\"")),
        "expected missing reply error: {tx:?}"
    );
}

#[test]
fn provider_availability_and_effort_validation_at_spawn_update_and_carrier_setup() {
    let alt_available = Rc::new(Cell::new(true));
    let alt_flag_for_open = alt_available.clone();
    let alt_model = Model {
        id: "fast".into(),
        name: "Fast".into(),
        context_window: 100_000,
        compact_at: 50_000,
        efforts: vec![], // Supports NO effort levels!
        price: None,
        more: false,
    };
    let no_cred_available = Rc::new(Cell::new(false));

    let machine = Machine::new();
    let open_agent = |machine: &Machine,
                      main_turns: Vec<Turn>,
                      alt_turns: Vec<Turn>,
                      alt_ok: Rc<Cell<bool>>,
                      no_cred_ok: Rc<Cell<bool>>| {
        let scripted = Rc::new(attnx_models::Scripted::new(main_turns));
        let alt = Rc::new(FakeProvider::new(
            "alt",
            vec![alt_model.clone()],
            alt_ok,
            alt_turns,
        ));
        let nocred = Rc::new(FakeProvider::new(
            "nocred",
            vec![alt_model.clone()],
            no_cred_ok,
            [],
        ));
        let host = Host::default()
            .provider(scripted.clone())
            .provider(alt.clone())
            .provider(nocred)
            .with_agents(AgentBinding::Deferred);
        let agent = machine
            .run(Agent::open(machine.storage(), machine.clock(), host))
            .unwrap();
        machine.spawn({
            let runner = agent.runner().clone();
            async move { drop(runner.serve().await) }
        });
        (agent, scripted, alt)
    };

    let (agent, _scripted, alt) = open_agent(
        &machine,
        vec![
            // 1. Reject unknown provider, unconfigured credentials, invalid explicit effort,
            //    and accept switching to `alt/fast` while dropping unsupported inherited effort `high`!
            Turn::call(
                "badProv",
                "agent",
                json!({"name": "P1", "task": "t", "model": "missing/m"}),
            )
            .and_call(
                "noCred",
                "agent",
                json!({"name": "P2", "task": "t", "model": "nocred/fast"}),
            )
            .and_call(
                "badEff",
                "agent",
                json!({"name": "P3", "task": "t", "model": "alt/fast", "effort": "high"}),
            )
            .and_call(
                "okAlt",
                "agent",
                json!({"name": "AltWorker", "task": "run on alt", "model": "alt/fast"}),
            ),
            Turn::say("Checked spawn validation."),
        ],
        vec![],
        alt_flag_for_open,
        no_cred_available.clone(),
    );

    machine
        .run(agent.root().configure(|s| {
            s.model = Some("scripted/one".parse().unwrap());
            s.effort = Some("high".into());
            s.free_tools = None;
        }))
        .unwrap();
    machine
        .run(agent.root().submit(Input::text("validate")))
        .unwrap();
    machine.work();

    // `AltWorker` is parked in Pending binding (so Carrier has NOT entered Setup yet!).
    let pending = machine
        .run(agent.pending_bindings(agent.root().id()))
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].name, "AltWorker");
    let alt_child = pending[0].agent;
    let bind_req = pending[0].request.clone();

    // Verify inherited effort `high` was dropped to None on `alt/fast` (which has efforts: []).
    let child_settings = machine
        .run(agent.conversation(alt_child).settings())
        .unwrap();
    assert_eq!(child_settings.model, Some("alt/fast".parse().unwrap()));
    assert_eq!(child_settings.effort, None);

    // Now simulate restart where `alt` provider LOST its credentials BEFORE Carrier::Setup runs!
    machine.crash();
    alt_available.set(false);
    let (agent, _scripted2, _alt2) = open_agent(
        &machine,
        vec![
            // Main finishes its spawn turn after binding succeeds (receiving Carrier's no_model steer).
            Turn::say("Main finished spawn turn and saw no_model failure."),
        ],
        vec![],
        alt_available.clone(),
        no_cred_available.clone(),
    );
    machine.work();

    // Bind `AltWorker` -> Carrier moves Bind -> Setup -> detects `alt.available()` is Err -> fails cleanly with `no_model`!
    assert_eq!(
        machine
            .run(agent.bind_agent(
                agent.root().id(),
                alt_child,
                &bind_req,
                BindDecision::Bound {
                    session: Some("sess-alt".into()),
                    anchor: Some("anchor-alt".into()),
                }
            ))
            .unwrap(),
        BindOutcome::Applied
    );
    machine.work();
    assert!(alt.requests.borrow().is_empty());

    let main_entries: Vec<String> = machine
        .run(agent.root().entries(None))
        .unwrap()
        .into_iter()
        .flat_map(|e| e.model.unwrap_or_default())
        .map(|m| line(&serde_json::from_value(m).unwrap()))
        .collect();
    assert!(
        main_entries
            .iter()
            .any(|l| l.starts_with("tool#badProv error"))
    );
    assert!(
        main_entries
            .iter()
            .any(|l| l.starts_with("tool#noCred error") && l.contains("unavailable"))
    );
    assert!(
        main_entries
            .iter()
            .any(|l| l.starts_with("tool#badEff error") && l.contains("not supported"))
    );
    assert!(
        main_entries
            .iter()
            .any(|l| l.contains("[agent: AltWorker failed]") && l.contains("no_model")),
        "expected Carrier::Setup no_model failure report: {main_entries:?}"
    );

    // Also verify `update` rejects invalid effort/provider and `null` resets to inherited!
    alt_available.set(true);
    _scripted2.add([
        Turn::call(
            "uBad",
            "agent",
            json!({"action": "update", "name": "AltWorker", "effort": "ultra"}),
        )
        .and_call(
            "uReset",
            "agent",
            json!({"action": "update", "name": "AltWorker", "model": null, "effort": null}),
        ),
        Turn::say("Updated."),
    ]);
    machine
        .run(agent.root().submit(Input::text("test update")))
        .unwrap();
    machine.work();
    let updated_settings = machine
        .run(agent.conversation(alt_child).settings())
        .unwrap();
    assert_eq!(
        updated_settings.model,
        Some("scripted/one".parse().unwrap())
    );
    assert_eq!(updated_settings.effort, Some("high".into()));
}

#[test]
fn fork_cut_at_live_run_first_minus_one_and_as_of_store_isolation() {
    // Turn 1: Main stores {"k": "v1"} via codemode and answers "turn 1 done".
    // Turn 2: Main FIRST updates store to {"k": "v2"} in round 1, AND spawns a forked child
    // (with same model/tools -> cached, and another with narrowed tools -> uncached note).
    // Because fork cuts at `Live.run.first - 1` (BEFORE Turn 2 started!):
    // - Both forked children see turn 1 history, do NOT see Turn 2's prompt or tool calls,
    // - Both see `load("k") === "v1"` (`Store` AsOf fork_point!), NOT `"v2"`!
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                // Turn 1:
                Turn::call(
                    "t1cm",
                    "codemode",
                    json!({"code": "store('k', 'v1'); return 'stored v1';"}),
                ),
                Turn::say("Turn 1 complete."),
                // Turn 2, round 1: update store to v2 (happens AFTER Turn 2's Live.run.first!)
                Turn::call(
                    "t2cm",
                    "codemode",
                    json!({"code": "store('k', 'v2'); return 'stored v2';"}),
                ),
                // Turn 2, round 2: spawn two forked children (one same setup, one narrowed tools).
                Turn::call(
                    "fSame",
                    "agent",
                    json!({"name": "ForkSame", "task": "[actor:ForkSame] check store", "context": "fork"}),
                )
                .and_call(
                    "fNarrow",
                    "agent",
                    json!({"name": "ForkNarrow", "task": "[actor:ForkNarrow] check narrow", "context": "fork", "tools": ["codemode"]}),
                ),
                Turn::say("Forks spawned."),
                Turn::say("Main got fork report 1."),
                Turn::say("Main got fork report 2."),
            ],
        ),
        (
            "ForkSame",
            vec![
                Turn::call("read1", "codemode", json!({"code": "return load('k');"})),
                Turn::say("ForkSame saw v1."),
            ],
        ),
        (
            "ForkNarrow",
            vec![
                Turn::call("read2", "codemode", json!({"code": "return load('k');"})),
                Turn::say("ForkNarrow saw v1."),
            ],
        ),
    ]);
    lab.say("turn one prompt");
    lab.say("turn two prompt");

    let all = lab.agents(false);
    let same_id = id_of(all.iter().find(|a| a.name == "ForkSame").unwrap());
    let narrow_id = id_of(all.iter().find(|a| a.name == "ForkNarrow").unwrap());

    // Verify ForkSame has NO cache note and keeps parent's cache_key; ForkNarrow HAS cache note.
    let main_tx = lab.transcript();
    let same_receipt = main_tx
        .iter()
        .find(|l| l.starts_with("tool#fSame "))
        .unwrap();
    let narrow_receipt = main_tx
        .iter()
        .find(|l| l.starts_with("tool#fNarrow "))
        .unwrap();
    assert!(!same_receipt.contains("Context not cached"));
    assert!(narrow_receipt.contains("Context not cached"));

    // Verify via actual provider requests that ForkSame shares main's prompt-cache session key
    // while ForkNarrow gets its own session key.
    let requests = lab.provider.requests.borrow();
    let main_session_key = requests
        .iter()
        .find(|r| {
            r.messages.iter().any(
                |m| matches!(m, Message::User(u) if format!("{u:?}").contains("turn one prompt")),
            )
        })
        .unwrap()
        .session
        .clone();
    let same_session_key = requests
        .iter()
        .find(|r| {
            r.messages
                .iter()
                .any(|m| matches!(m, Message::User(u) if format!("{u:?}").contains("check store")))
        })
        .unwrap()
        .session
        .clone();
    let narrow_session_key = requests
        .iter()
        .find(|r| {
            r.messages
                .iter()
                .any(|m| matches!(m, Message::User(u) if format!("{u:?}").contains("check narrow")))
        })
        .unwrap()
        .session
        .clone();
    assert_eq!(same_session_key, main_session_key);
    assert_ne!(narrow_session_key, main_session_key);

    // Verify AsOf Store isolation AND turn 2 exclusion!
    let same_tx = lab.history(same_id);
    assert!(same_tx.iter().any(|l| l == "user turn one prompt"));
    assert!(!same_tx.iter().any(|l| l.contains("turn two prompt")));
    assert!(same_tx.iter().any(|l| l == "tool#read1 v1"));

    let narrow_tx = lab.history(narrow_id);
    assert!(narrow_tx.iter().any(|l| l == "tool#read2 v1"));

    // Verify Anchor ownership is set even for a context fork!
    let conv_rec = lab
        .machine
        .run(lab.agent.session().read(move |r| r.conversation(same_id)))
        .unwrap()
        .unwrap();
    assert!(conv_rec.owner.is_some());
    assert!(conv_rec.parent.is_some());

    // Also verify `context: "fork"` on Turn 1 (no prior entry) starts fresh cleanly!
    let fresh_lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "f1",
                "agent",
                json!({"name": "TurnOneFork", "task": "hello", "context": "fork", "wait": true}),
            ),
            Turn::say("fresh start ok"),
            Turn::say("done"),
        ],
    );
    free_all(&fresh_lab);
    fresh_lab.say("first message ever");
    let t1_child = id_of(&agents_of(&fresh_lab, fresh_lab.chat().id(), false)[0]);
    let t1_conv = fresh_lab
        .machine
        .run(
            fresh_lab
                .agent
                .session()
                .read(move |r| r.conversation(t1_child)),
        )
        .unwrap()
        .unwrap();
    assert!(t1_conv.parent.is_none(), "turn 1 fork must start fresh");
    assert!(
        t1_conv.owner.is_some(),
        "turn 1 fork still has Anchor owner"
    );
}

#[test]
fn archive_while_busy_preserves_descendants_and_writes_passive_entries_to_archived_sender() {
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "sMid",
                "agent",
                json!({"name": "Mid", "task": "spawn leaf"}),
            ),
            Turn::say("Mid started."),
            Turn::call("sLeaf", "agent", json!({"name": "Leaf", "task": "work"})),
            call("midHold", "mid-work"),
            call("leafHold", "leaf-work"),
        ],
    );
    free_agent_and_codemode(&lab);
    lab.say("go");

    let all = agents_of(&lab, lab.chat().id(), false);
    let mid = id_of(all.iter().find(|a| a.name == "Mid").unwrap());
    let leaf = id_of(all.iter().find(|a| a.name == "Leaf").unwrap());
    let leaf_hold = asking_task(&lab, leaf);

    // Queue an extra follow-up on Mid while Mid is busy on midHold.
    let queued_sub = lab
        .machine
        .run(
            lab.agent
                .conversation(mid)
                .submit(Input::text("queued on mid")),
        )
        .unwrap();
    lab.machine.work();

    // Archive Mid while busy!
    lab.model.add([
        Turn::call(
            "archMid",
            "agent",
            json!({"action": "stop", "name": "Mid", "archive": true}),
        ),
        Turn::say("Mid archived."),
    ]);
    lab.say("archive mid");

    // Mid's queued submission was withdrawn; Mid's name is free; Leaf is STILL alive and asking!
    let settled_q = lab
        .machine
        .run(lab.agent.conversation(mid).wait_for(queued_sub))
        .unwrap();
    assert!(matches!(
        settled_q.progress,
        attnx_kernel::SubmissionProgress::Input(attnx_kernel::InputProgress::Unanswered { .. })
    ));
    assert_eq!(asking_task(&lab, leaf), leaf_hold);

    // Now allow Leaf -> Leaf finishes and reports to archived Mid.
    // Mid must receive a PASSIVE entry WITHOUT starting a run!
    lab.model
        .add([Turn::say("Leaf completed after Mid archived.")]);
    allow_on(&lab, leaf, leaf_hold);

    let mid_live = lab
        .machine
        .run(lab.agent.conversation(mid).watch().next())
        .unwrap()
        .unwrap_or_default();
    assert!(mid_live.run.is_none(), "archived Mid must NOT be woken");
    let mid_entries = lab
        .machine
        .run(lab.agent.conversation(mid).entries(None))
        .unwrap();
    assert!(
        mid_entries.iter().any(|e| e.kind == "agent-report"
            && format!("{e:?}").contains("Leaf completed after Mid archived.")),
        "expected passive agent-report entry on archived Mid: {mid_entries:?}"
    );
}

#[test]
fn anchor_orphan_sweep_aborts_unregistered_anchor_on_open() {
    let lab = Lab::with(with_agents, []);
    // Simulate a crash that left an Anchor task + owned conversation with NO Registry row.
    let (orphan_anchor, orphan_conv) = lab
        .machine
        .run(lab.agent.session().commit(async |tx| {
            // Create a raw task of kind "anchor" by creating an unowned Anchor via a tiny helper?
            // Better: spawn a real agent, then delete its Registry row (simulating a torn crash
            // before registration) and reopen!
            let _ = tx;
            Ok::<_, SessionError>(())
        }))
        .map(|()| (TaskId(0), ConversationId(0)))
        .unwrap();
    let _ = (orphan_anchor, orphan_conv);

    // Spawn a real agent in Deferred binding mode so its Anchor is in Completing and Carrier is in Bind.
    let lab = Lab::with(
        with_deferred_agents,
        [Turn::call(
            "s1",
            "agent",
            json!({"name": "OrphanMe", "task": "never runs"}),
        )],
    );
    free_all(&lab);
    lab.say("spawn deferred");
    let pending = lab
        .machine
        .run(lab.agent.pending_bindings(lab.chat().id()))
        .unwrap();
    assert_eq!(pending.len(), 1);
    let orphan_conv = pending[0].agent;
    let reg = lab
        .machine
        .run(lab.agent.session().snapshot::<Registry>(lab.chat().id()))
        .unwrap()
        .unwrap();
    let anchor_id = reg.agents[&orphan_conv].anchor;

    // Remove the Registry entry (simulating a crash between Anchor creation and registration).
    lab.machine
        .run(lab.agent.session().commit(async |tx| {
            tx.doc(lab.chat().id(), Registry::default)
                .await?
                .agents
                .remove(&orphan_conv);
            Ok::<_, SessionError>(())
        }))
        .unwrap();

    // Crash and reopen -> Agent::open sweeps orphan Anchor automatically!
    let lab = lab.crash([]);
    lab.machine.work();

    let anchor_rec = lab
        .machine
        .run(lab.agent.session().read(move |r| r.task(anchor_id)))
        .unwrap()
        .unwrap();
    assert_eq!(
        anchor_rec.state.status(),
        TaskStatus::Terminal,
        "orphan anchor should be swept and terminated on open: {anchor_rec:?}"
    );
    // Its child Carrier must also be terminated.
    let live_carriers = lab
        .machine
        .run(lab.agent.session().read(|r| {
            r.scan_tasks(
                TaskQuery {
                    kind: Some("carrier".into()),
                    status: Some(TaskStatus::Sleeping),
                    ..TaskQuery::default()
                },
                10,
                None,
            )
        }))
        .unwrap()
        .items;
    assert!(live_carriers.is_empty());
}

#[test]
fn fork_retirement_rejects_owned_root_and_retires_old_family_without_waking() {
    let lab = Lab::with(
        with_agents,
        [
            Turn::say("Turn 1 answer."),
            Turn::call("s1", "agent", json!({"name": "OldWorker", "task": "hold"})),
            Turn::say("Spawned OldWorker."),
            call("c1", "old-hold"),
        ],
    );
    free_agent_and_codemode(&lab);
    lab.say("first turn");
    let fork_at = lab.entries().last().unwrap().id;
    lab.say("second turn");

    let old_child = id_of(&agents_of(&lab, lab.chat().id(), false)[0]);
    let old_hold = asking_task(&lab, old_child);

    // Owned child CANNOT be opened as root via stop_others().
    let err = lab
        .machine
        .run(lab.agent.conversation(old_child).stop_others())
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("helper agent and cannot be opened as the main conversation"),
        "{err}"
    );

    // Fork main at `fork_at` to create a new root branch R2, then switch to R2 via `R2.stop_others()`.
    let r2 = lab.machine.run(lab.chat().fork(fork_at)).unwrap();
    lab.machine.run(r2.stop_others()).unwrap();
    lab.machine.work();

    // Old family's hold is retired (deciding it returns Closed), and old root's Registry is retired!
    assert_eq!(
        lab.machine
            .run(
                lab.agent
                    .conversation(old_child)
                    .decide(old_hold, Decision::Allow)
            )
            .unwrap(),
        Delivery::Closed
    );
    let old_reg = lab
        .machine
        .run(lab.agent.session().snapshot::<Registry>(lab.chat().id()))
        .unwrap()
        .unwrap();
    assert!(old_reg.retired);
    // New root R2 starts with an empty family and can spawn cleanly!
    assert!(agents_of(&lab, r2.id(), true).is_empty());
}

#[test]
fn whole_family_session_close_and_clean_resume_recovery() {
    // Matches pause.diff: grandchild hold + queued follow-up on main -> Session::close() ->
    // reopen + stop_others() -> hold preserved, follow-up deduplicated, finishes cleanly once!
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "s1",
                "agent",
                json!({"name": "Replay checker", "task": "check", "wait": true}),
            ),
            Turn::call(
                "s2",
                "agent",
                json!({"name": "Crash probe", "task": "probe", "wait": true}),
            ),
            call("c1", "permission"),
        ],
    );
    free_agent_and_codemode(&lab);
    lab.say("start tree");

    let all = agents_of(&lab, lab.chat().id(), false);
    let mid = id_of(all.iter().find(|a| a.name == "Replay checker").unwrap());
    let leaf = id_of(all.iter().find(|a| a.name == "Crash probe").unwrap());
    let approval = asking_task(&lab, leaf);

    let next = Input::text("later question").request_id("later");
    let ticket = lab.machine.run(lab.chat().submit(next.clone())).unwrap();
    lab.machine.work();
    assert_eq!(asking_task(&lab, leaf), approval);

    // Close the whole family cleanly.
    lab.machine.run(lab.agent.session().close()).unwrap();
    lab.machine.work();
    assert!(
        lab.machine
            .run(lab.chat().submit(Input::text("closed")))
            .is_err()
    );
    assert!(
        lab.machine
            .run(
                lab.agent
                    .conversation(leaf)
                    .decide(approval, Decision::Allow)
            )
            .is_err()
    );
    assert!(lab.record.tools.borrow().is_empty());

    // Reopen and resume whole family.
    let lab = lab.crash([
        Turn::say("safe after crash"),
        Turn::say("replay tested"),
        Turn::say("summary"),
        Turn::say("follow-up"),
    ]);
    lab.machine.run(lab.chat().stop_others()).unwrap();
    lab.machine.work();
    assert_eq!(asking_task(&lab, leaf), approval);
    assert_eq!(lab.machine.run(lab.chat().submit(next)).unwrap(), ticket);
    assert!(lab.record.tools.borrow().is_empty());

    allow_on(&lab, leaf, approval);
    assert_eq!(
        history(&lab, leaf).last().unwrap(),
        "model safe after crash"
    );
    assert_eq!(history(&lab, mid).last().unwrap(), "model replay tested");
    assert_eq!(
        lab.transcript()
            .iter()
            .filter(|s| s.as_str() == "user later question")
            .count(),
        1
    );
    assert_eq!(lab.transcript().last().unwrap(), "model follow-up");
    assert_eq!(&*lab.record.tools.borrow(), &["permission began"]);

    // Part 2: Closing during an in-flight nonrepeatable tool resumes the turn, NOT the effect!
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "s",
                "agent",
                json!({"name": "Crash probe", "task": "check", "wait": true}),
            ),
            nap("test", "outside", 5000),
        ],
    );
    free_agent_and_codemode(&lab);
    lab.say("go");
    let child = id_of(&agents_of(&lab, lab.chat().id(), false)[0]);
    let approval = asking_task(&lab, child);
    allow_on(&lab, child, approval);
    assert_eq!(&*lab.record.tools.borrow(), &["outside began"]);

    lab.machine.run(lab.agent.session().close()).unwrap();
    lab.machine.work();

    let lab = lab.crash([Turn::say("tool interrupted"), Turn::say("understood")]);
    lab.machine.run(lab.chat().stop_others()).unwrap();
    lab.machine.work();
    let at_child = history(&lab, child);
    assert_eq!(
        lab.record
            .tools
            .borrow()
            .iter()
            .filter(|s| s.as_str() == "outside began")
            .count(),
        1
    );
    assert!(
        at_child
            .iter()
            .any(|s| s.starts_with("tool#test error") && s.contains("interrupted"))
    );
    assert_eq!(at_child.last().unwrap(), "model tool interrupted");
    assert_eq!(lab.transcript().last().unwrap(), "model understood");
}

#[test]
fn deferred_binding_supports_idempotent_retry_conflict_rejection_refusal_and_crash_recovery() {
    let lab = Lab::with(
        with_deferred_agents,
        [Turn::call(
            "d1",
            "agent",
            json!({"name": "BoundChild", "task": "hello"}),
        )
        .and_call(
            "d2",
            "agent",
            json!({"name": "RefusedChild", "task": "nope"}),
        )],
    );
    free_all(&lab);
    lab.say("spawn two");

    let pending = lab
        .machine
        .run(lab.agent.pending_bindings(lab.chat().id()))
        .unwrap();
    assert_eq!(pending.len(), 2);

    // Crash BEFORE binding settles -> both pending bindings survive reopen!
    let lab = lab.crash([
        Turn::say("BoundChild ran after binding."),
        Turn::say("Main finished spawn turn."),
        Turn::say("Main got BoundChild report."),
    ]);
    lab.machine.run(lab.chat().stop_others()).unwrap();
    lab.machine.work();

    let pending = lab
        .machine
        .run(lab.agent.pending_bindings(lab.chat().id()))
        .unwrap();
    assert_eq!(pending.len(), 2);
    let b1 = pending.iter().find(|p| p.name == "BoundChild").unwrap();
    let b2 = pending.iter().find(|p| p.name == "RefusedChild").unwrap();

    // Bind b1, retry with same identity (idempotent), then try conflicting identity (rejected!).
    let decision1 = BindDecision::Bound {
        session: Some("chat-1".into()),
        anchor: Some("anchor-1".into()),
    };
    assert_eq!(
        lab.machine
            .run(
                lab.agent
                    .bind_agent(b1.root, b1.agent, &b1.request, decision1.clone())
            )
            .unwrap(),
        BindOutcome::Applied
    );
    assert_eq!(
        lab.machine
            .run(
                lab.agent
                    .bind_agent(b1.root, b1.agent, &b1.request, decision1)
            )
            .unwrap(),
        BindOutcome::AlreadyApplied
    );
    assert!(
        lab.machine
            .run(lab.agent.bind_agent(
                b1.root,
                b1.agent,
                &b1.request,
                BindDecision::Bound {
                    session: Some("chat-OTHER".into()),
                    anchor: None,
                }
            ))
            .is_err()
    );

    // Refuse b2 -> settles d2 as failed, aborts b2's Anchor/Carrier cleanly, and frees its name!
    assert_eq!(
        lab.machine
            .run(lab.agent.bind_agent(
                b2.root,
                b2.agent,
                &b2.request,
                BindDecision::Refused {
                    reason: "profile quota exceeded".into(),
                }
            ))
            .unwrap(),
        BindOutcome::Applied
    );
    lab.machine.work();

    let tx = lab.transcript();
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#d1 ") && l.contains("\"name\":\"BoundChild\""))
    );
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#d2 error") && l.contains("profile quota exceeded"))
    );
    assert!(
        tx.iter()
            .any(|l| l.contains("BoundChild ran after binding."))
    );
    // RefusedChild is not listed in active agents.
    let active = agents_of(&lab, lab.chat().id(), false);
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].name, "BoundChild");
}

#[test]
fn r1_stop_quiets_only_stopper_and_archive_agent_quiets_nobody() {
    // Part A: Alpha sends Worker a detached message, Worker pauses mid-turn, main calls
    // `stop("Worker")`. Main (the stopper) is quieted, while Alpha MUST receive one stop report.
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "sw",
                    "agent",
                    json!({"name": "Worker", "task": "[actor:Worker] boot", "wait": true}),
                ),
                Turn::call(
                    "sa",
                    "agent",
                    json!({"name": "Alpha", "task": "[actor:Alpha] delegate to worker"}),
                ),
                Turn::say("Alpha spawned."),
                Turn::say("Main heard Alpha finished."),
            ],
        ),
        (
            "Worker",
            vec![Turn::say("Worker booted."), call("w1", "alpha-work")],
        ),
        (
            "Alpha",
            vec![
                Turn::call(
                    "a2w",
                    "agent",
                    json!({"action": "send", "to": "Worker", "message": "[actor:Worker] do alpha job"}),
                ),
                Turn::say("Alpha sent job to Worker."),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["agent".into(), "codemode".into()]));
    lab.say("setup");

    let all = lab.agents(false);
    let alpha = id_of(all.iter().find(|a| a.name == "Alpha").unwrap());
    let worker = id_of(all.iter().find(|a| a.name == "Worker").unwrap());
    // Worker is paused awaiting approval on Alpha's request.
    let _hold = lab.asking(worker);

    // Main calls `stop("Worker")`. Alpha must wake and hear the stop report; main gets no stop report.
    lab.provider.add(
        "main",
        [
            Turn::call("st", "agent", json!({"action": "stop", "name": "Worker"})),
            Turn::say("Main stopped Worker."),
        ],
    );
    lab.provider
        .add("Alpha", [Turn::say("Alpha heard Worker stopped.")]);
    lab.say("stop worker");

    let alpha_entries = lab.entries(alpha);
    let alpha_reports: Vec<_> = alpha_entries
        .iter()
        .filter(|e| e.kind == "agent-report")
        .collect();
    assert_eq!(
        alpha_reports.len(),
        1,
        "Alpha must receive one stop report when main stops Worker: {alpha_entries:?}"
    );
    assert!(
        lab.history(alpha)
            .iter()
            .any(|l| l == "model Alpha heard Worker stopped."),
        "Alpha should have woken for Worker's stop report: {:?}",
        lab.history(alpha)
    );
    let main_worker_reports = lab
        .entries(lab.agent.root().id())
        .into_iter()
        .filter(|e| {
            matches!(
                Note::of(e),
                Some(Note::AgentMessage { from_name, report: true, .. }) if from_name == "Worker"
            )
        })
        .count();
    assert_eq!(
        main_worker_reports, 0,
        "Main called stop on Worker and should not receive a stop report for Worker"
    );

    // Part B: Person calls `archive_agent` while Worker is running main's detached request.
    // A person's archive quiets NOBODY, so main MUST receive a report.
    lab.provider.add(
        "main",
        [
            Turn::call(
                "m2w",
                "agent",
                json!({"action": "send", "to": "Worker", "message": "[actor:Worker] main job"}),
            ),
            Turn::say("Sent main job."),
            Turn::say("Main heard person archived Worker."),
        ],
    );
    lab.provider.add("Worker", [call("w2", "main-work")]);
    lab.say("send main job");
    let _hold2 = lab.asking(worker);

    lab.machine
        .run(lab.agent.archive_agent(lab.agent.root().id(), worker))
        .unwrap();
    lab.machine.work();

    let main_worker_reports = lab
        .entries(lab.agent.root().id())
        .into_iter()
        .filter(|e| {
            matches!(
                Note::of(e),
                Some(Note::AgentMessage { from_name, report: true, .. }) if from_name == "Worker"
            )
        })
        .count();
    assert_eq!(
        main_worker_reports,
        1,
        "archive_agent by person must quiet nobody and report to main: {:?}",
        lab.transcript()
    );
    assert!(
        lab.transcript()
            .iter()
            .any(|l| l == "model Main heard person archived Worker.")
    );
}

#[test]
fn r2_withdrawn_queued_request_reports_once_to_non_stopper_sender() {
    // Worker is paused on main's initial task. Sibling Alpha queues a detached request in Worker's
    // inbox (entry = None). When main stops Worker (and in a second case archives Worker), Alpha
    // must receive one report saying its queued request did not run, while main stays quieted.
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "sw",
                    "agent",
                    json!({"name": "Worker", "task": "[actor:Worker] hold"}),
                )
                .and_call(
                    "sa",
                    "agent",
                    json!({"name": "Alpha", "task": "[actor:Alpha] queue on worker"}),
                ),
                Turn::say("Spawned Worker and Alpha."),
                Turn::say("Main heard Alpha."),
            ],
        ),
        ("Worker", vec![call("w1", "hold")]),
        (
            "Alpha",
            vec![
                Turn::call(
                    "a1",
                    "agent",
                    json!({"action": "send", "to": "Worker", "message": "[actor:Worker] queued 1"}),
                )
                .and_call(
                    "a2",
                    "agent",
                    json!({"action": "send", "to": "Worker", "message": "[actor:Worker] queued 2"}),
                ),
                Turn::say("Alpha queued two requests."),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["agent".into(), "codemode".into()]));
    lab.say("start");

    let all = lab.agents(false);
    let alpha = id_of(all.iter().find(|a| a.name == "Alpha").unwrap());
    let worker = id_of(all.iter().find(|a| a.name == "Worker").unwrap());
    let _hold = lab.asking(worker);

    // Case 2a: Main calls `stop("Worker")` (non-archive). Alpha's queued requests are withdrawn
    // with entry=None; Alpha must get exactly ONE report; main gets none for Worker.
    lab.provider.add(
        "main",
        [
            Turn::call("st", "agent", json!({"action": "stop", "name": "Worker"})),
            Turn::say("Stopped Worker."),
        ],
    );
    lab.provider
        .add("Alpha", [Turn::say("Alpha heard queued stop.")]);
    lab.say("stop worker");

    let alpha_reports: Vec<_> = lab
        .entries(alpha)
        .into_iter()
        .filter(|e| e.kind == "agent-report")
        .collect();
    assert_eq!(
        alpha_reports.len(),
        1,
        "Alpha must get exactly one report for withdrawn queued requests on stop: {alpha_reports:?}"
    );
    assert!(
        lab.history(alpha)
            .iter()
            .any(|l| l == "model Alpha heard queued stop.")
    );
    let main_worker_reports = lab
        .entries(lab.agent.root().id())
        .into_iter()
        .filter(|e| {
            matches!(
                Note::of(e),
                Some(Note::AgentMessage { from_name, report: true, .. }) if from_name == "Worker"
            )
        })
        .count();
    assert_eq!(main_worker_reports, 0);

    // Case 2b: Main stops with `archive: true` while Alpha has a queued request on Worker.
    lab.provider.add(
        "main",
        [
            Turn::call(
                "m2w",
                "agent",
                json!({"action": "send", "to": "Worker", "message": "[actor:Worker] hold 2"}),
            ),
            Turn::say("Worker busy again."),
        ],
    );
    lab.provider.add("Worker", [call("w2", "hold-2")]);
    lab.say("busy again");
    let _hold2 = lab.asking(worker);

    lab.provider.add(
        "main",
        [
            Turn::call(
                "m2a",
                "agent",
                json!({"action": "send", "to": "Alpha", "message": "[actor:Alpha] queue again", "wait": true}),
            ),
            Turn::call(
                "st2",
                "agent",
                json!({"action": "stop", "name": "Worker", "archive": true}),
            ),
            Turn::say("Archived Worker."),
        ],
    );
    lab.provider.add(
        "Alpha",
        [
            Turn::call(
                "a3",
                "agent",
                json!({"action": "send", "to": "Worker", "message": "[actor:Worker] queued before archive"}),
            ),
            Turn::say("Alpha queued before archive."),
            Turn::say("Alpha heard queued archive."),
        ],
    );
    lab.say("queue and archive");

    let alpha_reports: Vec<_> = lab
        .entries(alpha)
        .into_iter()
        .filter(|e| e.kind == "agent-report")
        .collect();
    assert_eq!(
        alpha_reports.len(),
        2,
        "Alpha must also get one report when main archives Worker with Alpha's queued request: {alpha_reports:?}"
    );
    assert!(
        lab.history(alpha)
            .iter()
            .any(|l| l == "model Alpha heard queued archive.")
    );
    let main_worker_reports = lab
        .entries(lab.agent.root().id())
        .into_iter()
        .filter(|e| {
            matches!(
                Note::of(e),
                Some(Note::AgentMessage { from_name, report: true, .. }) if from_name == "Worker"
            )
        })
        .count();
    assert_eq!(main_worker_reports, 0);

    // Case 2c: Person calls `archive_agent` on Worker2 while main has a queued request in inbox.
    lab.provider.add(
        "main",
        [
            Turn::call(
                "sw2",
                "agent",
                json!({"name": "Worker2", "task": "[actor:Worker2] boot", "wait": true}),
            ),
            Turn::call(
                "m2a2",
                "agent",
                json!({"action": "send", "to": "Alpha", "message": "[actor:Alpha] hold worker2", "wait": true}),
            ),
            Turn::call(
                "m2w2",
                "agent",
                json!({"action": "send", "to": "Worker2", "message": "[actor:Worker2] queued from main"}),
            ),
            Turn::say("Main queued on Worker2."),
            Turn::say("Main heard Worker2 archived."),
        ],
    );
    lab.provider.add(
        "Worker2",
        [Turn::say("Worker2 ready."), call("w3", "hold-3")],
    );
    lab.provider.add(
        "Alpha",
        [
            Turn::call(
                "a4",
                "agent",
                json!({"action": "send", "to": "Worker2", "message": "[actor:Worker2] alpha holds w2"}),
            ),
            Turn::say("Alpha started Worker2."),
            Turn::say("Alpha heard Worker2 archived."),
        ],
    );
    lab.say("setup worker2");

    let worker2 = id_of(
        lab.agents(false)
            .iter()
            .find(|a| a.name == "Worker2")
            .unwrap(),
    );
    let _hold3 = lab.asking(worker2);

    lab.machine
        .run(lab.agent.archive_agent(lab.agent.root().id(), worker2))
        .unwrap();
    lab.machine.work();

    let main_w2_reports = lab
        .entries(lab.agent.root().id())
        .into_iter()
        .filter(|e| e.kind == "agent-report" && format!("{e:?}").contains("Worker2"))
        .count();
    assert_eq!(
        main_w2_reports,
        1,
        "Main's queued request on Worker2 must report once when person calls archive_agent: {:?}",
        lab.transcript()
    );
    let alpha_w2_reports = lab
        .entries(alpha)
        .into_iter()
        .filter(|e| e.kind == "agent-report" && format!("{e:?}").contains("Worker2"))
        .count();
    assert_eq!(
        alpha_w2_reports, 1,
        "Alpha's active request on Worker2 must also report once when person calls archive_agent"
    );
}

#[test]
fn r3_pre_queue_carriers_settle_on_stop_and_archive_across_restarts() {
    // Sub-case 3a: Archive during `Bind` (Deferred binding), crash/restart, then bind ->
    // the archived agent MUST NEVER run, and main's launcher settles cleanly.
    let lab = Lab::with(
        with_deferred_agents,
        [Turn::call(
            "s1",
            "agent",
            json!({"name": "ArchivedInBind", "task": "must never run"}),
        )],
    );
    free_all(&lab);
    lab.say("spawn deferred");

    let pending = lab
        .machine
        .run(lab.agent.pending_bindings(lab.chat().id()))
        .unwrap();
    assert_eq!(pending.len(), 1);
    let target = pending[0].agent;
    let req_id = pending[0].request.clone();

    // Archive while Carrier is still in Bind!
    lab.machine
        .run(lab.agent.archive_agent(lab.chat().id(), target))
        .unwrap();
    // Crash and reopen BEFORE binding arrives.
    let lab = lab.crash([Turn::say("Main handled archived spawn.")]);
    lab.machine.run(lab.chat().stop_others()).unwrap();
    lab.machine.work();

    // Host delivers BindDecision::Bound after archive + restart.
    let bound = lab
        .machine
        .run(lab.agent.bind_agent(
            lab.chat().id(),
            target,
            &req_id,
            BindDecision::Bound {
                session: Some("late-session".into()),
                anchor: Some("late-anchor".into()),
            },
        ))
        .unwrap();
    assert_eq!(bound, BindOutcome::Applied);
    lab.machine.work();

    assert!(
        history(&lab, target).is_empty(),
        "agent archived during Bind must never run after bind_agent: {:?}",
        history(&lab, target)
    );
    assert!(
        lab.transcript()
            .iter()
            .any(|l| l.starts_with("tool#s1 error")),
        "main's spawn call must settle as error when archived during Bind: {:?}",
        lab.transcript()
    );

    // Sub-case 3b: Stop right after a detached spawn in the same round (Carrier still in Setup,
    // before Deliver queues anything). Target must never run and stopper gets no report.
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "sp",
                "agent",
                json!({"name": "QuickStop", "task": "must never run"}),
            )
            .and_call(
                "st",
                "agent",
                json!({"action": "stop", "name": "QuickStop"}),
            ),
            Turn::say("Spawned and immediately stopped."),
        ],
    );
    free_all(&lab);
    lab.say("spawn then stop");

    let quick = id_of(&agents_of(&lab, lab.chat().id(), true)[0]);
    assert!(
        history(&lab, quick).is_empty(),
        "agent stopped before Carrier queued its initial task must never run: {:?}",
        history(&lab, quick)
    );
    assert_eq!(
        lab.transcript().last().unwrap(),
        "model Spawned and immediately stopped."
    );

    // Sub-case 3c: Archive before `Ask` (after attempt 1 ends without `reply`, before attempt 2
    // `ASK_REPLY` is queued), with a restart in between. Target must never receive ASK_REPLY.
    let schema = json!({
        "type": "object",
        "properties": {"ok": {"type": "boolean"}},
        "required": ["ok"]
    });
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "sa",
                "agent",
                json!({"name": "NoAsk", "task": "forget reply", "wait": true, "schema": schema}),
            ),
            // Round 1 pauses on an echo approval so we can attach a Live watcher before attempt 1 ends.
            call("hold", "pause-before-forget"),
        ],
    );
    free_agent_and_codemode(&lab);
    lab.say("start schema agent");

    let root = lab.chat().id();
    let target = id_of(&agents_of(&lab, root, true)[0]);
    let hold = asking_task(&lab, target);

    // Attach a watcher that closes the session the instant attempt 1 ends (`live.run` -> None),
    // right before Carrier's `Ask` phase queues `ASK_REPLY`.
    let session = lab.agent.session().clone();
    let mut live_watch = lab.agent.conversation(target).watch();
    let initial_live = lab.machine.run(live_watch.next()).unwrap().unwrap();
    assert!(initial_live.run.is_some());
    lab.machine.spawn(async move {
        while let Some(live) = live_watch.next().await.unwrap() {
            if live.run.is_none() {
                let _ = session.close().await;
                break;
            }
        }
    });

    // Attempt 1 round 2 forgets to call `reply`, ending the run and triggering our close before Ask.
    lab.model.add([Turn::say("forgot reply")]);
    allow_on(&lab, target, hold);

    // Crash and reopen via Agent::open, call `archive_agent` while Carrier is parked before/in Ask,
    // THEN start runner!
    let Lab { machine, .. } = lab;
    machine.crash();
    let model = Rc::new(attnx_models::Scripted::new([Turn::say(
        "Main saw NoAsk stopped.",
    )]));
    let host = with_agents(Host::default().provider(model));
    let reopened = machine
        .run(Agent::open(machine.storage(), machine.clock(), host))
        .unwrap();
    machine.run(reopened.archive_agent(root, target)).unwrap();
    machine.spawn({
        let runner = reopened.runner().clone();
        async move { drop(runner.serve().await) }
    });
    machine
        .run(reopened.conversation(root).stop_others())
        .unwrap();
    machine.work();

    let target_history: Vec<String> = machine
        .run(reopened.conversation(target).entries(None))
        .unwrap()
        .into_iter()
        .flat_map(|e| e.model.unwrap_or_default())
        .map(|m| line(&serde_json::from_value(m).unwrap()))
        .collect();
    assert!(
        !target_history.iter().any(|l| l.contains("reply tool")),
        "archived agent must never receive corrective ASK_REPLY after archive before Ask: {target_history:?}"
    );
    let root_history: Vec<String> = machine
        .run(reopened.conversation(root).entries(None))
        .unwrap()
        .into_iter()
        .flat_map(|e| e.model.unwrap_or_default())
        .map(|m| line(&serde_json::from_value(m).unwrap()))
        .collect();
    assert!(
        root_history.iter().any(
            |l| l.starts_with("tool#sa ") && l.contains("\"error\":\"The agent was stopped.\"")
        ),
        "waiting caller must settle with STOPPED_TEXT (since attempt 1 ran) when child archived before Ask: {root_history:?}"
    );
}

#[test]
fn r4_send_while_binding_pending_waits_for_binding_and_fails_on_refusal() {
    // Part A: Second call in the same round sends to a Deferred agent while its binding is still
    // Pending. The target MUST NOT run until binding succeeds.
    let lab = RoutedLab::new_with(
        AgentBinding::Deferred,
        [
            (
                "main",
                vec![
                    Turn::call(
                        "sp",
                        "agent",
                        json!({"name": "Target", "task": "[actor:Target] initial task"}),
                    )
                    .and_call(
                        "sd",
                        "agent",
                        json!({"action": "send", "to": "Target", "message": "[actor:Target] early send"}),
                    ),
                    Turn::say("Main finished round."),
                    Turn::say("Main got Target report."),
                ],
            ),
            ("Target", vec![Turn::say("Target ran after bind.")]),
        ],
    );
    lab.say("spawn and early send");

    let pending = lab
        .machine
        .run(lab.agent.pending_bindings(lab.agent.root().id()))
        .unwrap();
    assert_eq!(pending.len(), 1);
    let target = pending[0].agent;
    let req_id = pending[0].request.clone();

    // Target MUST NOT have run yet while binding is Pending!
    assert!(
        lab.history(target).is_empty(),
        "unbound agent must not run an early send before binding settles: {:?}",
        lab.history(target)
    );
    assert!(
        lab.provider
            .requests
            .borrow()
            .iter()
            .all(|r| RoutedProvider::route(r) != "Target"),
        "no provider call may occur for an unbound Target"
    );

    // Bind Target -> now BOTH initial task and early send run on the bound Target!
    lab.machine
        .run(lab.agent.bind_agent(
            lab.agent.root().id(),
            target,
            &req_id,
            BindDecision::Bound {
                session: Some("bound-target".into()),
                anchor: None,
            },
        ))
        .unwrap();
    lab.machine.work();

    let target_hist = lab.history(target);
    assert!(
        target_hist.iter().any(|l| l.contains("initial task"))
            && target_hist.iter().any(|l| l.contains("early send")),
        "both initial task and early send must run once Target is bound: {target_hist:?}"
    );

    // Part B: Early waited AND detached sends to a Pending agent whose binding is then Refused
    // MUST never run the target and MUST settle as failed with the refusal reason.
    let lab = RoutedLab::new_with(
        AgentBinding::Deferred,
        [
            (
                "main",
                vec![
                    Turn::call(
                        "sp",
                        "agent",
                        json!({"name": "Denied", "task": "[actor:Denied] never"}),
                    )
                    .and_call(
                        "sdw",
                        "agent",
                        json!({"action": "send", "to": "Denied", "message": "[actor:Denied] early waited", "wait": true}),
                    )
                    .and_call(
                        "sdd",
                        "agent",
                        json!({"action": "send", "to": "Denied", "message": "[actor:Denied] early detached"}),
                    ),
                    Turn::say("Main saw refusal."),
                    Turn::say("Main saw detached refusal report."),
                ],
            ),
        ],
    );
    lab.say("spawn and send to refused");

    let pending = lab
        .machine
        .run(lab.agent.pending_bindings(lab.agent.root().id()))
        .unwrap();
    assert_eq!(pending.len(), 1);
    let denied = pending[0].agent;
    let req_id = pending[0].request.clone();
    assert!(lab.history(denied).is_empty());

    lab.machine
        .run(lab.agent.bind_agent(
            lab.agent.root().id(),
            denied,
            &req_id,
            BindDecision::Refused {
                reason: "quota denied".into(),
            },
        ))
        .unwrap();
    lab.machine.work();

    assert!(
        lab.history(denied).is_empty(),
        "refused agent must never run any held send: {:?}",
        lab.history(denied)
    );
    let tx = lab.transcript();
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#sdw ") && l.contains("quota denied")),
        "waited early send must settle as failed on refusal: {tx:?}"
    );
    assert!(
        lab.entries(lab.agent.root().id())
            .iter()
            .any(|e| e.kind == "agent-report" && format!("{e:?}").contains("quota denied")),
        "detached early send must report failure on refusal: {tx:?}"
    );
}

#[test]
fn r5_reply_schema_cleared_after_request_and_answer_keeps_stored_result() {
    let schema = json!({
        "type": "object",
        "properties": {"count": {"type": "integer"}},
        "required": ["count"]
    });
    let lab = Lab::with(
        with_agents,
        [
            // 1. Spawn Typed with wait + schema.
            Turn::call(
                "s1",
                "agent",
                json!({"name": "Typed", "task": "count things", "wait": true, "schema": schema}),
            ),
            Turn::call("r1", "reply", json!({"count": 42})),
            // 2. Ask `answer` and `list` after settlement, then send a plain waited follow-up!
            Turn::call("ans", "agent", json!({"action": "answer", "name": "Typed"})).and_call(
                "ls",
                "agent",
                json!({"action": "list"}),
            ),
            Turn::call(
                "s2",
                "agent",
                json!({"action": "send", "to": "Typed", "message": "now answer in prose", "wait": true}),
            ),
            Turn::say("Plain prose after schema."),
            // 3. Also send a plain detached follow-up.
            Turn::call(
                "s3",
                "agent",
                json!({"action": "send", "to": "Typed", "message": "detached prose"}),
            ),
            Turn::say("Sent detached."),
            Turn::say("Detached prose works too."),
            Turn::say("Got detached prose."),
        ],
    );
    free_all(&lab);
    lab.say("run typed then plain");

    let tx = lab.transcript();
    // Initial spawn returned structured result, and `answer` still reads the stored result even
    // after ReplyDoc was cleared!
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#ans ") && l.contains("\"count\":42")),
        "`answer` must still read stored structured result after ReplyDoc is removed: {tx:?}"
    );
    // `list` after schema request settles must NOT advertise `reply` in `tools`.
    let ls_line = tx.iter().find(|l| l.starts_with("tool#ls ")).unwrap();
    assert!(
        !ls_line.contains("\"reply\""),
        "`list` must not include `reply` after schema request settles: {ls_line}"
    );
    // Plain waited follow-up returns normal prose (and NOT "It left no closing message.").
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#s2 ") && l.contains("Plain prose after schema.")),
        "plain waited send must return prose: {tx:?}"
    );
    // Plain detached follow-up returns normal prose.
    assert!(
        tx.iter().any(|l| l.contains("Detached prose works too.")),
        "plain detached send must return prose: {tx:?}"
    );
    // Inspect actual model requests sent for Typed's follow-ups: `reply` tool must NOT be offered!
    let requests = lab.model.requests();
    let followup_req = requests
        .iter()
        .find(|r| {
            r.messages.iter().any(|m| {
                matches!(m, Message::User(u) if format!("{u:?}").contains("now answer in prose"))
            })
        })
        .expect("expected provider request for plain waited follow-up");
    assert!(
        !attnx_models::Setup::of(&followup_req.messages)
            .tools
            .contains_key("reply"),
        "`reply` tool must not be offered on follow-up turns after schema request settled"
    );

    // Part B: Schema must ALSO be removed after a corrective ASK_REPLY turn (attempt 2),
    // both when attempt 2 succeeds and when attempt 2 fails to call `reply`.
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "s1",
                "agent",
                json!({"name": "TypedRetry", "task": "count things", "wait": true, "schema": schema}),
            ),
            Turn::say("forgot to call reply"),
            Turn::call("r2", "reply", json!({"count": 7})),
            Turn::call(
                "ans2",
                "agent",
                json!({"action": "answer", "name": "TypedRetry"}),
            ),
            Turn::call(
                "s2",
                "agent",
                json!({"action": "send", "to": "TypedRetry", "message": "after retry prose", "wait": true}),
            ),
            Turn::say("After retry plain prose."),
            Turn::say("All done."),
        ],
    );
    free_all(&lab);
    lab.say("run retry then plain");

    let tx = lab.transcript();
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#ans2 ") && l.contains("\"count\":7")),
        "`answer` must read stored result from corrective turn: {tx:?}"
    );
    let requests = lab.model.requests();
    let after_retry_req = requests
        .iter()
        .find(|r| {
            r.messages.iter().any(
                |m| matches!(m, Message::User(u) if format!("{u:?}").contains("after retry prose")),
            )
        })
        .expect("expected request for after-retry follow-up");
    assert!(
        !attnx_models::Setup::of(&after_retry_req.messages)
            .tools
            .contains_key("reply"),
        "`reply` tool must be removed after corrective turn too"
    );
}

#[test]
fn update_freezes_model_and_effort_for_current_turn_and_applies_next_turn() {
    let model_one = Model {
        id: "one".into(),
        name: "One".into(),
        context_window: 100_000,
        compact_at: 50_000,
        efforts: vec!["low".into(), "high".into()],
        price: None,
        more: false,
    };
    let model_two = Model {
        id: "two".into(),
        name: "Two".into(),
        context_window: 100_000,
        compact_at: 50_000,
        efforts: vec!["low".into(), "high".into()],
        price: None,
        more: false,
    };
    let provider = Rc::new(FakeProvider::new(
        "fake",
        vec![model_one, model_two],
        Rc::new(Cell::new(true)),
        [
            // Main spawns Worker with fake/one + effort low.
            Turn::call(
                "sp",
                "agent",
                json!({"name": "Worker", "task": "two-round turn", "model": "fake/one", "effort": "low"}),
            ),
            Turn::say("Spawned Worker."),
            // Worker round 1 calls echo (pauses for approval).
            call("w1", "mid-turn"),
        ],
    ));
    set_work_drain(attnx_codemode::wait_for_stretches);
    let machine = Machine::new();
    let record = Record::default();
    let host = Host::default()
        .provider(provider.clone())
        .tool(CodeMode)
        .tool(Bench {
            name: "echo",
            clock: Rc::new(machine.clock()),
            log: record.tools.clone(),
        })
        .with_agents(AgentBinding::Immediate);
    let agent = machine
        .run(Agent::open(machine.storage(), machine.clock(), host))
        .unwrap();
    machine.spawn({
        let runner = agent.runner().clone();
        async move { drop(runner.serve().await) }
    });
    let root = agent.root();
    machine
        .run(root.configure(|s| {
            s.model = Some("fake/one".parse().unwrap());
            s.effort = Some("low".into());
            s.free_tools = Some(vec!["agent".into(), "codemode".into()]);
        }))
        .unwrap();

    machine.run(root.submit(Input::text("start"))).unwrap();
    machine.work();

    let worker = id_of(&machine.run(agent.agents(root.id(), false)).unwrap()[0]);
    let hold = {
        let live = machine
            .run(agent.conversation(worker).watch().next())
            .unwrap()
            .unwrap_or_default();
        live.tools
            .iter()
            .find(|s| s.status == SlotStatus::Asking)
            .expect("worker should be asking on echo")
            .task
    };

    // While Worker is mid-turn, main calls `update` to switch Worker to fake/two + high!
    provider.turns.borrow_mut().extend([
        Turn::call(
            "up",
            "agent",
            json!({"action": "update", "name": "Worker", "model": "fake/two", "effort": "high"}),
        ),
        Turn::say("Updated Worker."),
    ]);
    machine
        .run(root.submit(Input::text("update mid-turn")))
        .unwrap();
    machine.work();

    // Now allow Worker's tool so Worker executes round 2 of its CURRENT turn!
    provider.turns.borrow_mut().extend([
        Turn::say("Worker finished turn 1."),
        Turn::say("Main got turn 1 report."),
    ]);
    assert_eq!(
        machine
            .run(agent.conversation(worker).decide(hold, Decision::Allow))
            .unwrap(),
        Delivery::Delivered
    );
    machine.work();

    // Now start a NEW turn on Worker!
    provider.turns.borrow_mut().extend([
        Turn::call(
            "sd",
            "agent",
            json!({"action": "send", "to": "Worker", "message": "second turn", "wait": true}),
        ),
        Turn::say("Worker finished turn 2."),
        Turn::say("Main got turn 2."),
    ]);
    machine.run(root.submit(Input::text("turn two"))).unwrap();
    machine.work();

    // Collect Worker's provider requests:
    // - Request 0 (turn 1, round 1): fake/one, effort = low
    // - Request 1 (turn 1, round 2, AFTER mid-turn update!): MUST STILL BE fake/one, effort = low!
    // - Request 2 (turn 2, round 1): MUST NOW BE fake/two, effort = high!
    let worker_requests: Vec<Request> = provider
        .requests
        .borrow()
        .iter()
        .filter(|r| {
            r.messages.iter().any(
                |m| matches!(m, Message::User(u) if format!("{u:?}").contains("two-round turn")),
            )
        })
        .cloned()
        .collect();
    assert_eq!(
        worker_requests.len(),
        3,
        "expected 3 requests from Worker (turn1 r1, turn1 r2, turn2 r1), got {}",
        worker_requests.len()
    );
    assert_eq!(worker_requests[0].model, "one");
    assert_eq!(worker_requests[0].effort.as_deref(), Some("low"));
    assert_eq!(
        worker_requests[1].model, "one",
        "model must stay frozen during turn 1 after mid-turn update"
    );
    assert_eq!(
        worker_requests[1].effort.as_deref(),
        Some("low"),
        "effort must stay frozen during turn 1 after mid-turn update"
    );
    assert_eq!(
        worker_requests[2].model, "two",
        "updated model must apply at the next turn boundary"
    );
    assert_eq!(
        worker_requests[2].effort.as_deref(),
        Some("high"),
        "updated effort must apply at the next turn boundary"
    );
}

#[test]
fn adversarial_regression_checks_deadlock_slot_status_reply_nested_origin_program_refused_and_fork_order()
 {
    // 1. Queued waited `send` settles cleanly instead of deadlocking when target's active run fails.
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "sw",
                    "agent",
                    json!({"name": "Worker", "task": "[actor:Worker] fail later"}),
                ),
                Turn::say("Spawned Worker."),
                Turn::call(
                    "s2",
                    "agent",
                    json!({"action": "send", "to": "Worker", "message": "[actor:Worker] queued waited", "wait": true}),
                ),
                Turn::say("Main recovered from failure."),
                Turn::say("Main got detached failure report."),
            ],
        ),
        (
            "Worker",
            vec![
                call("w1", "hold-then-fail"),
                Turn::default().and_fail(CallError::lasting("provider down")),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["agent".into(), "codemode".into()]));
    lab.say("start worker");
    let worker = id_of(&lab.agents(false)[0]);
    let hold = lab.asking(worker);

    // Main queues a waited send while Worker is busy on `hold`.
    lab.say("send waited while busy");
    // Now allow `hold` -> Worker's round 2 fails with lasting error -> queued waited send MUST
    // settle with error (not deadlock!).
    lab.allow(worker, hold);
    let tx = lab.transcript();
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#s2 ") && l.contains("provider down")),
        "queued waited send must settle with failure instead of hanging: {tx:?}"
    );

    // 2. Approved `agent` call transitions from SlotStatus::Asking -> SlotStatus::Running while
    // parked in AwaitAgent (not stuck showing Asking).
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "sp",
                "agent",
                json!({"name": "Slow", "task": "hold", "wait": true}),
            ),
            call("c1", "child-hold"),
        ],
    );
    // Require approval for `agent` AND `echo`!
    lab.configure(|s| s.free_tools = Some(vec![]));
    lab.say("spawn requiring approval");
    let agent_approval = asking_task(&lab, lab.chat().id());
    allow_on(&lab, lab.chat().id(), agent_approval);

    let main_live = lab.live();
    let slot = main_live
        .tools
        .iter()
        .find(|s| s.task == agent_approval)
        .expect("agent slot should still be live while child holds");
    assert_eq!(
        slot.status,
        SlotStatus::Running,
        "approved waited agent slot must transition to Running, not stay Asking"
    );

    // 3. `codemode` + `reply` in the SAME round with nested calls: `reply_of` and `answer`
    // must still extract the validated `reply` payload past interleaved `nested-call` entries.
    let schema = json!({
        "type": "object",
        "properties": {"ok": {"type": "boolean"}},
        "required": ["ok"]
    });
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "sc",
                "agent",
                json!({"name": "Coder", "task": "run code and reply", "wait": true, "schema": schema}),
            ),
            Turn::call(
                "cm",
                "codemode",
                json!({"code": "await tools.echo({text: 'n1'}); await tools.echo({text: 'n2'}); return 'done';"}),
            )
            .and_call("rp", "reply", json!({"ok": true})),
            Turn::call("ans", "agent", json!({"action": "answer", "name": "Coder"})),
            Turn::say("Got reply alongside codemode."),
        ],
    );
    free_all(&lab);
    lab.say("code plus reply");
    let tx = lab.transcript();
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#sc ") && l.contains("\"result\":{\"ok\":true}")),
        "reply_of must find valid reply past nested-call entries: {tx:?}"
    );
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#ans ") && l.contains("\"ok\":true")),
        "answer must also read valid reply past nested-call entries: {tx:?}"
    );

    // 4. Code-mode spawn populates `origin_program` (`AgentSummary.program`).
    let lab = Lab::with(
        with_agents,
        [
            Turn::call(
                "cm",
                "codemode",
                json!({"code": "return await tools.agent({name: 'FromProg', task: 'hi', wait: true});"}),
            ),
            Turn::say("hi from child"),
            Turn::say("done"),
        ],
    );
    free_all(&lab);
    lab.say("spawn from codemode");
    let list = agents_of(&lab, lab.chat().id(), false);
    assert_eq!(list.len(), 1);
    assert!(
        list[0].program.is_some(),
        "code-mode spawn must record origin_program on AgentSummary: {:?}",
        list[0]
    );

    // 5. Refused child is excluded from `update`/`stop` and does not shadow a later archived child.
    let lab = Lab::with(
        with_deferred_agents,
        [Turn::call(
            "d1",
            "agent",
            json!({"name": "Same", "task": "refused"}),
        )],
    );
    free_all(&lab);
    lab.say("spawn refused");
    let b1 = lab
        .machine
        .run(lab.agent.pending_bindings(lab.chat().id()))
        .unwrap()
        .pop()
        .unwrap();
    lab.model.add([
        Turn::call(
            "upBad",
            "agent",
            json!({"action": "update", "name": "Same", "effort": null}),
        ),
        Turn::say("Update rejected refused."),
    ]);
    lab.machine
        .run(lab.agent.bind_agent(
            b1.root,
            b1.agent,
            &b1.request,
            BindDecision::Refused {
                reason: "nope".into(),
            },
        ))
        .unwrap();
    lab.machine.work();
    assert!(
        lab.transcript()
            .iter()
            .any(|l| l.starts_with("tool#upBad error")),
        "update on refused child must be rejected: {:?}",
        lab.transcript()
    );

    // 6. Reordered `tools` on `context: "fork"` does NOT falsely bust the prompt cache.
    let lab = Lab::with(
        with_agents,
        [
            Turn::say("turn 1"),
            Turn::call(
                "fk",
                "agent",
                json!({
                    "name": "ReorderedFork",
                    "task": "check",
                    "context": "fork",
                    "tools": ["look", "nap", "echo", "agent", "codemode"]
                }),
            ),
            Turn::say("forked ok"),
            Turn::say("child ok"),
            Turn::say("got child"),
        ],
    );
    free_all(&lab);
    lab.say("t1");
    lab.say("t2");
    let tx = lab.transcript();
    let fk_line = tx.iter().find(|l| l.starts_with("tool#fk ")).unwrap();
    assert!(
        !fk_line.contains("Context not cached"),
        "reordering identical tools on fork must not emit cache-miss note: {fk_line}"
    );
}

#[test]
fn r6_new_agent_intro_and_sender_labels_on_carrier_messages() {
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "sScout",
                    "agent",
                    json!({"name": "Scout", "task": "[actor:Scout] inspect repo", "wait": true}),
                ),
                Turn::call(
                    "sNoAgent",
                    "agent",
                    json!({"name": "Leaf", "task": "[actor:Leaf] echo only", "tools": ["echo"], "wait": true}),
                ),
                Turn::call(
                    "sAlpha",
                    "agent",
                    json!({"name": "Alpha", "task": "[actor:Alpha] message Scout", "wait": true}),
                ),
                Turn::say("All done."),
            ],
        ),
        (
            "Scout",
            vec![
                Turn::say("Scout initial done."),
                Turn::say("Scout answered Alpha."),
            ],
        ),
        ("Leaf", vec![Turn::say("Leaf done.")]),
        (
            "Alpha",
            vec![
                Turn::call(
                    "a2s",
                    "agent",
                    json!({"action": "send", "to": "Scout", "message": "[actor:Scout] check line 10", "wait": true}),
                ),
                Turn::say("Alpha got Scout reply."),
            ],
        ),
    ]);
    lab.say("run r6");

    let all = lab.agents(false);
    let scout = id_of(all.iter().find(|a| a.name == "Scout").unwrap());
    let leaf = id_of(all.iter().find(|a| a.name == "Leaf").unwrap());

    // 1. Spawned child WITH `agent` tool gets sender label + intro naming itself, starter,
    // return behavior, and `"parent"`.
    let scout_users: Vec<String> = lab
        .history(scout)
        .into_iter()
        .filter(|l| l.starts_with("user "))
        .collect();
    assert_eq!(
        scout_users.len(),
        2,
        "expected initial task + sibling send: {scout_users:?}"
    );
    let first = &scout_users[0];
    assert!(
        first.contains("[from agent: main]"),
        "spawned child first message must label sender `[from agent: main]`: {first}"
    );
    assert!(
        first.contains("You are now agent \"Scout\", started by \"main\".")
            && first.contains("parent")
            && !first.to_ascii_lowercase().contains("subagent"),
        "spawned child with `agent` tool must be introduced as an agent with its name, starter, and \"parent\": {first}"
    );

    // 2. Sibling message carries `[from agent: Alpha]` and does NOT repeat the first-message intro.
    let sibling_msg = &scout_users[1];
    assert!(
        sibling_msg.contains("[from agent: Alpha]") && sibling_msg.contains("check line 10"),
        "sibling message must label sender `[from agent: Alpha]`: {sibling_msg}"
    );
    assert!(
        !sibling_msg.contains("\"parent\""),
        "follow-up sibling message should not repeat the spawn intro: {sibling_msg}"
    );

    // 3. Spawned child WITHOUT `agent` tool gets sender label + intro naming itself and starter,
    // and does NOT claim it can message `"parent"`.
    let leaf_first = lab
        .history(leaf)
        .into_iter()
        .find(|l| l.starts_with("user "))
        .expect("Leaf should have first user message");
    assert!(
        leaf_first.contains("[from agent: main]")
            && leaf_first.contains("You are now agent \"Leaf\", started by \"main\".")
            && !leaf_first.to_ascii_lowercase().contains("subagent"),
        "Leaf first message must label sender and introduce Leaf as an agent: {leaf_first}"
    );
    assert!(
        !leaf_first.contains("\"parent\""),
        "Leaf without `agent` tool must not be told it can send to \"parent\": {leaf_first}"
    );

    let tool_desc = AgentTool.spec().description;
    assert!(
        tool_desc.starts_with("Start, message, inspect, update, and stop agents in this session.")
            && !tool_desc.to_ascii_lowercase().contains("subagent"),
        "agent tool description must call spawned agents \"agents\": {tool_desc}"
    );

    // 4. R8: Spawned child WITH a reply `schema` is told to return its answer via the `reply` tool,
    // not "Your final message goes back...".
    let schema = json!({
        "type": "object",
        "properties": {"ok": {"type": "boolean"}},
        "required": ["ok"]
    });
    lab.provider.add(
        "main",
        [
            Turn::call(
                "sTyped",
                "agent",
                json!({"name": "Typed", "task": "[actor:Typed] check", "wait": true, "schema": schema}),
            ),
            Turn::say("Typed done."),
        ],
    );
    lab.provider
        .add("Typed", [Turn::call("r1", "reply", json!({"ok": true}))]);
    lab.say("run r8");
    let typed = id_of(
        lab.agents(false)
            .iter()
            .find(|a| a.name == "Typed")
            .unwrap(),
    );
    let typed_first = lab
        .history(typed)
        .into_iter()
        .find(|l| l.starts_with("user "))
        .expect("Typed should have first user message");
    assert!(
        typed_first.contains("reply") && !typed_first.contains("Your final message goes back"),
        "schema-constrained child intro must point to `reply` instead of final message: {typed_first}"
    );
}

#[test]
fn r7_one_way_messages_survive_failed_and_person_stopped_turns() {
    // Case A: Child sends a one-way message to "main" while main's turn is sleeping on a model
    // retry (so the message sits in main's Inbox when main's turn FAILS with a lasting error).
    // Main's next model request must contain the child's one-way message exactly once.
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "s1",
                    "agent",
                    json!({"name": "Helper", "task": "[actor:Helper] wait then ask main"}),
                ),
                Turn::say("Spawned Helper."),
                // Main's second turn hits a transient failure (sleeps 2000ms), then fails lasting.
                Turn::default().and_fail(CallError::passing("busy")),
                Turn::default().and_fail(CallError::lasting("main boom")),
            ],
        ),
        (
            "Helper",
            vec![
                call("hHold", "helper-hold"),
                Turn::call(
                    "askMain",
                    "agent",
                    json!({"action": "send", "to": "main", "message": "question during failed turn"}),
                ),
                Turn::say("Helper finished."),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["agent".into(), "codemode".into()]));
    lab.say("boot helper");
    let helper = id_of(&lab.agents(false)[0]);
    let helper_hold = lab.asking(helper);

    // Start main's turn -> hits transient failure and sleeps 2000ms in retry.
    lab.say("start failing main turn");

    // While main is sleeping in retry (active run, no `go_on` steer placement), allow Helper so
    // Helper queues one-way "question during failed turn" into main's Inbox!
    lab.allow(helper, helper_hold);

    // Advance clock 2000ms -> main retries and FAILS with lasting "main boom" while the one-way
    // message is still queued in main's Inbox!
    lab.machine.pass(2000);

    // Send a new user message to main and inspect what main's next model request sees.
    lab.provider
        .add("main", [Turn::say("Main saw helper question.")]);
    lab.say("next turn after failure");

    let last_main_req = lab
        .provider
        .requests
        .borrow()
        .iter()
        .rev()
        .find(|r| RoutedProvider::route(r) == "main")
        .cloned()
        .expect("expected next main request");
    let seen_count = last_main_req
        .messages
        .iter()
        .filter(|m| format!("{m:?}").contains("question during failed turn"))
        .count();
    assert_eq!(
        seen_count, 1,
        "main's next model request after a failed turn must contain the child's one-way message exactly once: {:?}",
        last_main_req.messages
    );

    // Case B: Child sends a one-way message to "main" while main's turn is running; a person
    // STOPS main (`abort()`). Main's next model request must contain the child's one-way message
    // exactly once.
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "s2",
                    "agent",
                    json!({"name": "Helper2", "task": "[actor:Helper2] wait then ask main"}),
                ),
                Turn::say("Spawned Helper2."),
                call("mHold2", "main-hold-2"),
            ],
        ),
        (
            "Helper2",
            vec![
                call("hHold2", "helper-hold-2"),
                Turn::call(
                    "askMain2",
                    "agent",
                    json!({"action": "send", "to": "main", "message": "question during stopped turn"}),
                ),
                Turn::say("Helper2 finished."),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["agent".into(), "codemode".into()]));
    lab.say("boot helper2");
    let helper2 = id_of(&lab.agents(false)[0]);
    let helper2_hold = lab.asking(helper2);

    // Start main's turn so main pauses on `mHold2`.
    lab.say("start stopped main turn");
    let _main_hold2 = lab.asking(lab.agent.root().id());

    // While main is paused, allow Helper2 so it sends one-way "question during stopped turn" to "main".
    lab.allow(helper2, helper2_hold);

    // Person stops main's turn via `Conversation::abort()`.
    lab.machine.run(lab.agent.root().abort()).unwrap();
    lab.machine.work();

    // Send a new user message to main and inspect main's next model request.
    lab.provider
        .add("main", [Turn::say("Main saw helper2 question.")]);
    lab.say("next turn after stop");

    let last_main_req = lab
        .provider
        .requests
        .borrow()
        .iter()
        .rev()
        .find(|r| RoutedProvider::route(r) == "main")
        .cloned()
        .expect("expected next main request after stop");
    let seen_count = last_main_req
        .messages
        .iter()
        .filter(|m| format!("{m:?}").contains("question during stopped turn"))
        .count();
    assert_eq!(
        seen_count, 1,
        "main's next model request after a person stop must contain the child's one-way message exactly once: {:?}",
        last_main_req.messages
    );
}
