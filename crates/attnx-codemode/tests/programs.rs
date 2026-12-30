//! Public-API SQLite integration tests for movable whole-program hosts, VM parking, Move,
//! explicit Stop preview, and atomic store conflict rejection (L3 / C5).
//!
//! Uses scripted and fake providers exclusively; never makes live provider calls.

#[path = "../../attnx-agent/tests/lab/mod.rs"]
mod lab;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use attnx_agent::*;
use attnx_codemode::{CodeMode, active_vms};
use attnx_kernel::{ConversationId, Delivery, TaskId, TaskState};
use attnx_models::{Answer, CallError, Message, Model, Part, Provider, Request, Turn};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use lab::*;
use serde_json::json;

fn with_movable(host: Host) -> Host {
    host.tool(CodeMode)
        .with_agents(AgentBinding::Immediate)
        .with_movable_programs()
}

fn with_movable_deferred(host: Host) -> Host {
    host.tool(CodeMode)
        .with_agents(AgentBinding::Deferred)
        .with_movable_programs()
}

fn free_all(lab: &Lab) {
    lab.configure(|s| s.free_tools = None);
}

fn free_codemode_and_agent(lab: &Lab) {
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "agent".into()]));
}

fn programs_of(lab: &Lab, conv: ConversationId) -> Vec<LiveProgram> {
    lab.machine
        .run(lab.agent.conversation(conv).programs())
        .unwrap()
}

fn live_of(lab: &Lab, conv: ConversationId) -> Live {
    lab.machine
        .run(lab.agent.conversation(conv).watch().next())
        .unwrap()
        .unwrap_or_default()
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

fn id_of(summary: &AgentSummary) -> ConversationId {
    ConversationId(summary.id.parse().unwrap())
}

fn asking_in_conversation(lab: &Lab, conv: ConversationId) -> TaskId {
    let live = live_of(lab, conv);
    if let Some(slot) = live.tools.iter().find(|s| s.status == SlotStatus::Asking) {
        return slot.task;
    }
    for prog in &live.programs {
        if prog.status == SlotStatus::Asking {
            return prog.task;
        }
        if let Some(slot) = prog.slots.iter().find(|s| s.status == SlotStatus::Asking) {
            return slot.task;
        }
    }
    panic!("expected an asking task in conversation {conv}: {live:?}");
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

fn task_state_of(lab: &Lab, task: TaskId) -> TaskState {
    lab.machine
        .run(lab.agent.session().read(move |r| r.task(task)))
        .unwrap()
        .expect("task exists")
        .state
}

fn log(lab: &Lab) -> Vec<String> {
    lab.record.tools.borrow().clone()
}

/// Deterministic provider routing turns per `[actor:<name>]` marker (or `"main"`).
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

    fn route(request: &Request) -> String {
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
    record: Record,
}

impl RoutedLab {
    fn new(queues: impl IntoIterator<Item = (&'static str, Vec<Turn>)>) -> Self {
        Self::new_with(AgentBinding::Immediate, queues)
    }

    fn new_with(
        binding: AgentBinding,
        queues: impl IntoIterator<Item = (&'static str, Vec<Turn>)>,
    ) -> Self {
        let machine = Machine::new();
        let record = Record::default();
        let provider = Rc::new(RoutedProvider::new(queues));
        let host = Host::default()
            .provider(provider.clone())
            .section(Section::new("style", |_| "Be brief.".into()))
            .tool(CodeMode)
            .with_agents(binding)
            .with_movable_programs();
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
            record,
        }
    }

    fn configure(&self, change: impl FnOnce(&mut Settings)) {
        self.machine
            .run(self.agent.root().configure(change))
            .unwrap();
    }

    fn say(&self, text: &str) {
        self.machine
            .run(self.agent.root().submit(Input::text(text)))
            .unwrap();
        self.machine.work();
    }

    fn chat(&self) -> Conversation {
        self.agent.root()
    }

    fn live(&self, conv: ConversationId) -> Live {
        self.machine
            .run(self.agent.conversation(conv).watch().next())
            .unwrap()
            .unwrap_or_default()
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
        let live = self.live(conv);
        if let Some(slot) = live.tools.iter().find(|s| s.status == SlotStatus::Asking) {
            return slot.task;
        }
        for prog in &live.programs {
            if prog.status == SlotStatus::Asking {
                return prog.task;
            }
            if let Some(slot) = prog.slots.iter().find(|s| s.status == SlotStatus::Asking) {
                return slot.task;
            }
        }
        panic!("expected an asking task in {conv}: {live:?}");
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

// =========================================================================
// 1. Race terminal completion and Move BOTH ways + background launch
// =========================================================================

#[test]
fn move_and_completion_race_both_ways_and_background_start_reports_once() {
    // --- Direction A: Move wins before terminal completion ---
    let code = r#"
        const first = await tools.look({ text: "once" });
        const second = await tools.echo({ text: "permission" });
        return `${first}+${second}`;
    "#;
    let lab = Lab::with(
        with_movable,
        [
            Turn::call(
                "p",
                "codemode",
                json!({ "code": code, "description": "check changes" }),
            ),
            Turn::say("unblocked"),
            Turn::say("heard report"),
        ],
    );
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "look".into()]));
    lab.say("go");

    let progs = programs_of(&lab, lab.chat().id());
    assert_eq!(progs.len(), 1);
    let host = progs[0].task;
    assert_eq!(progs[0].state, ProgramState::Foreground);
    assert_eq!(progs[0].description.as_deref(), Some("check changes"));
    let nested_hold = asking_in_conversation(&lab, lab.chat().id());
    assert_eq!(log(&lab), vec!["once began"]);

    // Move wins!
    assert_eq!(
        lab.machine.run(lab.chat().move_program(host)).unwrap(),
        MoveOutcome::Moved
    );
    lab.machine.work();
    // Moving again is idempotent.
    assert_eq!(
        lab.machine.run(lab.chat().move_program(host)).unwrap(),
        MoveOutcome::AlreadyBackground
    );
    // Launcher returned receipt and parent finished its turn.
    let tx_after_move = lab.transcript();
    assert!(
        tx_after_move
            .iter()
            .any(|l| l.starts_with("tool#p ") && l.contains(&format!("background as {host}"))),
        "{tx_after_move:?}"
    );
    assert_eq!(tx_after_move.last().unwrap(), "model unblocked");
    // Host and its nested hold are still live in background.
    let progs = programs_of(&lab, lab.chat().id());
    assert_eq!(progs.len(), 1);
    assert_eq!(progs[0].state, ProgramState::Background);
    assert_eq!(asking_in_conversation(&lab, lab.chat().id()), nested_hold);

    // Approve the nested hold: earlier effect ("once") does NOT repeat, and parent gets exactly one report.
    allow_on(&lab, lab.chat().id(), nested_hold);
    let tx_final = lab.transcript();
    assert_eq!(log(&lab), vec!["once began", "permission began"]);
    let reports: Vec<_> = tx_final
        .iter()
        .filter(|l| l.contains(&format!("background as {host}")) && l.contains("has ended"))
        .collect();
    assert_eq!(reports.len(), 1, "{tx_final:?}");
    assert!(reports[0].contains("(check changes)"), "{reports:?}");
    assert!(reports[0].contains("once+permission"), "{reports:?}");
    assert_eq!(tx_final.last().unwrap(), "model heard report");
    assert!(programs_of(&lab, lab.chat().id()).is_empty());

    // --- Direction B: Terminal completion wins before Move ---
    let lab = Lab::with(
        with_movable,
        [
            Turn::call(
                "p",
                "codemode",
                json!({ "code": "return await tools.echo({ text: 'fast' })" }),
            ),
            Turn::say("foreground done"),
        ],
    );
    free_all(&lab);
    lab.say("go");
    // Find the program host task ID from the tool slot or entries.
    let entries = lab.entries();
    let nested_task = entries
        .iter()
        .find_map(|e| match Note::of(e) {
            Some(Note::Nested { task, .. }) => Some(task),
            _ => None,
        })
        .expect("nested entry recorded");
    let host_task = lab
        .machine
        .run(lab.agent.session().read(move |r| r.task(nested_task)))
        .unwrap()
        .unwrap()
        .owner
        .expect("nested task owned by program host");
    // Late Move after terminal completion returns NotForeground and sends no report.
    assert_eq!(
        lab.machine.run(lab.chat().move_program(host_task)).unwrap(),
        MoveOutcome::NotForeground
    );
    lab.machine.work();
    let tx = lab.transcript();
    assert_eq!(
        tx.iter().filter(|l| l.starts_with("tool#p ")).count(),
        1,
        "{tx:?}"
    );
    assert!(tx.iter().any(|l| l == "tool#p fast"), "{tx:?}");
    assert!(!tx.iter().any(|l| l.contains("has ended")), "{tx:?}");
    assert_eq!(tx.last().unwrap(), "model foreground done");

    // --- Direction C: Direct `background: true` launch with fallback description ---
    let lab = Lab::with(
        with_movable,
        [
            Turn::call(
                "bg",
                "codemode",
                json!({
                    "code": "return await tools.echo({ text: 'later' })",
                    "background": true
                }),
            ),
            Turn::say("reply while running"),
            Turn::say("heard bg"),
        ],
    );
    free_codemode_and_agent(&lab);
    lab.say("launch bg");
    let progs = programs_of(&lab, lab.chat().id());
    assert_eq!(progs.len(), 1);
    let bg_host = progs[0].task;
    assert_eq!(progs[0].state, ProgramState::Background);
    assert_eq!(
        lab.transcript().last().unwrap(),
        "model reply while running"
    );
    let hold = asking_in_conversation(&lab, lab.chat().id());
    allow_on(&lab, lab.chat().id(), hold);
    let tx = lab.transcript();
    let reports: Vec<_> = tx
        .iter()
        .filter(|l| l.contains(&format!("background as {bg_host}")) && l.contains("has ended"))
        .collect();
    assert_eq!(reports.len(), 1, "{tx:?}");
    assert!(reports[0].contains("(code mode program)"), "{reports:?}");
    assert!(reports[0].contains("later"), "{reports:?}");
    assert_eq!(tx.last().unwrap(), "model heard bg");
}

#[test]
fn move_during_program_approval_and_preserve_holds_across_generations_sibling_send_and_crashes() {
    // Part 1: Move while the `codemode` call ITSELF is waiting for approval (`At::Decide`).
    let lab = Lab::with(
        with_movable,
        [
            Turn::call(
                "p",
                "codemode",
                json!({ "code": "return 'approved after move'", "description": "approval move" }),
            ),
            Turn::say("moved during approval"),
            Turn::say("heard approved"),
        ],
    );
    // Nothing in free_tools -> codemode itself waits in At::Decide!
    lab.configure(|s| s.free_tools = Some(vec![]));
    lab.say("go");
    let progs = programs_of(&lab, lab.chat().id());
    assert_eq!(progs.len(), 1);
    let host = progs[0].task;
    assert_eq!(progs[0].status, SlotStatus::Asking);
    assert_eq!(asking_in_conversation(&lab, lab.chat().id()), host);

    assert_eq!(
        lab.machine.run(lab.chat().move_program(host)).unwrap(),
        MoveOutcome::Moved
    );
    lab.machine.work();
    assert_eq!(
        lab.transcript().last().unwrap(),
        "model moved during approval"
    );
    // Host is STILL waiting for approval in background across a crash!
    let lab = lab.crash([Turn::say("heard approved")]);
    assert_eq!(asking_in_conversation(&lab, lab.chat().id()), host);
    allow_on(&lab, lab.chat().id(), host);
    let tx = lab.transcript();
    assert!(
        tx.iter()
            .any(|l| l.contains(&format!("background as {host}"))
                && l.contains("approved after move")),
        "{tx:?}"
    );
    assert_eq!(tx.last().unwrap(), "model heard approved");

    // Part 2: Preserve nested hold + original origin_generation across newer generation, sibling
    // send, and 12 crashes/reopens!
    let code = r#"
        const a = await tools.look({ text: "step1" });
        const b = await tools.echo({ text: "gate" });
        const c = await tools.echo({ text: a + "+" + b });
        return c;
    "#;
    let lab = Lab::with(
        with_movable,
        [
            Turn::call("p", "codemode", json!({ "code": code })),
            Turn::say("parent moved on"),
            Turn::call(
                "sib",
                "agent",
                json!({ "name": "Helper", "task": "send steering note to main" }),
            ),
            Turn::call(
                "steer",
                "agent",
                json!({ "action": "send", "to": "main", "message": "sibling ping" }),
            ),
            Turn::say("helper done"),
            Turn::say("parent answered next question"),
            Turn::say("parent heard sibling"),
        ],
    );
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "look".into(), "agent".into()]));
    lab.say("first turn");

    let progs = programs_of(&lab, lab.chat().id());
    assert_eq!(progs.len(), 1);
    let host = progs[0].task;
    let orig_gen = progs[0].generation;
    let first_hold = asking_in_conversation(&lab, lab.chat().id());

    assert_eq!(
        lab.machine.run(lab.chat().move_program(host)).unwrap(),
        MoveOutcome::Moved
    );
    lab.machine.work();
    assert_eq!(lab.transcript().last().unwrap(), "model parent moved on");

    // Newer generation + sibling one-way send to main!
    lab.say("second turn spawns helper");
    assert_eq!(asking_in_conversation(&lab, lab.chat().id()), first_hold);

    // 12 crashes & reopens while nested hold waits!
    let mut lab = lab;
    for _ in 0..12 {
        lab = lab.crash([Turn::say("final after hold")]);
        assert_eq!(asking_in_conversation(&lab, lab.chat().id()), first_hold);
    }

    // Approve first hold -> program advances to second nested hold (`step1+gate`)!
    allow_on(&lab, lab.chat().id(), first_hold);
    let second_hold = asking_in_conversation(&lab, lab.chat().id());
    assert_ne!(second_hold, first_hold);
    allow_on(&lab, lab.chat().id(), second_hold);

    // Every nested call entry recorded the ORIGINAL generation `orig_gen`!
    let nested_gens: Vec<TaskId> = lab
        .entries()
        .into_iter()
        .filter_map(|e| match Note::of(&e) {
            Some(Note::Nested { generation, .. }) => Some(generation),
            _ => None,
        })
        .collect();
    assert_eq!(nested_gens.len(), 3, "{nested_gens:?}");
    assert!(
        nested_gens.iter().all(|g| *g == orig_gen),
        "all nested entries must keep original generation {orig_gen}: {nested_gens:?}"
    );
    // Earlier effects never repeated.
    assert_eq!(
        log(&lab),
        vec!["step1 began", "gate began", "step1+gate began"]
    );
    assert!(
        lab.transcript()
            .iter()
            .any(|l| l.contains(&format!("background as {host}")) && l.contains("step1+gate"))
    );
}

// =========================================================================
// 2. Stop parent before and after Move + Stop program alone
// =========================================================================

#[test]
fn stop_parent_before_and_after_move_and_stop_program_scope() {
    // --- A: Stop parent BEFORE Move aborts foreground host and its nested calls ---
    let lab = Lab::with(
        with_movable,
        [Turn::call(
            "p",
            "codemode",
            json!({ "code": "console.log('so far'); return await tools.nap({ text: 'fg-work', takes: 500 })" }),
        )],
    );
    free_all(&lab);
    let sub = lab.say("go");
    assert_eq!(log(&lab), vec!["fg-work began"]);
    let host = programs_of(&lab, lab.chat().id())[0].task;

    lab.machine.run(lab.chat().abort()).unwrap();
    lab.machine.work();
    assert_eq!(lab.why(sub).0, "aborted");
    assert_eq!(log(&lab), vec!["fg-work began", "fg-work stopped"]);
    assert!(programs_of(&lab, lab.chat().id()).is_empty());
    assert!(matches!(
        task_state_of(&lab, host),
        TaskState::Terminal { .. }
    ));
    let last = lab.transcript().pop().unwrap();
    assert!(
        last.starts_with("tool#p error so far\n + codemode was aborted."),
        "{last}"
    );

    // --- B: Stop parent AFTER Move preserves moved program and its holds ---
    let lab = Lab::with(
        with_movable,
        [
            Turn::call(
                "p",
                "codemode",
                json!({ "code": "return await tools.echo({ text: 'bg-survive' })" }),
            ),
            Turn::say("moved"),
            nap("slow-parent", "parent-nap", 5000),
            Turn::say("heard survivor"),
        ],
    );
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "nap".into()]));
    lab.say("turn 1");
    let host = programs_of(&lab, lab.chat().id())[0].task;
    let hold = asking_in_conversation(&lab, lab.chat().id());
    assert_eq!(
        lab.machine.run(lab.chat().move_program(host)).unwrap(),
        MoveOutcome::Moved
    );
    lab.machine.work();

    // Start turn 2 on parent and abort it!
    let turn2 = lab.say("turn 2");
    lab.machine.run(lab.chat().abort()).unwrap();
    lab.machine.work();
    assert_eq!(lab.why(turn2).0, "aborted");

    // Moved program and its nested hold are untouched!
    assert_eq!(programs_of(&lab, lab.chat().id()).len(), 1);
    assert_eq!(asking_in_conversation(&lab, lab.chat().id()), hold);
    allow_on(&lab, lab.chat().id(), hold);
    assert!(
        lab.transcript()
            .iter()
            .any(|l| l.contains(&format!("background as {host}")) && l.contains("bg-survive"))
    );

    // --- C: Stop background program alone records interruption without waking parent,
    // preserves waited & `once` agents, and leaves parent approval with same call ID alone! ---
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "p",
                    "codemode",
                    json!({
                        "code": r#"
                            const w = await tools.agent({ name: "OnceWorker", task: "[actor:OnceWorker] check", once: true });
                            return w;
                        "#,
                        "background": true,
                        "description": "spawn once worker"
                    }),
                )
                .and_call("c", "echo", json!({ "text": "parent-c" })),
                Turn::say("parent done"),
            ],
        ),
        (
            "OnceWorker",
            vec![
                Turn::call("c", "echo", json!({ "text": "worker-c" })),
                Turn::say("worker finished cleanly"),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "agent".into()]));
    lab.say("start both");

    let host = lab.live(lab.chat().id()).programs[0].task;
    let parent_hold = lab
        .live(lab.chat().id())
        .tools
        .iter()
        .find(|s| s.call == "c" && s.status == SlotStatus::Asking)
        .unwrap()
        .task;
    let worker = id_of(&lab.agents(false)[0]);
    let worker_hold = lab.asking(worker);

    // Approve parent's own "c" first so parent becomes idle (proving stop_program does NOT wake parent!).
    lab.allow(lab.chat().id(), parent_hold);
    assert_eq!(
        lab.history(lab.chat().id()).last().unwrap(),
        "model parent done"
    );
    let main_reqs = || {
        lab.provider
            .requests
            .borrow()
            .iter()
            .filter(|r| RoutedProvider::route(r) == "main")
            .count()
    };
    let reqs_before_stop = main_reqs();

    // Stop ONLY the background program!
    assert!(lab.machine.run(lab.chat().stop_program(host)).unwrap());
    lab.machine.work();

    // Parent was NOT woken (no new model request on main!), yet interruption entry was recorded in log!
    assert_eq!(main_reqs(), reqs_before_stop);
    let main_hist = lab.history(lab.chat().id());
    assert!(
        main_hist
            .iter()
            .any(|l| l.contains(&format!("background as {host}")) && l.contains("was stopped")),
        "{main_hist:?}"
    );
    assert!(lab.live(lab.chat().id()).programs.is_empty());

    // OnceWorker STILL survived with its hold intact, finishes cleanly, and auto-archives (`once: true`)!
    assert_eq!(lab.asking(worker), worker_hold);
    lab.allow(worker, worker_hold);
    assert_eq!(
        lab.history(worker).last().unwrap(),
        "model worker finished cleanly"
    );
    assert!(lab.agents(false).is_empty());
    assert!(lab.agents(true)[0].archived);
    // Parent was STILL not woken!
    assert_eq!(main_reqs(), reqs_before_stop);
}

// =========================================================================
// 3. VM Parking while waiting on parked subagents / nested holds / bindings
// =========================================================================

#[test]
fn vm_parking_releases_vm_on_parked_subagents_and_holds_and_resumes_cleanly() {
    assert_eq!(active_vms(), 0);

    // --- Part 1: Program waits on a parked waited subagent (both foreground & moved) ---
    let code = r#"
        const pre = await tools.look({ text: "before-park" });
        const worker = await tools.agent({ name: "Deep", task: "[actor:Deep] inspect", wait: true });
        return `${pre}:${worker.text}`;
    "#;
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "p",
                    "codemode",
                    json!({ "code": code, "description": "parked subagent waiter" }),
                ),
                Turn::say("moved while parked"),
                Turn::say("got parked result"),
            ],
        ),
        (
            "Deep",
            vec![
                Turn::call("c", "echo", json!({ "text": "deep-gate" })),
                Turn::say("deep answer"),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "agent".into(), "look".into()]));
    lab.say("start");

    let host = lab.live(lab.chat().id()).programs[0].task;
    let deep = id_of(&lab.agents(false)[0]);
    let deep_hold = lab.asking(deep);

    // VM MUST be parked immediately while waiting on the parked `AwaitAgent` nested call!
    assert_eq!(
        active_vms(),
        0,
        "PsychoScript VM must be dropped while program waits on parked subagent"
    );
    let state = lab
        .machine
        .run(lab.agent.session().read(move |r| r.task(host)))
        .unwrap()
        .unwrap()
        .state;
    assert!(
        matches!(state, TaskState::Waiting { .. }),
        "program host must be in kernel TaskState::Waiting (At::Rest), got {state:?}"
    );

    // Move while parked -> VM stays parked (0 VMs!), launcher releases cleanly!
    assert_eq!(
        lab.machine.run(lab.chat().move_program(host)).unwrap(),
        MoveOutcome::Moved
    );
    lab.machine.work();
    assert_eq!(active_vms(), 0);
    assert_eq!(
        lab.history(lab.chat().id()).last().unwrap(),
        "model moved while parked"
    );

    // Wake subagent -> program resumes from At::Rest, replays without repeating "before-park",
    // completes, and drops VM back to 0!
    lab.allow(deep, deep_hold);
    assert_eq!(active_vms(), 0);
    assert_eq!(
        *lab.record.tools.borrow(),
        vec!["before-park began", "deep-gate began"]
    );
    let main_hist = lab.history(lab.chat().id());
    assert!(
        main_hist
            .iter()
            .any(|l| l.contains(&format!("background as {host}"))
                && l.contains("before-park:deep answer")),
        "{main_hist:?}"
    );
    assert_eq!(main_hist.last().unwrap(), "model got parked result");

    // --- Part 2: Program waits on a deferred host binding (`At::AwaitBind`) and a nested hold (`At::Decide`) ---
    let lab = Lab::with(
        with_movable_deferred,
        [
            Turn::call(
                "p",
                "codemode",
                json!({
                    "code": r#"
                        const spawned = await tools.agent({ name: "BoundChild", task: "hi" });
                        const echo = await tools.echo({ text: "after-bind" });
                        return `${spawned.name}:${echo}`;
                    "#
                }),
            ),
            Turn::say("child ok"),
            Turn::say("main ok"),
        ],
    );
    free_codemode_and_agent(&lab);
    lab.say("go");

    let host = programs_of(&lab, lab.chat().id())[0].task;
    // Waiting on At::AwaitBind -> parked with 0 active VMs!
    assert_eq!(active_vms(), 0);
    assert!(matches!(
        task_state_of(&lab, host),
        TaskState::Waiting { .. }
    ));

    // Bind the child -> program wakes, reaches nested `echo` in At::Decide, and parks AGAIN!
    let pending = lab
        .machine
        .run(lab.agent.pending_bindings(lab.chat().id()))
        .unwrap();
    assert_eq!(pending.len(), 1);
    lab.machine
        .run(lab.agent.bind_agent(
            pending[0].root,
            pending[0].agent,
            &pending[0].request,
            BindDecision::Bound {
                session: Some("s-bound".into()),
                anchor: None,
            },
        ))
        .unwrap();
    lab.machine.work();

    assert_eq!(active_vms(), 0);
    assert!(matches!(
        task_state_of(&lab, host),
        TaskState::Waiting { .. }
    ));
    let echo_hold = asking_in_conversation(&lab, lab.chat().id());

    // Crash & reopen while parked -> still 0 VMs, still Waiting!
    let lab = lab.crash([Turn::say("main ok")]);
    assert_eq!(active_vms(), 0);
    assert!(matches!(
        task_state_of(&lab, host),
        TaskState::Waiting { .. }
    ));

    allow_on(&lab, lab.chat().id(), echo_hold);
    assert_eq!(active_vms(), 0);
    assert!(
        lab.transcript()
            .iter()
            .any(|l| l == "tool#p BoundChild:after-bind")
    );
}

// =========================================================================
// 4. Explicit Stop Preview & Group Stop (recursive, shared turns, personal turns, pre-queue)
// =========================================================================

#[test]
fn stop_preview_and_group_stop_preserve_personal_turns_require_shared_confirmation_and_never_archive()
 {
    // --- Case A: Recursive originating requests (P -> Alpha -> Gamma), shared turn with Beta,
    // personal follow-up in Inbox, and never archiving ---
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "p",
                    "codemode",
                    json!({
                        "code": r#"
                            const r = await tools.agent({
                                name: "Alpha",
                                task: "[actor:Alpha] spawn gamma",
                                once: true
                            });
                            return r;
                        "#,
                        "background": true,
                        "description": "recursive tree"
                    }),
                )
                .and_call(
                    "sBeta",
                    "agent",
                    json!({ "name": "Beta", "task": "[actor:Beta] ping alpha" }),
                ),
                Turn::say("main idle"),
                Turn::say("main got beta report"),
            ],
        ),
        (
            "Alpha",
            vec![
                Turn::call(
                    "g",
                    "agent",
                    json!({ "name": "Gamma", "task": "[actor:Gamma] leaf work", "wait": true }),
                ),
                Turn::say("alpha answered beta"),
                Turn::say("alpha answered personal follow-up"),
            ],
        ),
        (
            "Gamma",
            vec![
                Turn::call("c", "echo", json!({ "text": "gamma-gate" })),
                Turn::say("gamma done"),
            ],
        ),
        (
            "Beta",
            vec![
                Turn::call(
                    "b-send",
                    "agent",
                    json!({ "action": "send", "to": "Alpha", "message": "[actor:Alpha] from beta" }),
                ),
                Turn::say("beta waiting"),
                Turn::say("beta heard alpha stop"),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "agent".into()]));
    lab.say("launch tree");

    let host = lab.live(lab.chat().id()).programs[0].task;
    let agents = lab.agents(false);
    let alpha = id_of(agents.iter().find(|a| a.name == "Alpha").unwrap());
    let beta = id_of(agents.iter().find(|a| a.name == "Beta").unwrap());
    let gamma = id_of(agents.iter().find(|a| a.name == "Gamma").unwrap());
    let _gamma_hold = lab.asking(gamma);

    // Queue a personal follow-up on Alpha while Alpha is waiting on Gamma!
    let personal_sub = lab
        .machine
        .run(
            lab.agent
                .conversation(alpha)
                .submit(Input::text("personal follow-up")),
        )
        .unwrap();
    lab.machine.work();

    // Preview stopping Program P:
    // - Alpha is running P's turn (and Beta's message is queued in Alpha's Inbox, not yet in Alpha's run!)
    // - Gamma is running Alpha's recursive originating request!
    let preview = lab
        .machine
        .run(lab.agent.preview_stop(StopScope::Program {
            conversation: lab.chat().id(),
            program: host,
        }))
        .unwrap();
    assert_eq!(preview.programs.len(), 1);
    assert_eq!(preview.programs[0].task, host);
    let alpha_preview = preview
        .agents
        .iter()
        .find(|a| a.conversation == alpha)
        .expect("Alpha in preview");
    let gamma_preview = preview
        .agents
        .iter()
        .find(|a| a.conversation == gamma)
        .expect("Gamma recursively in preview");
    assert!(
        !preview.agents.iter().any(|a| a.conversation == beta),
        "unrelated Beta must not be in P's preview"
    );

    // Execute confirmed stop of P + Alpha + Gamma!
    let res = lab
        .machine
        .run(lab.agent.stop_with_agents(StopSelection {
            scope: StopScope::Program {
                conversation: lab.chat().id(),
                program: host,
            },
            agents: vec![
                ConfirmedAgentStop {
                    conversation: alpha,
                    operation: alpha_preview.operation.clone(),
                    allow_shared: false,
                },
                ConfirmedAgentStop {
                    conversation: gamma,
                    operation: gamma_preview.operation.clone(),
                    allow_shared: false,
                },
            ],
        }))
        .unwrap();
    lab.machine.work();

    assert!(res.stopped_primary);
    assert!(res.stopped_agents.contains(&alpha));
    assert!(res.stopped_agents.contains(&gamma));
    assert!(res.skipped.is_empty());

    // Stop NEVER archives (even though Alpha was `once: true`!).
    let after_agents = lab.agents(false);
    assert!(
        after_agents
            .iter()
            .any(|a| a.name == "Alpha" && !a.archived),
        "Stop must never archive Alpha: {after_agents:?}"
    );
    assert!(
        after_agents
            .iter()
            .any(|a| a.name == "Gamma" && !a.archived),
        "Stop must never archive Gamma: {after_agents:?}"
    );

    // Alpha's personal follow-up AND Beta's queued message SURVIVED and ran on Alpha's next turn!
    let personal_rec = lab
        .machine
        .run(lab.agent.conversation(alpha).wait_for(personal_sub))
        .unwrap();
    assert!(
        matches!(
            personal_rec.progress,
            attnx_kernel::SubmissionProgress::Input(attnx_kernel::InputProgress::Done { .. })
        ),
        "personal follow-up must survive group stop and be answered: {personal_rec:?}"
    );
    let alpha_hist = lab.history(alpha);
    assert!(
        alpha_hist
            .iter()
            .any(|l| l == "model alpha answered personal follow-up"),
        "{alpha_hist:?}"
    );
    // Beta received Alpha's answer (Beta's message was never dropped or silenced!).
    let beta_hist = lab.history(beta);
    assert!(
        beta_hist.iter().any(|l| l.contains("alpha answered beta")),
        "{beta_hist:?}"
    );

    // --- Case B: Shared active turn (P + person steer in SAME turn) requires allow_shared: true,
    // and a personal LATER turn is excluded from preview & skipped if stale! ---
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "p",
                    "codemode",
                    json!({
                        "code": r#"return await tools.agent({ name: "Shared", task: "[actor:Shared] work", wait: true })"#,
                        "background": true
                    }),
                ),
                Turn::say("main idle"),
            ],
        ),
        (
            "Shared",
            vec![
                Turn::call("t1", "echo", json!({ "text": "round1" })),
                Turn::call("t2", "echo", json!({ "text": "round2" })),
                Turn::say("shared done"),
                Turn::call("p1", "echo", json!({ "text": "personal-gate" })),
                Turn::say("personal turn done"),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "agent".into()]));
    lab.say("go");
    let host = lab.live(lab.chat().id()).programs[0].task;
    let shared = id_of(&lab.agents(false)[0]);
    let r1_hold = lab.asking(shared);

    // Person sends a STEER while Shared is in round 1; approve round 1 so the steer joins the SAME active turn!
    lab.machine
        .run(
            lab.agent
                .conversation(shared)
                .submit(Input::text("person steer").steer()),
        )
        .unwrap();
    lab.allow(shared, r1_hold);
    let r2_hold = lab.asking(shared);

    // Preview MUST name `StopSender::User` in `other_senders`!
    let preview = lab
        .machine
        .run(lab.agent.preview_stop(StopScope::Program {
            conversation: lab.chat().id(),
            program: host,
        }))
        .unwrap();
    let shared_prev = preview
        .agents
        .iter()
        .find(|a| a.conversation == shared)
        .expect("Shared in preview");
    assert!(
        shared_prev.other_senders.contains(&StopSender::User),
        "shared turn must name User in other_senders: {shared_prev:?}"
    );

    // Without `allow_shared: true`, Shared is skipped (`SharedTurnNeedsSelection`) and stays alive!
    let res = lab
        .machine
        .run(lab.agent.stop_with_agents(StopSelection {
            scope: StopScope::Program {
                conversation: lab.chat().id(),
                program: host,
            },
            agents: vec![ConfirmedAgentStop {
                conversation: shared,
                operation: shared_prev.operation.clone(),
                allow_shared: false,
            }],
        }))
        .unwrap();
    lab.machine.work();
    assert!(res.stopped_primary);
    assert!(res.stopped_agents.is_empty());
    assert_eq!(
        res.skipped,
        vec![SkippedStop {
            conversation: shared,
            reason: SkippedStopReason::SharedTurnNeedsSelection,
        }]
    );

    // Let Shared finish its original turn, then start a LATER personal turn!
    lab.allow(shared, r2_hold);
    assert_eq!(lab.history(shared).last().unwrap(), "model shared done");

    lab.machine
        .run(
            lab.agent
                .conversation(shared)
                .submit(Input::text("later personal question")),
        )
        .unwrap();
    lab.machine.work();
    let personal_hold = lab.asking(shared);

    // Preview of P (or stale StopSelection) MUST NOT include or touch the later personal turn!
    let stale_res = lab
        .machine
        .run(lab.agent.stop_with_agents(StopSelection {
            scope: StopScope::Program {
                conversation: lab.chat().id(),
                program: host,
            },
            agents: vec![ConfirmedAgentStop {
                conversation: shared,
                operation: shared_prev.operation.clone(),
                allow_shared: true,
            }],
        }))
        .unwrap();
    lab.machine.work();
    assert_eq!(
        stale_res.skipped,
        vec![SkippedStop {
            conversation: shared,
            reason: SkippedStopReason::Stale,
        }]
    );
    // Personal turn is STILL alive and completes cleanly!
    assert_eq!(lab.asking(shared), personal_hold);
    lab.allow(shared, personal_hold);
    assert_eq!(
        lab.history(shared).last().unwrap(),
        "model personal turn done"
    );

    // --- Case C: Pre-queue carrier in `Bind` is previewed and cancelled cleanly ---
    let lab = RoutedLab::new_with(
        AgentBinding::Deferred,
        [
            (
                "main",
                vec![
                    Turn::call(
                        "p",
                        "codemode",
                        json!({
                            "code": r#"return await tools.agent({ name: "Unbound", task: "[actor:Unbound] must never run", wait: true })"#,
                            "background": true
                        }),
                    ),
                    Turn::say("main idle"),
                ],
            ),
            ("Unbound", vec![Turn::say("BUG ran after stop")]),
        ],
    );
    lab.configure(|s| s.free_tools = None);
    lab.say("go");
    let host = lab.live(lab.chat().id()).programs[0].task;
    let unbound = id_of(&lab.agents(false)[0]);
    let preview = lab
        .machine
        .run(lab.agent.preview_stop(StopScope::Program {
            conversation: lab.chat().id(),
            program: host,
        }))
        .unwrap();
    let unbound_prev = preview
        .agents
        .iter()
        .find(|a| a.conversation == unbound)
        .expect("pre-queue Unbound must appear in preview");
    assert!(matches!(
        unbound_prev.operation,
        StopOperation::PendingRequests { .. }
    ));

    let res = lab
        .machine
        .run(lab.agent.stop_with_agents(StopSelection {
            scope: StopScope::Program {
                conversation: lab.chat().id(),
                program: host,
            },
            agents: vec![ConfirmedAgentStop {
                conversation: unbound,
                operation: unbound_prev.operation.clone(),
                allow_shared: false,
            }],
        }))
        .unwrap();
    lab.machine.work();
    assert!(res.stopped_primary);
    assert_eq!(res.stopped_agents, vec![unbound]);

    // Even if host later delivers BindDecision::Bound, Unbound MUST NOT run!
    let pending = lab
        .machine
        .run(lab.agent.pending_bindings(lab.chat().id()))
        .unwrap();
    if let Some(p) = pending.first() {
        let _ = lab.machine.run(lab.agent.bind_agent(
            p.root,
            p.agent,
            &p.request,
            BindDecision::Bound {
                session: Some("late".into()),
                anchor: None,
            },
        ));
        lab.machine.work();
    }
    assert!(
        lab.history(unbound).is_empty(),
        "stopped pre-queue agent must never run: {:?}",
        lab.history(unbound)
    );
}

// =========================================================================
// 5. L2 invariants: `would_cycle` across moved programs & `runs::is_notice`
// =========================================================================

#[test]
fn would_cycle_sees_moved_programs_and_program_reports_survive_parent_stop_and_failure() {
    // --- A: `would_cycle` sees a wait edge inside a program that left the foreground ---
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "sA",
                    "agent",
                    json!({ "name": "Alpha", "task": "[actor:Alpha] wait on beta" }),
                )
                .and_call(
                    "sB",
                    "agent",
                    json!({ "name": "Beta", "task": "[actor:Beta] hold" }),
                ),
                Turn::say("main idle"),
            ],
        ),
        (
            "Alpha",
            vec![
                Turn::call(
                    "p",
                    "codemode",
                    json!({
                        "code": r#"return await tools.agent({ action: "send", to: "Beta", message: "[actor:Beta] waiting on you", wait: true })"#
                    }),
                ),
                Turn::say("alpha moved"),
                Turn::say("alpha done"),
            ],
        ),
        (
            "Beta",
            vec![
                Turn::call("hold", "echo", json!({ "text": "beta-gate" })),
                Turn::call(
                    "cyc",
                    "agent",
                    json!({ "action": "send", "to": "Alpha", "message": "[actor:Alpha] cycle", "wait": true }),
                ),
                Turn::say("beta finished after cycle rejected"),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "agent".into()]));
    lab.say("start siblings");
    let agents = lab.agents(false);
    let alpha = id_of(agents.iter().find(|a| a.name == "Alpha").unwrap());
    let beta = id_of(agents.iter().find(|a| a.name == "Beta").unwrap());
    let alpha_prog = lab.live(alpha).programs[0].task;
    let beta_hold = lab.asking(beta);

    // Move Alpha's program out of the foreground BEFORE Beta tries to wait on Alpha!
    assert_eq!(
        lab.machine
            .run(lab.agent.conversation(alpha).move_program(alpha_prog))
            .unwrap(),
        MoveOutcome::Moved
    );
    lab.machine.work();
    assert_eq!(lab.history(alpha).last().unwrap(), "model alpha moved");

    // Approve Beta's gate -> Beta tries `send(Alpha, wait: true)` -> MUST be rejected as a cycle!
    lab.allow(beta, beta_hold);
    let beta_hist = lab.history(beta);
    assert!(
        beta_hist
            .iter()
            .any(|l| l.starts_with("tool#cyc error") && l.contains("wait cycle")),
        "moved program wait edge must stay visible to would_cycle: {beta_hist:?}"
    );

    // --- B: Detached program report (`Ask::Hear`) survives parent stop without being dropped ---
    let lab = Lab::with(
        with_movable,
        [
            Turn::call(
                "bg",
                "codemode",
                json!({
                    "code": "return await tools.echo({ text: 'important-result' })",
                    "background": true,
                    "description": "important"
                }),
            ),
            Turn::say("started bg"),
            nap("n", "slow-turn", 5000),
            Turn::say("saw report on next turn"),
        ],
    );
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "nap".into()]));
    lab.say("turn 1");
    let host = programs_of(&lab, lab.chat().id())[0].task;
    let bg_hold = asking_in_conversation(&lab, lab.chat().id());

    // Start turn 2 (blocking on slow nap), complete bg program while turn 2 runs so Ask::Hear
    // queues in Inbox, then ABORT turn 2!
    let turn2 = lab.say("turn 2");
    allow_on(&lab, lab.chat().id(), bg_hold);
    lab.machine.run(lab.chat().abort()).unwrap();
    lab.machine.work();
    assert_eq!(lab.why(turn2).0, "aborted");

    // The Ask::Hear notice MUST have joined the conversation log (never dropped!).
    let tx = lab.transcript();
    assert!(
        tx.iter().any(|l| l.contains(&format!("background as {host}"))
            && l.contains("important-result")),
        "detached program report must survive parent stop via is_notice: {tx:?}"
    );
    // And on the next user turn, the model sees it in its request!
    lab.say("turn 3");
    assert!(
        lab.seen().iter().any(|l| l.contains("important-result")),
        "next model turn must see preserved background report: {:?}",
        lab.seen()
    );
}

// =========================================================================
// 6. Atomic Store Conflict Rejection (`fresh.diff` + full matrix)
// =========================================================================

fn run_overlap(late_write: &str, fresh_overwrite: bool) -> (Lab, Vec<String>) {
    let initial = Turn::call(
        "seed",
        "codemode",
        json!({ "code": "store('answer', 'initial')" }),
    );
    let pair = Turn::call(
        "late",
        "codemode",
        json!({ "code": format!(
            "const v = load('answer'); await tools.echo({{ text: 'slow ' + v }}); store('other', 'new'); {late_write}; return 'result still available'"
        ) }),
    )
    .and_call(
        "early",
        "codemode",
        json!({ "code": "await tools.echo({ text: 'fast' }); store('answer', 'newer')" }),
    );
    let lab = Lab::with(with_movable, [initial, pair]);
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into()]));
    lab.say("go");
    let progs = programs_of(&lab, lab.chat().id());
    let approval = |call_id: &str| {
        progs
            .iter()
            .find(|p| p.call == call_id)
            .unwrap()
            .slots
            .iter()
            .find(|s| s.status == SlotStatus::Asking)
            .unwrap()
            .task
    };
    let early_task = approval("early");
    let late_task = approval("late");

    allow_on(&lab, lab.chat().id(), early_task);

    let read = Turn::call(
        "read",
        "codemode",
        json!({ "code": "return JSON.stringify([load('answer'), load('other')])" }),
    );
    let mut after = vec![read];
    if fresh_overwrite {
        after.extend([
            Turn::call(
                "revise",
                "codemode",
                json!({ "code": "if (load('answer') !== 'newer') throw Error('review needed'); store('answer', 'revised'); return 'chose to overwrite'" }),
            ),
            Turn::call(
                "check",
                "codemode",
                json!({ "code": "return JSON.stringify([load('answer'), load('other')])" }),
            ),
        ]);
    }
    after.push(Turn::say("done"));
    let lab = lab.crash(after);
    allow_on(&lab, lab.chat().id(), late_task);
    let lines = lab.transcript();
    assert_eq!(log(&lab), vec!["fast began", "slow initial began"]);
    assert_eq!(lines.last().unwrap(), "model done");
    (lab, lines)
}

#[test]
fn stale_save_conflict_rejects_atomically_and_fresh_program_can_deliberately_overwrite() {
    // 1. Conflicting update & conflicting delete both fail atomically (`fresh.diff`)
    for last in ["store('answer', 'stale')", "store('answer', undefined)"] {
        let (_lab, lines) = run_overlap(last, false);
        assert!(
            lines.contains(&r#"tool#read ["newer",null]"#.to_owned()),
            "{lines:?}"
        );
        let late_line = lines
            .iter()
            .find(|l| l.starts_with("tool#late error"))
            .expect("late call must fail on conflict");
        assert!(late_line.contains("result still available"), "{late_line}");
        assert!(late_line.contains("Key \"answer\" changed"), "{late_line}");
        assert!(late_line.contains("\"saved\":false"), "{late_line}");
        assert!(late_line.contains("\"current\":\"newer\""), "{late_line}");
    }

    // 2. Disjoint (unrelated keys) and same-value writes succeed!
    for last in ["", "store('answer', 'newer')"] {
        let (_lab, lines) = run_overlap(last, false);
        assert!(
            lines.contains(&r#"tool#read ["newer","new"]"#.to_owned()),
            "{lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l == "tool#late result still available"),
            "{lines:?}"
        );
    }

    // 3. Fresh program reads `["newer", null]`, checks baseline, and deliberately overwrites without replaying effects!
    let (_lab, lines) = run_overlap("store('answer', 'stale')", true);
    assert!(
        lines.contains(&r#"tool#read ["newer",null]"#.to_owned()),
        "{lines:?}"
    );
    assert!(
        lines.contains(&"tool#revise chose to overwrite".to_owned()),
        "{lines:?}"
    );
    assert!(
        lines.contains(&r#"tool#check ["revised",null]"#.to_owned()),
        "{lines:?}"
    );
}

#[test]
fn store_conflicts_cover_null_vs_absence_oversized_load_hint_size_failure_background_and_forks() {
    // --- A: JSON null vs absence (`missing: true` vs `current: null`) & oversized conflict `load` hint ---
    let seed = Turn::call(
        "s0",
        "codemode",
        json!({ "code": "store('was_null', null); store('was_absent_check', 1); store('huge', 'small')" }),
    );
    let race = Turn::call(
        "late",
        "codemode",
        json!({
            "code": r#"
                await tools.echo({ text: "late-null-race" });
                store("was_null", "from-late");
                store("became_null", undefined);
                store("huge", "late-huge");
                store("clean_key", "must-not-save");
                return "late-return";
            "#,
            "background": true,
            "description": "bg conflict test"
        }),
    )
    .and_call(
        "early",
        "codemode",
        json!({
            "code": r#"
                store("was_null", undefined);
                store("became_null", null);
                store("huge", "X".repeat(10_000));
                return "early-done";
            "#
        }),
    );
    let check = Turn::call(
        "chk",
        "codemode",
        json!({ "code": "return JSON.stringify([load('was_null') === undefined, load('became_null') === null, load('clean_key') === undefined])" }),
    );
    let lab = Lab::with(
        with_movable,
        [
            seed,
            race,
            Turn::say("moved on"),
            check,
            Turn::say("verified"),
        ],
    );
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into()]));
    lab.say("start");
    let host = programs_of(&lab, lab.chat().id())[0].task;
    let hold = asking_in_conversation(&lab, lab.chat().id());
    allow_on(&lab, lab.chat().id(), hold);

    let tx = lab.transcript();
    let report = tx
        .iter()
        .find(|l| l.contains(&format!("background as {host}")) && l.contains("has ended"))
        .expect("background program conflict report");
    assert!(report.contains("late-return"), "{report}");
    assert!(report.contains("\"saved\":false"), "{report}");
    // `was_null` was deleted -> explicit `"missing":true` marker (NOT `"current":null`)!
    assert!(
        report.contains(r#"{"key":"was_null","missing":true}"#),
        "deleted key must report missing:true: {report}"
    );
    // `became_null` became JSON `null` -> explicit `"current":null`!
    assert!(
        report.contains(r#"{"key":"became_null","current":null}"#),
        "JSON null key must report current:null: {report}"
    );
    // `huge` (10 KB > 4 KB budget) -> `"tooLarge":true` with `load("huge")` hint!
    assert!(
        report.contains(r#""key":"huge""#)
            && report.contains(r#""tooLarge":true"#)
            && report.contains("load("),
        "oversized conflict must ask to load: {report}"
    );
    // Atomic rejection: `clean_key` was NOT saved!
    assert!(
        tx.contains(&"tool#chk [true,true,true]".to_owned()),
        "{tx:?}"
    );

    // --- B: Size failure (> 1 MiB merged across concurrent movable programs) saves nothing ---
    let heavy = |prefix: &str, text: &str| {
        format!(
            r#"await tools.echo({{ text: "{text}" }}); const v = "x".repeat(200_000); store("{prefix}1", v); store("{prefix}2", v); store("{prefix}3", v); return "{prefix}""#
        )
    };
    let lab = Lab::with(
        with_movable,
        [
            Turn::call("a", "codemode", json!({ "code": heavy("a", "first") })).and_call(
                "b",
                "codemode",
                json!({ "code": heavy("b", "second") }),
            ),
            Turn::call(
                "chk",
                "codemode",
                json!({ "code": "return JSON.stringify([Boolean(load('a1')), Boolean(load('b1'))])" }),
            ),
            Turn::say("size checked"),
        ],
    );
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into()]));
    lab.say("size race");
    let progs = programs_of(&lab, lab.chat().id());
    let a_hold = progs.iter().find(|p| p.call == "a").unwrap().slots[0].task;
    let b_hold = progs.iter().find(|p| p.call == "b").unwrap().slots[0].task;
    allow_on(&lab, lab.chat().id(), a_hold);
    allow_on(&lab, lab.chat().id(), b_hold);
    let tx = lab.transcript();
    assert!(tx.iter().any(|l| l == "tool#a a"), "{tx:?}");
    assert!(
        tx.iter()
            .any(|l| l.starts_with("tool#b error") && l.contains("Could not save stored values")),
        "{tx:?}"
    );
    assert!(tx.contains(&"tool#chk [true,false]".to_owned()), "{tx:?}");

    // --- C: Fork boundary & subagent Store isolation (each conversation owns its store) ---
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "s",
                    "codemode",
                    json!({ "code": "store('k', 'parent-v1'); return 'seeded'" }),
                ),
                Turn::say("seeded turn 1"),
                Turn::call(
                    "sp",
                    "agent",
                    json!({ "name": "ForkChild", "task": "[actor:ForkChild] edit store", "context": "fork", "wait": true }),
                ),
                Turn::call(
                    "chk",
                    "codemode",
                    json!({ "code": "store('k', 'parent-v2'); return load('k')" }),
                ),
                Turn::say("isolated ok"),
            ],
        ),
        (
            "ForkChild",
            vec![
                Turn::call(
                    "cs",
                    "codemode",
                    json!({ "code": "const before = load('k'); store('k', 'child-v1'); return before + '->' + load('k')" }),
                ),
                Turn::say("child store done"),
            ],
        ),
    ]);
    lab.say("seed turn 1");
    lab.say("check isolation");
    let main_hist = lab.history(lab.chat().id());
    let child = id_of(&lab.agents(false)[0]);
    let child_hist = lab.history(child);
    assert!(
        child_hist
            .iter()
            .any(|l| l == "tool#cs parent-v1->child-v1"),
        "{child_hist:?}"
    );
    assert!(
        main_hist.iter().any(|l| l == "tool#chk parent-v2"),
        "child store write must not conflict with parent store: {main_hist:?}"
    );
}

// =========================================================================
// 7. Whole-family `Session::close` + clean Resume, Fork, and `stop_others`
// =========================================================================

#[test]
fn session_close_with_active_and_moved_programs_resumes_cleanly_without_repeating_effects() {
    // --- A: Active foreground program + moved background program + subagent hold + queued follow-up ---
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "bg",
                    "codemode",
                    json!({
                        "code": r#"
                            const pre = await tools.look({ text: "bg-once" });
                            const child = await tools.agent({ name: "Worker", task: "[actor:Worker] check", wait: true });
                            return `${pre}+${child.text}`;
                        "#,
                        "background": true,
                        "description": "moved worker"
                    }),
                )
                .and_call(
                    "fg",
                    "codemode",
                    json!({ "code": "return await tools.echo({ text: 'fg-hold' })" }),
                ),
                Turn::say("turn 1 done"),
                Turn::say("follow-up done"),
                Turn::say("heard bg after resume"),
            ],
        ),
        (
            "Worker",
            vec![
                Turn::call("wc", "echo", json!({ "text": "worker-hold" })),
                Turn::say("worker answer"),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "agent".into(), "look".into()]));
    lab.say("start family");

    let progs = lab.live(lab.chat().id()).programs;
    let bg_host = progs
        .iter()
        .find(|p| p.state == ProgramState::Background)
        .unwrap()
        .task;
    let fg_host = progs
        .iter()
        .find(|p| p.state == ProgramState::Foreground)
        .unwrap()
        .task;
    let fg_hold = progs.iter().find(|p| p.task == fg_host).unwrap().slots[0].task;
    let worker = id_of(&lab.agents(false)[0]);
    let worker_hold = lab.asking(worker);

    let followup = Input::text("queued follow-up").request_id("req-followup");
    let ticket = lab
        .machine
        .run(lab.chat().submit(followup.clone()))
        .unwrap();
    lab.machine.work();

    // Whole-family `Session::close()`!
    lab.machine.run(lab.agent.session().close()).unwrap();
    lab.machine.work();

    // Closed session refuses new inputs, decisions, moves, and stops.
    assert!(
        lab.machine
            .run(lab.chat().submit(Input::text("rejected")))
            .is_err()
    );
    assert!(
        lab.machine
            .run(lab.chat().decide(fg_hold, Decision::Allow))
            .is_err()
    );
    assert!(lab.machine.run(lab.chat().move_program(fg_host)).is_err());
    assert!(lab.machine.run(lab.chat().stop_program(bg_host)).is_err());

    // Clean Resume (reopen storage without losing anything)!
    let RoutedLab {
        machine,
        provider,
        record,
        ..
    } = lab;
    let host = Host::default()
        .provider(provider.clone())
        .section(Section::new("style", |_| "Be brief.".into()))
        .tool(CodeMode)
        .with_agents(AgentBinding::Immediate)
        .with_movable_programs();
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
    machine.work();
    let resumed = RoutedLab {
        machine,
        agent,
        provider,
        record,
    };

    // Idempotent re-submit of queued follow-up returns same ticket; both holds survived!
    assert_eq!(
        resumed
            .machine
            .run(resumed.chat().submit(followup))
            .unwrap(),
        ticket
    );
    resumed.allow(resumed.chat().id(), fg_hold);
    resumed.allow(worker, worker_hold);

    let main_hist = resumed.history(resumed.chat().id());
    assert!(
        main_hist.iter().any(|l| l == "tool#fg fg-hold"),
        "{main_hist:?}"
    );
    assert_eq!(
        main_hist
            .iter()
            .filter(|l| l.as_str() == "user queued follow-up")
            .count(),
        1
    );
    assert!(
        main_hist
            .iter()
            .any(|l| l.contains(&format!("background as {bg_host}"))
                && l.contains("bg-once+worker answer")),
        "{main_hist:?}"
    );
    // Nonrepeatable effects ran ONCE each!
    assert_eq!(
        resumed
            .record
            .tools
            .borrow()
            .iter()
            .filter(|s| s.as_str() == "fg-hold began")
            .count(),
        1
    );
    assert_eq!(
        resumed
            .record
            .tools
            .borrow()
            .iter()
            .filter(|s| s.as_str() == "worker-hold began")
            .count(),
        1
    );

    // --- B: `Session::close()` during an in-flight nonrepeatable nested call (`nap`) ---
    let lab = Lab::with(
        with_movable,
        [
            Turn::call(
                "bg",
                "codemode",
                json!({
                    "code": r#"
                        try {
                            await tools.nap({ text: "outside-effect", takes: 5000 });
                            return "ran";
                        } catch (e) {
                            return "caught:" + e.message;
                        }
                    "#,
                    "background": true
                }),
            ),
            Turn::say("launched"),
        ],
    );
    free_all(&lab);
    lab.say("go");
    let host = programs_of(&lab, lab.chat().id())[0].task;
    assert_eq!(log(&lab), vec!["outside-effect began"]);

    lab.machine.run(lab.agent.session().close()).unwrap();
    lab.machine.work();

    // Resume on same SQLite storage -> `nap` surfaces as interrupted WITHOUT re-running!
    let lab = lab.crash([Turn::say("understood interruption")]);
    assert_eq!(
        log(&lab)
            .iter()
            .filter(|s| s.as_str() == "outside-effect began")
            .count(),
        1,
        "nonrepeatable nested call must NEVER run twice after Session::close + Resume: {:?}",
        log(&lab)
    );
    let tx = lab.transcript();
    assert!(
        tx.iter()
            .any(|l| l.contains(&format!("background as {host}"))
                && l.contains("caught:")
                && l.contains("interrupted")),
        "{tx:?}"
    );
}

#[test]
fn fork_stop_others_and_shell_continuations_stay_compatible() {
    // Existing shell continuation (`goes_on` / `ToolInput::Background`) works side-by-side with
    // movable programs, and switching to a fork (`stop_others`) retires the old branch cleanly!
    let lab = Lab::with(
        with_movable,
        [
            later("sh", "echo", "shell-bg", 500).and_call(
                "cm",
                "codemode",
                json!({
                    "code": "return await tools.nap({ text: 'prog-bg', takes: 500 })",
                    "background": true,
                    "description": "side by side"
                }),
            ),
            Turn::say("both running"),
            Turn::say("fork reply"),
        ],
    );
    free_all(&lab);
    lab.say("start both");
    assert_eq!(lab.transcript().last().unwrap(), "model both running");
    let at_end = lab.entries().last().unwrap().id;
    let live = live_of(&lab, lab.chat().id());
    assert_eq!(live.background.len(), 2, "{live:?}");
    assert_eq!(live.programs.len(), 1, "{live:?}");

    // Fork at `at_end` and call `stop_others` on the fork!
    let fork = lab.machine.run(lab.chat().fork(at_end)).unwrap();
    lab.machine.run(fork.stop_others()).unwrap();
    lab.machine.work();

    // Both background calls (shell continuation + moved program) were stopped on old root,
    // and fork knows both are gone (`tell_gone`) without duplicating entries!
    let fork_hist = history(&lab, fork.id());
    let gone_count = fork_hist
        .iter()
        .filter(|l| l.contains("does not run any more"))
        .count();
    assert_eq!(gone_count, 2, "{fork_hist:?}");
    let root_gone_count = lab
        .transcript()
        .iter()
        .filter(|l| l.contains("does not run any more"))
        .count();
    assert_eq!(root_gone_count, 2, "{:?}", lab.transcript());
    assert!(programs_of(&lab, lab.chat().id()).is_empty());

    // Fork continues cleanly on its own.
    lab.machine
        .run(fork.submit(Input::text("hi fork")))
        .unwrap();
    lab.machine.work();
    assert_eq!(history(&lab, fork.id()).last().unwrap(), "model fork reply");
}

#[test]
fn confirmed_shared_turn_stop_notifies_other_senders_and_archived_parent_gets_passive_report() {
    // --- A: Confirmed shared turn stop (`allow_shared: true`) stops Alpha, never archives it,
    // and notifies unrelated sender Beta (never silences Beta!) ---
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "p",
                    "codemode",
                    json!({
                        "code": r#"return await tools.agent({ name: "Worker", task: "[actor:Worker] from prog", wait: true })"#,
                        "background": true
                    }),
                )
                .and_call(
                    "sBeta",
                    "agent",
                    json!({ "name": "Beta", "task": "[actor:Beta] also ask worker" }),
                ),
                Turn::say("main idle"),
                Turn::say("main heard beta"),
            ],
        ),
        (
            "Beta",
            vec![
                Turn::call(
                    "bs",
                    "agent",
                    json!({ "action": "send", "to": "Worker", "message": "[actor:Worker] from beta" }),
                ),
                Turn::say("beta sent"),
                Turn::say("beta got worker stop report"),
            ],
        ),
        (
            "Worker",
            vec![
                Turn::call("r1", "echo", json!({ "text": "w-round1" })),
                Turn::call("r2", "echo", json!({ "text": "w-round2" })),
                Turn::say("worker never finishes"),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "agent".into()]));
    lab.say("start shared");
    let host = lab.live(lab.chat().id()).programs[0].task;
    let agents = lab.agents(false);
    let worker = id_of(agents.iter().find(|a| a.name == "Worker").unwrap());
    let beta = id_of(agents.iter().find(|a| a.name == "Beta").unwrap());

    // Approve Worker round 1 so Beta's queued message joins the SAME active turn as a steer!
    let r1_hold = lab.asking(worker);
    lab.allow(worker, r1_hold);
    let _r2_hold = lab.asking(worker);

    let preview = lab
        .machine
        .run(lab.agent.preview_stop(StopScope::Program {
            conversation: lab.chat().id(),
            program: host,
        }))
        .unwrap();
    let w_prev = preview
        .agents
        .iter()
        .find(|a| a.conversation == worker)
        .expect("Worker in preview");
    assert!(
        w_prev.other_senders.contains(&StopSender::Agent {
            conversation: beta,
            name: "Beta".into(),
        }),
        "shared turn must name Beta in other_senders: {w_prev:?}"
    );

    // Explicitly confirm stopping the shared turn (`allow_shared: true`).
    let res = lab
        .machine
        .run(lab.agent.stop_with_agents(StopSelection {
            scope: StopScope::Program {
                conversation: lab.chat().id(),
                program: host,
            },
            agents: vec![ConfirmedAgentStop {
                conversation: worker,
                operation: w_prev.operation.clone(),
                allow_shared: true,
            }],
        }))
        .unwrap();
    lab.machine.work();
    assert!(res.stopped_primary);
    assert_eq!(res.stopped_agents, vec![worker]);
    // Worker was NOT archived, and Beta WAS notified of the stop!
    assert!(lab.agents(false).iter().any(|a| a.conversation_eq(worker)));
    let beta_hist = lab.history(beta);
    assert!(
        beta_hist
            .iter()
            .any(|l| l.contains("[agent: Worker stopped]")),
        "unrelated sender Beta must hear of Worker's stop: {beta_hist:?}"
    );

    // --- B: Archived subagent parent receives passive background report without waking ---
    let lab = RoutedLab::new([
        (
            "main",
            vec![
                Turn::call(
                    "sSub",
                    "agent",
                    json!({ "name": "Sub", "task": "[actor:Sub] start bg program" }),
                ),
                Turn::say("main idle"),
                Turn::say("main heard sub"),
            ],
        ),
        (
            "Sub",
            vec![
                Turn::call(
                    "p",
                    "codemode",
                    json!({
                        "code": "return await tools.echo({ text: 'after-archive' })",
                        "background": true,
                        "description": "sub bg"
                    }),
                ),
                Turn::say("sub finished turn"),
                Turn::say("BUG archived sub woke up"),
            ],
        ),
    ]);
    lab.configure(|s| s.free_tools = Some(vec!["codemode".into(), "agent".into()]));
    lab.say("go");
    let sub = id_of(&lab.agents(false)[0]);
    let sub_prog = lab.live(sub).programs[0].task;
    let sub_hold = lab.asking(sub);
    // Archive Sub BEFORE its detached program finishes!
    lab.machine
        .run(lab.agent.archive_agent(lab.chat().id(), sub))
        .unwrap();
    lab.machine.work();
    let sub_reqs_before = lab
        .provider
        .requests
        .borrow()
        .iter()
        .filter(|r| RoutedProvider::route(r) == "Sub")
        .count();
    // Now approve Sub's background program hold -> finishes and records passively without waking Sub!
    lab.allow(sub, sub_hold);
    let sub_reqs_after = lab
        .provider
        .requests
        .borrow()
        .iter()
        .filter(|r| RoutedProvider::route(r) == "Sub")
        .count();
    assert_eq!(
        sub_reqs_after, sub_reqs_before,
        "archived Sub must not wake"
    );
    let sub_hist = lab.history(sub);
    assert!(
        sub_hist.iter().any(
            |l| l.contains(&format!("background as {sub_prog}")) && l.contains("after-archive")
        ),
        "{sub_hist:?}"
    );
}

trait AgentSummaryExt {
    fn conversation_eq(&self, id: ConversationId) -> bool;
}

impl AgentSummaryExt for AgentSummary {
    fn conversation_eq(&self, id: ConversationId) -> bool {
        id_of(self) == id
    }
}

#[test]
fn invalid_launch_args_compaction_recall_and_failed_or_stopped_programs_save_nothing() {
    // --- A: Invalid launch args rejected cleanly without spawning host ---
    let lab = Lab::with(
        with_movable,
        [
            Turn::call(
                "bad1",
                "codemode",
                json!({ "code": "return 1", "background": "yes" }),
            )
            .and_call(
                "bad2",
                "codemode",
                json!({ "code": "return 1", "extra": true }),
            ),
            Turn::say("handled bad args"),
        ],
    );
    free_all(&lab);
    lab.say("try bad args");
    assert!(programs_of(&lab, lab.chat().id()).is_empty());
    let tx = lab.transcript();
    assert!(
        tx.iter().any(|l| l.starts_with("tool#bad1 error")),
        "{tx:?}"
    );
    assert!(
        tx.iter().any(|l| l.starts_with("tool#bad2 error")),
        "{tx:?}"
    );
    assert_eq!(tx.last().unwrap(), "model handled bad args");

    // --- B: Failed & stopped background programs save nothing, and compaction recalls background program ---
    let lab = Lab::with(
        with_movable,
        [
            Turn::call(
                "seed",
                "codemode",
                json!({ "code": "store('k', 'safe'); return 'seeded'" }),
            ),
            Turn::call(
                "bg_fail",
                "codemode",
                json!({
                    "code": "store('k', 'broken'); throw new Error('bg boom')",
                    "background": true,
                    "description": "failing bg"
                }),
            ),
            Turn::call(
                "bg_stop",
                "codemode",
                json!({
                    "code": "store('k', 'stopped'); return await tools.echo({ text: 'hold-me' })",
                    "background": true,
                    "description": "nightly check"
                }),
            ),
            Turn::say("launched both"),
            Turn::say("long reply"),
            Turn::say("Compacted summary."),
            Turn::call("chk", "codemode", json!({ "code": "return load('k')" })),
            Turn::say("all safe"),
        ],
    );
    free_codemode_and_agent(&lab);
    lab.say("go");
    let bg_stop_host = programs_of(&lab, lab.chat().id())[0].task;
    // Add enough history so manual compaction produces a summary while `bg_stop` runs.
    lab.say(&"x".repeat(90_000));
    let compact_id = lab
        .machine
        .run(lab.chat().compact(Compact::default()))
        .unwrap();
    lab.machine.work();
    let _ = lab.machine.run(lab.chat().wait_for(compact_id)).unwrap();
    // Stop `bg_stop` before approving -> saves nothing!
    assert!(
        lab.machine
            .run(lab.chat().stop_program(bg_stop_host))
            .unwrap()
    );
    lab.machine.work();

    // Next turn sees the compaction recall listing `bg_stop_host` with its description ("nightly check")
    // AND verifies Store still holds "safe"!
    lab.say("verify");
    assert!(
        lab.seen()
            .iter()
            .any(|l| l.contains("</summary>")
                && l.contains(&format!("- {bg_stop_host}: nightly check"))),
        "compaction recall must list active background program description: {:?}",
        lab.seen()
    );
    assert!(
        lab.transcript().iter().any(|l| l == "tool#chk safe"),
        "{:?}",
        lab.transcript()
    );
}
