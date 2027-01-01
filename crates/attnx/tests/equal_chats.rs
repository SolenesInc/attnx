//! Public-API integration tests proving P2 ("Give every attnx chat an equal life in one database"):
//! - C18: Multi-root isolation (identical agent names in separate trees, refused cross-tree `agent`
//!   tool and `execute_work` calls, and separate `Store` KV).
//! - C19: Symmetric root archive/restore (archiving a root keeps running children and background
//!   programs alive, passively records completions without waking the root, restoring resumes it)
//!   and durable `MainActor` persistence across reopen.
//! - C20: Safe pruning of 150 closed chats, keeping a closed ancestor whole while forks depend on
//!   it, cascading deletion once the last fork goes, aged `ReceiptDoc` pruning, and disk space
//!   reclamation via stepped `PRAGMA incremental_vacuum` + `PRAGMA wal_checkpoint(TRUNCATE)`.
//!
//! Uses scripted and fake providers exclusively; never makes live provider calls.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use attnx::SystemClock;
use attnx_agent::{
    Agent, AgentBinding, AgentBindingState, BindDecision, Call, CallActor, Compact,
    ConfirmedAgentStop, Decision, ExpectedStopTarget, Host, Input, Live, MainActor, ModelRef, Note,
    RECEIPT_RETENTION_MS, Registry, SlotStatus, StopOperation, StopScope, StopSelection, Tool,
    ToolError, ToolOutput, WorkAction,
};
use attnx_codemode::CodeMode;
use attnx_models::{
    Answer, Block, CallError, Message, Model, Part, Provider, Request, StopReason, ToolCall,
    ToolSpec,
};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde_json::{Map, Value, json};
use tempfile::TempDir;
use tireless::{Clock, ConversationId, EntryId, ROOT_CONVERSATION, SessionError, TaskId};
use tokio::runtime::Builder;
use tokio::task::LocalSet;

fn run_local<F: std::future::Future>(future: F) -> F::Output {
    let rt = Builder::new_current_thread().enable_time().build().unwrap();
    let local = LocalSet::new();
    local.block_on(&rt, future)
}

fn test_model() -> Model {
    Model {
        id: "one".into(),
        name: "Fake One".into(),
        context_window: 128_000,
        compact_at: 100_000,
        efforts: Vec::new(),
        price: None,
        more: false,
    }
}

fn default_model_ref() -> ModelRef {
    ModelRef {
        provider: "fake".into(),
        model: "one".into(),
    }
}

#[derive(Clone)]
enum ScriptedTurn {
    Text(String),
    Call {
        id: String,
        name: String,
        arguments: Value,
    },
    Calls(Vec<(String, String, Value)>),
}

impl ScriptedTurn {
    fn text(text: impl Into<String>) -> Self {
        Self::Text(text.into())
    }

    fn call(id: impl Into<String>, name: impl Into<String>, arguments: Value) -> Self {
        Self::Call {
            id: id.into(),
            name: name.into(),
            arguments,
        }
    }

    fn calls(items: Vec<(&str, &str, Value)>) -> Self {
        Self::Calls(
            items
                .into_iter()
                .map(|(id, name, args)| (id.to_owned(), name.to_owned(), args))
                .collect(),
        )
    }
}

fn push_call(answer: &Answer, id: &str, name: &str, args: &Value) {
    let arguments = args.as_object().cloned().unwrap_or_else(Map::new);
    answer.message.change(|message| {
        message.content.push(Block::ToolCall(ToolCall {
            id: id.into(),
            name: name.into(),
            arguments,
            arguments_error: None,
        }));
    });
}

fn finish_answer(answer: &Answer) {
    answer.message.change(|message| {
        let has_calls = message.tool_calls().next().is_some();
        message.stop_reason = if has_calls {
            StopReason::ToolUse
        } else {
            StopReason::Stop
        };
    });
}

/// Deterministic provider routing turns to per-actor queues based on the newest `[actor:<tag>]`
/// marker in user messages.
#[derive(Clone, Default)]
struct RoutedProvider {
    queues: Rc<RefCell<BTreeMap<String, VecDeque<ScriptedTurn>>>>,
    requests: Rc<RefCell<Vec<(String, Request)>>>,
}

impl RoutedProvider {
    fn new(queues: impl IntoIterator<Item = (&'static str, Vec<ScriptedTurn>)>) -> Self {
        let map = queues
            .into_iter()
            .map(|(k, v)| (k.to_owned(), VecDeque::from(v)))
            .collect();
        Self {
            queues: Rc::new(RefCell::new(map)),
            requests: Rc::new(RefCell::new(Vec::new())),
        }
    }

    fn add(&self, actor: &str, turns: impl IntoIterator<Item = ScriptedTurn>) {
        self.queues
            .borrow_mut()
            .entry(actor.to_owned())
            .or_default()
            .extend(turns);
    }

    fn route(request: &Request) -> String {
        let mut chosen = "default".to_owned();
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

    fn request_count(&self, actor: &str) -> usize {
        self.requests
            .borrow()
            .iter()
            .filter(|(route, _)| route == actor)
            .count()
    }

    fn last_request(&self, actor: &str) -> Option<Request> {
        self.requests
            .borrow()
            .iter()
            .rev()
            .find(|(route, _)| route == actor)
            .map(|(_, req)| req.clone())
    }
}

impl Provider for RoutedProvider {
    fn name(&self) -> &str {
        "fake"
    }

    fn models(&self) -> Vec<Model> {
        vec![test_model()]
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        let actor = Self::route(&request);
        self.requests.borrow_mut().push((actor.clone(), request));
        let turn = self
            .queues
            .borrow_mut()
            .get_mut(&actor)
            .and_then(VecDeque::pop_front)
            .unwrap_or_else(|| ScriptedTurn::text(format!("ack:{actor}")));
        async move {
            match turn {
                ScriptedTurn::Text(text) => {
                    answer.message.change(|message| {
                        message.content.push(Block::Text {
                            text,
                            text_signature: None,
                        });
                    });
                }
                ScriptedTurn::Call {
                    id,
                    name,
                    arguments,
                } => push_call(answer, &id, &name, &arguments),
                ScriptedTurn::Calls(items) => {
                    for (id, name, args) in items {
                        push_call(answer, &id, &name, &args);
                    }
                }
            }
            finish_answer(answer);
            Ok(())
        }
        .boxed_local()
    }
}

type SeenActors = Rc<RefCell<Vec<(String, Option<CallActor>)>>>;

/// Simple tool requiring approval when not listed in `free_tools`; records every observed
/// `CallActor` so tests can prove durable actor identity survives reopen.
#[derive(Clone, Default)]
struct GateTool {
    seen: SeenActors,
}

impl Tool for GateTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "gate".into(),
            description: "Records tag and actor identity.".into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "tag": { "type": "string" }
                }
            }),
        }
    }

    fn can_repeat(&self) -> bool {
        false
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        let tag = call
            .arguments::<Value>()
            .ok()
            .and_then(|args| args.get("tag").and_then(Value::as_str).map(str::to_owned))
            .unwrap_or_else(|| "untagged".into());
        let actor = call.actor().cloned();
        self.seen.borrow_mut().push((tag.clone(), actor));
        async move {
            Ok(ToolOutput {
                content: vec![Part::text(format!("gate:{tag}"))],
                ..ToolOutput::default()
            })
        }
        .boxed_local()
    }
}

/// Controllable clock for deterministic aged-receipt pruning tests with zero sleeps.
#[derive(Clone)]
struct ManualClock(Rc<Cell<u64>>);

impl ManualClock {
    fn new(start_ms: u64) -> Self {
        Self(Rc::new(Cell::new(start_ms)))
    }

    fn advance(&self, delta_ms: u64) {
        self.0.set(self.0.get().saturating_add(delta_ms));
    }
}

impl Clock for ManualClock {
    fn now(&self) -> u64 {
        self.0.get()
    }

    fn sleep_until(&self, _time: u64) -> LocalBoxFuture<'static, ()> {
        futures::future::ready(()).boxed_local()
    }
}

async fn wait_for_asking_slot(
    agent: &Agent,
    conv: ConversationId,
) -> (TaskId, String, Option<TaskId>) {
    let mut watch = agent.conversation(conv).watch();
    loop {
        let live = watch.next().await.unwrap().unwrap_or_default();
        if let Some(run) = &live.run
            && let Some(slot) = live.tools.iter().find(|s| s.status == SlotStatus::Asking)
        {
            return (slot.task, format!("{}/{}", run.task, slot.call), None);
        }
        for prog in &live.programs {
            if prog.status == SlotStatus::Asking {
                return (
                    prog.task,
                    format!("{}/{}", prog.generation, prog.call),
                    Some(prog.task),
                );
            }
            if let Some(slot) = prog.slots.iter().find(|s| s.status == SlotStatus::Asking) {
                return (
                    slot.task,
                    format!("{}/{}", prog.generation, slot.call),
                    Some(prog.task),
                );
            }
        }
    }
}

async fn configure_root(agent: &Agent, conv: ConversationId, free_tools: Option<Vec<String>>) {
    agent
        .conversation(conv)
        .configure(|s| {
            s.model = Some(default_model_ref());
            s.free_tools = free_tools;
        })
        .await
        .unwrap();
}

/// C18: Separate roots in one database have isolated agent names, refuse cross-tree `agent` tool
/// calls and every `execute_work` command, and keep separate `Store` KV namespaces.
#[test]
fn c18_multi_root_isolation_names_cross_tree_refusals_and_stores() {
    run_local(async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("profile.db");
        let storage = tireless_sqlite::open(&db_path).unwrap();

        let provider = RoutedProvider::new([
            (
                "root_a",
                vec![
                    ScriptedTurn::call(
                        "a-sp",
                        "agent",
                        json!({
                            "name": "researcher",
                            "task": "[actor:res_a] initial task in A",
                            "wait": true
                        }),
                    ),
                    ScriptedTurn::call(
                        "a-store",
                        "codemode",
                        json!({
                            "code": "store('secret', 'from-A'); return load('secret');"
                        }),
                    ),
                    ScriptedTurn::text("A ready"),
                ],
            ),
            (
                "res_a",
                vec![ScriptedTurn::text("result from A researcher")],
            ),
            (
                "root_b",
                vec![
                    ScriptedTurn::call(
                        "b-sp",
                        "agent",
                        json!({
                            "name": "researcher",
                            "task": "[actor:res_b] initial task in B",
                            "wait": true
                        }),
                    ),
                    ScriptedTurn::call(
                        "b-store",
                        "codemode",
                        json!({
                            "code": "store('secret', 'from-B'); return load('secret');"
                        }),
                    ),
                    ScriptedTurn::text("B ready"),
                ],
            ),
            (
                "res_b",
                vec![ScriptedTurn::text("result from B researcher")],
            ),
        ]);

        let gate = GateTool::default();
        let host = Host::default()
            .provider(provider.clone())
            .tool(CodeMode)
            .tool(gate.clone())
            .with_agents(AgentBinding::Immediate)
            .with_movable_programs();
        let agent = Agent::open(storage, SystemClock, host).await.unwrap();
        let runner = agent.runner().clone();
        let serve = tokio::task::spawn_local(async move {
            let _ = runner.serve().await;
        });

        let root_a = agent.create_root().await.unwrap();
        let root_b = agent.create_root().await.unwrap();
        assert_ne!(root_a.id(), root_b.id());
        configure_root(
            &agent,
            root_a.id(),
            Some(vec!["agent".into(), "codemode".into()]),
        )
        .await;
        configure_root(
            &agent,
            root_b.id(),
            Some(vec!["agent".into(), "codemode".into()]),
        )
        .await;

        // Run both trees simultaneously; both spawn an agent named "researcher" and write "secret".
        let sub_a = root_a
            .submit(Input::text("[actor:root_a] start A"))
            .await
            .unwrap();
        let sub_b = root_b
            .submit(Input::text("[actor:root_b] start B"))
            .await
            .unwrap();
        root_a.wait_for(sub_a).await.unwrap();
        root_b.wait_for(sub_b).await.unwrap();

        let agents_a = agent.agents(root_a.id(), true).await.unwrap();
        let agents_b = agent.agents(root_b.id(), true).await.unwrap();
        assert_eq!(agents_a.len(), 1);
        assert_eq!(agents_b.len(), 1);
        assert_eq!(agents_a[0].name, "researcher");
        assert_eq!(agents_b[0].name, "researcher");
        let res_a = ConversationId(agents_a[0].id.parse().unwrap());
        let res_b = ConversationId(agents_b[0].id.parse().unwrap());
        assert_ne!(res_a, res_b);

        // Verify separate Stores: reading `secret` in A still returns "from-A", not "from-B".
        provider.add(
            "root_a_check",
            [
                ScriptedTurn::call(
                    "a-read",
                    "codemode",
                    json!({ "code": "return load('secret');" }),
                ),
                ScriptedTurn::text("store checked"),
            ],
        );
        let sub_store = root_a
            .submit(Input::text("[actor:root_a_check] verify store"))
            .await
            .unwrap();
        root_a.wait_for(sub_store).await.unwrap();
        let req_after_load = provider.last_request("root_a_check").unwrap();
        let tool_results_a: Vec<String> = req_after_load
            .messages
            .iter()
            .filter_map(|m| match m {
                Message::ToolResult(tr) if tr.tool_call_id == "a-read" => Some(format!("{tr:?}")),
                _ => None,
            })
            .collect();
        assert!(
            tool_results_a.iter().any(|r| r.contains("from-A"))
                && !tool_results_a.iter().any(|r| r.contains("from-B")),
            "root_a store must stay isolated from root_b: {tool_results_a:?}"
        );

        // Fork root_a via `fork_root` (must NOT call `stop_others` or disturb root_b!).
        let entries_a = root_a.entries(None).await.unwrap();
        let fork_at = entries_a.last().unwrap().id;
        let root_a_fork = agent.fork_root(root_a.id(), fork_at).await.unwrap();
        assert_ne!(root_a_fork.id(), root_a.id());
        // Forked root inherits A's Store, updates it independently without changing root_a's Store.
        provider.add(
            "fork_a",
            [
                ScriptedTurn::call(
                    "fa-store",
                    "codemode",
                    json!({
                        "code": "const prev = load('secret'); store('secret', 'from-A-fork'); return prev + '->' + load('secret');"
                    }),
                ),
                ScriptedTurn::text("fork store updated"),
            ],
        );
        let sub_fork = root_a_fork
            .submit(Input::text("[actor:fork_a] mutate fork store"))
            .await
            .unwrap();
        root_a_fork.wait_for(sub_fork).await.unwrap();
        let fork_req = provider.last_request("fork_a").unwrap();
        assert!(
            format!("{fork_req:?}").contains("from-A->from-A-fork"),
            "fork_root must copy Store as of fork point"
        );

        // Set up live state on Tree B so cross-tree work commands hit real live targets:
        // 1) A foreground codemode program paused on `gate` approval hold on root_b.
        // 2) A queued follow-up submission on root_b (request_id = "b-queued").
        provider.add(
            "root_b_live",
            [
                ScriptedTurn::call(
                    "b-prog",
                    "codemode",
                    json!({
                        "code": "return await tools.gate({ tag: 'b-hold' });",
                        "description": "tree B program"
                    }),
                ),
                ScriptedTurn::text("B program done"),
            ],
        );
        let sub_b_live = root_b
            .submit(Input::text("[actor:root_b_live] start program in B"))
            .await
            .unwrap();
        let (b_hold_task, b_hold_call, b_prog_opt) =
            wait_for_asking_slot(&agent, root_b.id()).await;
        let b_prog_task = b_prog_opt.expect("program slot expected");
        let b_run_origin = agent
            .session()
            .snapshot::<Live>(root_b.id())
            .await
            .unwrap()
            .and_then(|l| l.run)
            .map(|r| r.origin.unwrap_or(r.task))
            .unwrap();
        let _sub_b_queued = root_b
            .submit(Input::text("[actor:root_b_q] queued in B").request_id("b-queued"))
            .await
            .unwrap();

        // Cross-tree `agent` tool calls from root_a targeting res_b and root_b must ALL be refused!
        provider.add(
            "root_a_cross",
            [
                ScriptedTurn::calls(vec![
                    (
                        "x-send-agent",
                        "agent",
                        json!({
                            "action": "send",
                            "to": { "id": res_b.0.to_string() },
                            "message": "cross tree hello"
                        }),
                    ),
                    (
                        "x-send-root",
                        "agent",
                        json!({
                            "action": "send",
                            "to": { "id": root_b.id().0.to_string() },
                            "message": "cross tree root hello"
                        }),
                    ),
                    (
                        "x-answer",
                        "agent",
                        json!({
                            "action": "answer",
                            "name": { "id": res_b.0.to_string() }
                        }),
                    ),
                    (
                        "x-update",
                        "agent",
                        json!({
                            "action": "update",
                            "name": { "id": res_b.0.to_string() },
                            "tools": []
                        }),
                    ),
                    (
                        "x-stop",
                        "agent",
                        json!({
                            "action": "stop",
                            "name": { "id": res_b.0.to_string() }
                        }),
                    ),
                ]),
                ScriptedTurn::text("cross tree calls checked"),
            ],
        );
        let sub_cross = root_a
            .submit(Input::text(
                "[actor:root_a_cross] try cross-tree agent calls",
            ))
            .await
            .unwrap();
        root_a.wait_for(sub_cross).await.unwrap();
        let cross_req = provider.last_request("root_a_cross").unwrap();
        for call_id in [
            "x-send-agent",
            "x-send-root",
            "x-answer",
            "x-update",
            "x-stop",
        ] {
            let tr = cross_req
                .messages
                .iter()
                .find_map(|m| match m {
                    Message::ToolResult(tr) if tr.tool_call_id == call_id => Some(tr),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("missing tool result for {call_id}"));
            assert!(
                tr.is_error,
                "cross-tree agent tool call {call_id} must be refused, got {tr:?}"
            );
        }

        // Cross-tree `execute_work` commands issued under `root_a` targeting Tree B must ALL be refused!
        let cross_work_cases: Vec<(&str, WorkAction)> = vec![
            (
                "x-submit",
                WorkAction::Submit {
                    conversation: root_b.id(),
                    input: Input::text("nope"),
                },
            ),
            (
                "x-compact",
                WorkAction::Compact {
                    conversation: root_b.id(),
                    wanted: Compact::default(),
                },
            ),
            (
                "x-withdraw",
                WorkAction::Withdraw {
                    conversation: root_b.id(),
                    original_request: "b-queued".into(),
                },
            ),
            (
                "x-configure",
                WorkAction::Configure {
                    conversation: root_b.id(),
                    cwd: Some("/evil".into()),
                    model: None,
                    effort: None,
                    instructions: None,
                    free_tools: None,
                    extra_tools: Vec::new(),
                },
            ),
            (
                "x-continue",
                WorkAction::Continue {
                    conversation: res_b,
                },
            ),
            (
                "x-decide",
                WorkAction::Decide {
                    conversation: root_b.id(),
                    program: Some(b_prog_task),
                    call: b_hold_call.clone(),
                    task: b_hold_task,
                    decision: Decision::Allow,
                },
            ),
            (
                "x-stop-conv",
                WorkAction::StopConversation {
                    conversation: root_b.id(),
                    expected_run: Some(b_run_origin),
                },
            ),
            (
                "x-stop-prog",
                WorkAction::StopProgram {
                    conversation: root_b.id(),
                    program: b_prog_task,
                    expected_run: Some(b_prog_task),
                },
            ),
            (
                "x-move-prog",
                WorkAction::MoveProgram {
                    conversation: root_b.id(),
                    program: b_prog_task,
                },
            ),
            (
                "x-archive-root",
                WorkAction::ArchiveAgent {
                    target: root_b.id(),
                },
            ),
            (
                "x-archive-agent",
                WorkAction::ArchiveAgent { target: res_b },
            ),
            (
                "x-restore-agent",
                WorkAction::RestoreAgent {
                    target: res_b,
                    name: None,
                },
            ),
            (
                "x-bind",
                WorkAction::Bind {
                    agent: res_b,
                    request: "req".into(),
                    decision: BindDecision::Bound {
                        session: Some("evil".into()),
                        anchor: None,
                    },
                },
            ),
            (
                "x-stop-group-scope",
                WorkAction::StopGroup {
                    selection: StopSelection {
                        scope: StopScope::Turn {
                            conversation: root_b.id(),
                        },
                        agents: vec![],
                    },
                    expected: vec![],
                },
            ),
            (
                "x-stop-group-expected",
                WorkAction::StopGroup {
                    selection: StopSelection {
                        scope: StopScope::Turn {
                            conversation: root_a.id(),
                        },
                        agents: vec![],
                    },
                    expected: vec![ExpectedStopTarget::Conversation {
                        conversation: root_b.id(),
                        run: Some(b_run_origin),
                    }],
                },
            ),
            (
                "x-stop-group-agent",
                WorkAction::StopGroup {
                    selection: StopSelection {
                        scope: StopScope::Turn {
                            conversation: root_a.id(),
                        },
                        agents: vec![ConfirmedAgentStop {
                            conversation: res_b,
                            operation: StopOperation::ActiveTurn {
                                run_origin: b_run_origin,
                            },
                            allow_shared: true,
                        }],
                    },
                    expected: vec![],
                },
            ),
        ];

        for (key, action) in cross_work_cases {
            let (receipt, _) = agent
                .execute_work(root_a.id(), key.into(), key.into(), action)
                .await
                .unwrap();
            assert!(
                !receipt.accepted,
                "cross-tree WorkAction {key} must be rejected, got {receipt:?}"
            );
        }

        // Direct Agent archive/restore across trees must also reject.
        assert!(matches!(
            agent.archive_agent(root_a.id(), root_b.id()).await,
            Err(SessionError::Rejected(_))
        ));
        assert!(matches!(
            agent.archive_agent(root_a.id(), res_b).await,
            Err(SessionError::Rejected(_))
        ));
        assert!(matches!(
            agent.restore_agent(root_a.id(), res_b, None).await,
            Err(SessionError::Rejected(_))
        ));

        // Tree B's live program, hold, and queued submission must still be intact and finish cleanly!
        let (allow_receipt, _) = agent
            .execute_work(
                root_b.id(),
                "b-allow".into(),
                "b-allow".into(),
                WorkAction::Decide {
                    conversation: root_b.id(),
                    program: Some(b_prog_task),
                    call: b_hold_call,
                    task: b_hold_task,
                    decision: Decision::Allow,
                },
            )
            .await
            .unwrap();
        assert!(allow_receipt.accepted);
        root_b.wait_for(sub_b_live).await.unwrap();
        root_b.wait_until_idle().await.unwrap();
        assert!(
            gate.seen.borrow().iter().any(|(tag, _)| tag == "b-hold"),
            "Tree B's program should have run after its own root approved it"
        );

        agent.session().close().await.unwrap();
        let _ = serve.await;
    });
}

/// C19: Archiving a root leaves its running child agent and background program alive, passively
/// records their completions without waking the root, restoring resumes the root with those
/// deliveries in context, and each conversation's `MainActor` survives a reopen.
#[test]
fn c19_symmetric_root_archive_restore_and_durable_actor_across_reopen() {
    run_local(async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("profile.db");

        // --- Phase 1: Archive root with running child + running background program ---
        let (root_a_id, root_b_id, worker_id) = {
            let storage = tireless_sqlite::open(&db_path).unwrap();
            let provider = RoutedProvider::new([
                (
                    "root_a",
                    vec![
                        ScriptedTurn::calls(vec![
                            (
                                "sp-worker",
                                "agent",
                                json!({
                                    "name": "worker",
                                    "task": "[actor:worker] do slow work"
                                }),
                            ),
                            (
                                "bg-prog",
                                "codemode",
                                json!({
                                    "code": "return await tools.gate({ tag: 'bg-prog' });",
                                    "background": true,
                                    "description": "background watcher"
                                }),
                            ),
                        ]),
                        ScriptedTurn::text("launched worker and bg program"),
                    ],
                ),
                (
                    "worker",
                    vec![
                        ScriptedTurn::call("w-gate", "gate", json!({ "tag": "worker-hold" })),
                        ScriptedTurn::call(
                            "w-steer",
                            "agent",
                            json!({
                                "action": "send",
                                "to": "main",
                                "message": "side note while main archived"
                            }),
                        ),
                        ScriptedTurn::text("worker final reply"),
                    ],
                ),
                (
                    "root_a_active",
                    vec![ScriptedTurn::call(
                        "a-fg-gate",
                        "gate",
                        json!({ "tag": "root-fg-hold" }),
                    )],
                ),
            ]);
            let gate = GateTool::default();
            let host = Host::default()
                .provider(provider.clone())
                .tool(CodeMode)
                .tool(gate.clone())
                .with_agents(AgentBinding::Deferred)
                .with_movable_programs();
            let agent = Agent::open(storage, SystemClock, host).await.unwrap();
            let runner = agent.runner().clone();
            let serve = tokio::task::spawn_local(async move {
                let _ = runner.serve().await;
            });

            let root_a = agent.create_root().await.unwrap();
            let root_b = agent.create_root().await.unwrap();
            configure_root(
                &agent,
                root_a.id(),
                Some(vec!["agent".into(), "codemode".into()]),
            )
            .await;
            configure_root(&agent, root_b.id(), Some(vec!["gate".into()])).await;

            // Persist distinct MainActor identities on both roots.
            agent
                .set_main_actor(
                    root_a.id(),
                    Some(MainActor {
                        session: "sess-root-a".into(),
                        anchor: Some("term-root-a".into()),
                    }),
                )
                .await
                .unwrap();
            agent
                .set_main_actor(
                    root_b.id(),
                    Some(MainActor {
                        session: "sess-root-b".into(),
                        anchor: None,
                    }),
                )
                .await
                .unwrap();

            // Launch worker (Deferred bind) + background program on root_a.
            let launch_sub = root_a
                .submit(Input::text("[actor:root_a] launch both"))
                .await
                .unwrap();

            // Wait for pending binding on worker via Registry watch, then bind worker with its own attn identity.
            let mut reg_watch = agent.watch_registry(root_a.id());
            let (worker, bind_request, worker_carrier) = loop {
                let reg = reg_watch.next().await.unwrap().unwrap_or_default();
                if let Some((&id, rec)) = reg.agents.iter().next()
                    && let AgentBindingState::Pending {
                        request, carrier, ..
                    } = &rec.binding
                {
                    break (id, request.clone(), *carrier);
                }
            };
            agent
                .bind_agent(
                    root_a.id(),
                    worker,
                    &bind_request,
                    BindDecision::Bound {
                        session: Some("sess-worker".into()),
                        anchor: Some("term-worker".into()),
                    },
                )
                .await
                .unwrap();

            root_a.wait_for(launch_sub).await.unwrap();

            // Wait until both worker AND root_a's background program are parked on approval holds.
            let (worker_hold_task, _, _) = wait_for_asking_slot(&agent, worker).await;
            let (prog_hold_task, _, prog_id) = wait_for_asking_slot(&agent, root_a.id()).await;
            assert!(prog_id.is_some());

            // Start an active foreground turn on root_a AND queue a follow-up message in root_a's inbox.
            let _fg_sub = root_a
                .submit(Input::text("[actor:root_a_active] foreground work"))
                .await
                .unwrap();
            let mut root_live_watch = root_a.watch();
            loop {
                let live = root_live_watch.next().await.unwrap().unwrap_or_default();
                if live.tools.iter().any(|s| s.status == SlotStatus::Asking) {
                    break;
                }
            }
            let queued_sub = root_a
                .submit(Input::text("queued draft on root_a").request_id("root-q1"))
                .await
                .unwrap();

            // Archive root_a via `execute_work` (symmetric with child agents!).
            let (arch_receipt, arch_out) = agent
                .execute_work(
                    root_a.id(),
                    "arch-root-a".into(),
                    "arch-root-a".into(),
                    WorkAction::ArchiveAgent {
                        target: root_a.id(),
                    },
                )
                .await
                .unwrap();
            assert!(
                arch_receipt.accepted,
                "archive root_a must succeed: {arch_receipt:?}"
            );
            assert_eq!(
                arch_receipt.value.as_ref().unwrap()["archived"],
                json!(true)
            );
            assert!(
                arch_out
                    .submission_updates
                    .iter()
                    .any(|(c, r)| *c == root_a.id() && r == "root-q1")
            );
            root_a.wait_for(queued_sub).await.unwrap();
            root_a.wait_until_idle().await.unwrap();

            // Registry reports root_a as archived.
            let reg = agent
                .session()
                .snapshot::<Registry>(root_a.id())
                .await
                .unwrap()
                .unwrap();
            assert!(reg.root_archived);
            assert!(reg.is_archived(root_a.id()));
            assert!(!reg.is_archived(worker));

            // While archived, root_a rejects new work (both via execute_work and Conversation::submit).
            let (rej_work, _) = agent
                .execute_work(
                    root_a.id(),
                    "sub-while-arch".into(),
                    "sub-while-arch".into(),
                    WorkAction::Submit {
                        conversation: root_a.id(),
                        input: Input::text("blocked"),
                    },
                )
                .await
                .unwrap();
            assert!(!rej_work.accepted);
            assert!(matches!(
                root_a.submit(Input::text("blocked direct")).await,
                Err(SessionError::Rejected(_))
            ));

            // Record model request count for root_a BEFORE child and program finish.
            let root_calls_before = provider.request_count("root_a")
                + provider.request_count("root_a_active")
                + provider.request_count("default");

            // Both worker and root_a's background program are STILL alive; allow both holds now!
            agent
                .conversation(worker)
                .decide(worker_hold_task, Decision::Allow)
                .await
                .unwrap();
            agent
                .conversation(root_a.id())
                .decide(prog_hold_task, Decision::Allow)
                .await
                .unwrap();

            // Wait on real task/watch signals for worker's Carrier and root_a's background program to finish.
            agent.conversation(worker).wait_until_idle().await.unwrap();
            agent.session().wait_for_task(worker_carrier).await.unwrap();
            loop {
                let live = root_live_watch.next().await.unwrap().unwrap_or_default();
                if live.programs.is_empty() {
                    break;
                }
            }
            let entries = root_a.entries(None).await.unwrap();
            assert!(entries.iter().any(|e| {
                matches!(
                    Note::of(e),
                    Some(Note::AgentMessage { from, report: true, .. }) if from == worker
                )
            }));
            assert!(entries.iter().any(|e| {
                matches!(
                    Note::of(e),
                    Some(Note::AgentMessage { from, report: false, .. }) if from == worker
                )
            }));
            assert!(
                entries
                    .iter()
                    .any(|e| matches!(Note::of(e), Some(Note::Background { .. })))
            );

            // root_a MUST NOT have been woken while archived!
            let root_calls_after = provider.request_count("root_a")
                + provider.request_count("root_a_active")
                + provider.request_count("default");
            assert_eq!(
                root_calls_after, root_calls_before,
                "archived root_a must not wake on child reply, one-way message, or background program completion"
            );
            assert!(
                agent
                    .session()
                    .snapshot::<Live>(root_a.id())
                    .await
                    .unwrap()
                    .unwrap_or_default()
                    .run
                    .is_none()
            );

            // Restore root_a and verify it resumes with the passively recorded replies in context!
            let (rest_receipt, _) = agent
                .execute_work(
                    root_a.id(),
                    "rest-root-a".into(),
                    "rest-root-a".into(),
                    WorkAction::RestoreAgent {
                        target: root_a.id(),
                        name: None,
                    },
                )
                .await
                .unwrap();
            assert!(rest_receipt.accepted);
            assert_eq!(
                rest_receipt.value.as_ref().unwrap()["archived"],
                json!(false)
            );

            provider.add("root_a_resumed", [ScriptedTurn::text("back online!")]);
            let (resumed_rcpt, _) = agent
                .execute_work(
                    root_a.id(),
                    "sub-resumed".into(),
                    "sub-resumed".into(),
                    WorkAction::Submit {
                        conversation: root_a.id(),
                        input: Input::text("[actor:root_a_resumed] what arrived while archived?")
                            .request_id("sub-resumed"),
                    },
                )
                .await
                .unwrap();
            assert!(resumed_rcpt.accepted);
            root_a.wait_until_idle().await.unwrap();

            let resumed_req = provider.last_request("root_a_resumed").unwrap();
            let resumed_debug = format!("{resumed_req:?}");
            assert!(
                resumed_debug.contains("worker final reply"),
                "restored root_a must see worker's passively recorded reply: {resumed_debug}"
            );
            assert!(
                resumed_debug.contains("side note while main archived"),
                "restored root_a must see worker's passively recorded steer: {resumed_debug}"
            );
            assert!(
                resumed_debug.contains("gate:bg-prog"),
                "restored root_a must see background program's passively recorded completion: {resumed_debug}"
            );

            // A fork from root_a must NOT inherit root_a's MainActor.
            let fork_at = root_a.entries(None).await.unwrap().last().unwrap().id;
            let fork_of_a = agent.fork_root(root_a.id(), fork_at).await.unwrap();
            assert_eq!(agent.main_actor(fork_of_a.id()).await.unwrap(), None);

            // Re-enable free gate on root_a and worker so Phase 2 can execute `gate` without holds.
            configure_root(&agent, root_a.id(), None).await;
            configure_root(&agent, worker, None).await;

            let ids = (root_a.id(), root_b.id(), worker);
            agent.session().close().await.unwrap();
            let _ = serve.await;
            ids
        };

        // --- Phase 2: Reopen DB fresh without calling `set_main_actor` ---
        let storage = tireless_sqlite::open(&db_path).unwrap();
        let provider = RoutedProvider::new([
            (
                "reopen_a",
                vec![
                    ScriptedTurn::call("ra-g", "gate", json!({ "tag": "after-reopen-root" })),
                    ScriptedTurn::text("root reopened"),
                ],
            ),
            (
                "reopen_w",
                vec![
                    ScriptedTurn::call("rw-g", "gate", json!({ "tag": "after-reopen-worker" })),
                    ScriptedTurn::text("worker reopened"),
                ],
            ),
        ]);
        let gate = GateTool::default();
        let host = Host::default()
            .provider(provider)
            .tool(CodeMode)
            .tool(gate.clone())
            .with_agents(AgentBinding::Deferred)
            .with_movable_programs();
        let reopened = Agent::open(storage, SystemClock, host).await.unwrap();
        let runner = reopened.runner().clone();
        let serve = tokio::task::spawn_local(async move {
            let _ = runner.serve().await;
        });

        assert_eq!(
            reopened.main_actor(root_a_id).await.unwrap(),
            Some(MainActor {
                session: "sess-root-a".into(),
                anchor: Some("term-root-a".into()),
            })
        );
        assert_eq!(
            reopened.main_actor(root_b_id).await.unwrap(),
            Some(MainActor {
                session: "sess-root-b".into(),
                anchor: None,
            })
        );
        assert_eq!(
            reopened.main_actor(worker_id).await.unwrap(),
            Some(MainActor {
                session: "sess-worker".into(),
                anchor: Some("term-worker".into()),
            })
        );

        let sub_ra = reopened
            .conversation(root_a_id)
            .submit(Input::text("[actor:reopen_a] check actor after reopen"))
            .await
            .unwrap();
        let sub_rw = reopened
            .conversation(worker_id)
            .submit(Input::text(
                "[actor:reopen_w] check worker actor after reopen",
            ))
            .await
            .unwrap();
        reopened
            .conversation(root_a_id)
            .wait_for(sub_ra)
            .await
            .unwrap();
        reopened
            .conversation(worker_id)
            .wait_for(sub_rw)
            .await
            .unwrap();

        let seen = gate.seen.borrow().clone();
        assert!(
            seen.contains(&(
                "after-reopen-root".into(),
                Some(CallActor {
                    root: root_a_id,
                    conversation: root_a_id,
                    session: "sess-root-a".into(),
                    anchor: Some("term-root-a".into()),
                })
            )),
            "root tool call after reopen must carry durable CallActor: {seen:?}"
        );
        assert!(
            seen.contains(&(
                "after-reopen-worker".into(),
                Some(CallActor {
                    root: root_a_id,
                    conversation: worker_id,
                    session: "sess-worker".into(),
                    anchor: Some("term-worker".into()),
                })
            )),
            "worker tool call after reopen must carry durable CallActor: {seen:?}"
        );

        // Clearing a child's durable actor removes it cleanly (no Registry fallback).
        reopened.set_main_actor(worker_id, None).await.unwrap();
        assert_eq!(reopened.main_actor(worker_id).await.unwrap(), None);

        reopened.session().close().await.unwrap();
        let _ = serve.await;
    });
}

/// C20: Pruning deletes 150 closed chats, keeps a closed ancestor whole while forks depend on it,
/// cascades deletion after the last fork goes, removes aged `ReceiptDoc`s, shrinks the SQLite
/// file via stepped `PRAGMA incremental_vacuum` + `PRAGMA wal_checkpoint(TRUNCATE)`, and survives
/// deleting `ConversationId(1)` across reopen.
#[test]
fn c20_prune_150_closed_chats_forked_ancestor_aged_receipts_and_shrink() {
    run_local(async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("prune.db");
        let wal_path = dir.path().join("prune.db-wal");
        let clock = ManualClock::new(1_000_000);

        let payload = "x".repeat(16 * 1024);

        let survivor_id = {
            let storage = tireless_sqlite::open(&db_path).unwrap();
            let provider = RoutedProvider::default();
            let host = Host::default()
                .provider(provider.clone())
                .tool(CodeMode)
                .with_agents(AgentBinding::Immediate)
                .with_movable_programs();
            let agent = Agent::open(storage, clock.clone(), host).await.unwrap();
            let runner = agent.runner().clone();
            let serve = tokio::task::spawn_local(async move {
                let _ = runner.serve().await;
            });

            // 1. Create and finish 150 closed leaf root conversations with substantial payloads.
            let mut closed_leaves = Vec::with_capacity(150);
            for i in 0..150usize {
                let chat = agent.create_root().await.unwrap();
                configure_root(&agent, chat.id(), None).await;
                let tag = format!("leaf_{i}");
                provider.add(&tag, [ScriptedTurn::text(format!("reply-{i}-{payload}"))]);
                let sub = chat
                    .submit(Input::text(format!("[actor:{tag}] prompt-{i}-{payload}")))
                    .await
                    .unwrap();
                chat.wait_for(sub).await.unwrap();
                agent.archive_agent(chat.id(), chat.id()).await.unwrap();
                closed_leaves.push(chat.id());
            }

            // 2. Create a closed ancestor with two live forks depending on it.
            let anc = agent.create_root().await.unwrap();
            configure_root(&agent, anc.id(), None).await;
            provider.add(
                "anc",
                [ScriptedTurn::text(format!("ancestor-body-{payload}"))],
            );
            let anc_sub = anc
                .submit(Input::text(format!(
                    "[actor:anc] ancestor-prompt-{payload}"
                )))
                .await
                .unwrap();
            anc.wait_for(anc_sub).await.unwrap();
            let anc_entries = anc.entries(None).await.unwrap();
            let anc_at: EntryId = anc_entries.last().unwrap().id;
            let fork_1 = agent.fork_root(anc.id(), anc_at).await.unwrap();
            let fork_2 = agent.fork_root(anc.id(), anc_at).await.unwrap();
            agent.archive_agent(anc.id(), anc.id()).await.unwrap();

            // 3. Create one surviving root with an aged ReceiptDoc (>30 days) and a fresh ReceiptDoc.
            let survivor = agent.create_root().await.unwrap();
            configure_root(&agent, survivor.id(), None).await;
            let (old_rcpt, _) = agent
                .execute_work(
                    survivor.id(),
                    "old-req".into(),
                    "fp-old".into(),
                    WorkAction::Configure {
                        conversation: survivor.id(),
                        cwd: Some("/old".into()),
                        model: Some(default_model_ref()),
                        effort: None,
                        instructions: None,
                        free_tools: None,
                        extra_tools: Vec::new(),
                    },
                )
                .await
                .unwrap();
            assert!(old_rcpt.accepted);

            // Advance the manual clock past RECEIPT_RETENTION_MS and record a fresh receipt.
            clock.advance(RECEIPT_RETENTION_MS + 1_000);
            let (fresh_rcpt, _) = agent
                .execute_work(
                    survivor.id(),
                    "fresh-req".into(),
                    "fp-fresh".into(),
                    WorkAction::Configure {
                        conversation: survivor.id(),
                        cwd: Some("/fresh".into()),
                        model: Some(default_model_ref()),
                        effort: None,
                        instructions: None,
                        free_tools: None,
                        extra_tools: Vec::new(),
                    },
                )
                .await
                .unwrap();
            assert!(fresh_rcpt.accepted);

            // Archive ConversationId(1) too so we also verify deleting ROOT_CONVERSATION works cleanly.
            agent
                .archive_agent(ROOT_CONVERSATION, ROOT_CONVERSATION)
                .await
                .unwrap();

            let bytes_before = std::fs::metadata(&db_path).unwrap().len()
                + std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
            assert!(
                bytes_before > 2 * 1024 * 1024,
                "expected multi-MiB DB before pruning, got {bytes_before} bytes"
            );

            // 4. Prune the 150 closed leaves, ROOT_CONVERSATION, and the closed forked ancestor.
            let mut batch = closed_leaves.clone();
            batch.push(ROOT_CONVERSATION);
            batch.push(anc.id());
            let first = agent.prune(&batch).await.unwrap();
            assert_eq!(first.deleted.len(), 151);
            assert_eq!(first.deferred, vec![anc.id()]);
            assert_eq!(first.pruned_receipts, 1);

            // Aged receipt is gone (reusing key with different fingerprint is no longer a conflict),
            // while fresh receipt still replays idempotently!
            let (fresh_replay, fresh_out) = agent
                .execute_work(
                    survivor.id(),
                    "fresh-req".into(),
                    "fp-fresh".into(),
                    WorkAction::Configure {
                        conversation: survivor.id(),
                        cwd: Some("/fresh".into()),
                        model: Some(default_model_ref()),
                        effort: None,
                        instructions: None,
                        free_tools: None,
                        extra_tools: Vec::new(),
                    },
                )
                .await
                .unwrap();
            assert!(fresh_replay.accepted && fresh_out.replayed);

            let (reused_old, reused_out) = agent
                .execute_work(
                    survivor.id(),
                    "old-req".into(),
                    "fp-different-after-prune".into(),
                    WorkAction::Configure {
                        conversation: survivor.id(),
                        cwd: Some("/after-prune".into()),
                        model: Some(default_model_ref()),
                        effort: None,
                        instructions: None,
                        free_tools: None,
                        extra_tools: Vec::new(),
                    },
                )
                .await
                .unwrap();
            assert!(
                reused_old.accepted && !reused_out.replayed,
                "aged receipt should have been pruned"
            );

            // Closed ancestor stayed whole and readable through BOTH live forks!
            assert!(
                agent
                    .session()
                    .read({
                        let id = anc.id();
                        move |r| r.conversation(id)
                    })
                    .await
                    .unwrap()
                    .is_some()
            );
            let f1_entries = fork_1.entries(None).await.unwrap();
            let f2_entries = fork_2.entries(None).await.unwrap();
            assert_eq!(f1_entries.len(), anc_entries.len());
            assert_eq!(f2_entries.len(), anc_entries.len());
            assert!(format!("{f1_entries:?}").contains("ancestor-body-"));

            // Database file on disk ALREADY shrank substantially via stepped incremental_vacuum
            // + wal_checkpoint(TRUNCATE)!
            let db_after_150 = std::fs::metadata(&db_path).unwrap().len();
            assert!(
                db_after_150 < bytes_before / 3,
                "DB must shrink significantly after deleting 150 chats: before={bytes_before}, after={db_after_150}"
            );

            // 5. Delete fork_1 -> ancestor must STILL stay whole and remain reported in deferred
            // because fork_2 depends on it.
            agent.archive_agent(fork_1.id(), fork_1.id()).await.unwrap();
            let second = agent.prune(&[fork_1.id()]).await.unwrap();
            assert_eq!(second.deleted, vec![fork_1.id()]);
            assert_eq!(second.deferred, vec![anc.id()]);
            assert!(
                agent
                    .session()
                    .read({
                        let id = anc.id();
                        move |r| r.conversation(id)
                    })
                    .await
                    .unwrap()
                    .is_some()
            );
            assert_eq!(fork_2.entries(None).await.unwrap().len(), anc_entries.len());

            // 6. Delete the last fork (fork_2) -> ancestor cascades and is deleted too!
            agent.archive_agent(fork_2.id(), fork_2.id()).await.unwrap();
            let third = agent.prune(&[fork_2.id()]).await.unwrap();
            assert_eq!(third.deleted, vec![fork_2.id(), anc.id()]);
            assert!(third.deferred.is_empty());
            assert_eq!(
                agent
                    .session()
                    .read({
                        let id = anc.id();
                        move |r| r.conversation(id)
                    })
                    .await
                    .unwrap(),
                None
            );

            let db_final = std::fs::metadata(&db_path).unwrap().len();
            let wal_final = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
            println!(
                "c20 prune sizes: before={bytes_before} B, after_150={db_after_150} B, final_db={db_final} B, final_wal={wal_final} B"
            );
            assert!(
                db_final < bytes_before / 10,
                "DB must shrink >10x after all 150 chats and ancestor chain are pruned: before={bytes_before}, final={db_final}"
            );

            let survivor_id = survivor.id();
            agent.session().close().await.unwrap();
            let _ = serve.await;
            survivor_id
        };

        // 7. Reopen after deleting ConversationId(1) and 150+ chats: must stay initialized,
        // keep survivor intact, and NOT resurrect ConversationId(1).
        let storage = tireless_sqlite::open(&db_path).unwrap();
        let host = Host::default().provider(RoutedProvider::default());
        let reopened = Agent::open(storage, clock, host).await.unwrap();
        assert_eq!(
            reopened
                .session()
                .read(|r| r.conversation(ROOT_CONVERSATION))
                .await
                .unwrap(),
            None
        );
        assert!(
            reopened
                .session()
                .read(move |r| r.conversation(survivor_id))
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            reopened
                .conversation(survivor_id)
                .settings()
                .await
                .unwrap()
                .cwd
                .as_deref(),
            Some("/after-prune")
        );
        reopened.session().close().await.unwrap();
    });
}

/// Owned child agents also protect their root from premature deletion during pruning, and pruning
/// a closed child under a surviving root cleans up its entry in the root's `Registry`.
#[test]
fn c20_prune_owned_child_cleans_registry_and_defers_parent_until_child_pruned() {
    run_local(async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("owned_prune.db");
        let storage = tireless_sqlite::open(&db_path).unwrap();
        let provider = RoutedProvider::new([
            (
                "r1",
                vec![
                    ScriptedTurn::call(
                        "sp1",
                        "agent",
                        json!({ "name": "leaf_child", "task": "[actor:c1] hi", "wait": true }),
                    ),
                    ScriptedTurn::text("r1 done"),
                ],
            ),
            ("c1", vec![ScriptedTurn::text("c1 done")]),
            (
                "r2",
                vec![
                    ScriptedTurn::call(
                        "sp2",
                        "agent",
                        json!({ "name": "guard_child", "task": "[actor:c2] hi", "wait": true }),
                    ),
                    ScriptedTurn::text("r2 done"),
                ],
            ),
            ("c2", vec![ScriptedTurn::text("c2 done")]),
        ]);
        let host = Host::default()
            .provider(provider)
            .tool(CodeMode)
            .with_agents(AgentBinding::Immediate)
            .with_movable_programs();
        let agent = Agent::open(storage, SystemClock, host).await.unwrap();
        let runner = agent.runner().clone();
        let serve = tokio::task::spawn_local(async move {
            let _ = runner.serve().await;
        });

        let r1 = agent.create_root().await.unwrap();
        let r2 = agent.create_root().await.unwrap();
        configure_root(&agent, r1.id(), None).await;
        configure_root(&agent, r2.id(), None).await;

        let s1 = r1.submit(Input::text("[actor:r1] go")).await.unwrap();
        let s2 = r2.submit(Input::text("[actor:r2] go")).await.unwrap();
        r1.wait_for(s1).await.unwrap();
        r2.wait_for(s2).await.unwrap();

        let c1 = ConversationId(
            agent.agents(r1.id(), true).await.unwrap()[0]
                .id
                .parse()
                .unwrap(),
        );
        let c2 = ConversationId(
            agent.agents(r2.id(), true).await.unwrap()[0]
                .id
                .parse()
                .unwrap(),
        );

        // Pruning closed child c1 under surviving root r1 deletes c1 and cleans Registry(r1).
        agent.archive_agent(r1.id(), c1).await.unwrap();
        let p1 = agent.prune(&[c1]).await.unwrap();
        assert_eq!(p1.deleted, vec![c1]);
        assert!(agent.agents(r1.id(), true).await.unwrap().is_empty());

        // Pruning closed root r2 while owned child c2 still exists defers r2 until c2 is pruned.
        agent.archive_agent(r2.id(), r2.id()).await.unwrap();
        let p2 = agent.prune(&[r2.id()]).await.unwrap();
        assert!(p2.deleted.is_empty());
        assert_eq!(p2.deferred, vec![r2.id()]);
        assert_eq!(agent.agents(r2.id(), true).await.unwrap().len(), 1);

        agent.archive_agent(r2.id(), c2).await.unwrap();
        let p3 = agent.prune(&[c2]).await.unwrap();
        assert_eq!(p3.deleted, vec![c2, r2.id()]);
        assert_eq!(
            agent
                .session()
                .read({
                    let id = r2.id();
                    move |r| r.conversation(id)
                })
                .await
                .unwrap(),
            None
        );

        agent.session().close().await.unwrap();
        let _ = serve.await;
    });
}

/// Pruning a closed parent while its child is actively running defers the parent (leaving both
/// intact), and pruning the child after it finishes deletes both; pruning a closed chat that has
/// only its own live background program defers it, and a later empty-list `prune(&[])` after the
/// program ends deletes it.
#[test]
fn c20_prune_defers_busy_chats_and_retries_on_later_prune() {
    run_local(async {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("busy_prune.db");
        let storage = tireless_sqlite::open(&db_path).unwrap();

        let provider = RoutedProvider::new([
            (
                "parent_root",
                vec![
                    ScriptedTurn::call(
                        "sp-child",
                        "agent",
                        json!({
                            "name": "running_child",
                            "task": "[actor:running_child] work on hold"
                        }),
                    ),
                    ScriptedTurn::text("parent launched child"),
                ],
            ),
            (
                "running_child",
                vec![
                    ScriptedTurn::call("rc-gate", "gate", json!({ "tag": "child-running" })),
                    ScriptedTurn::text("child done"),
                ],
            ),
            (
                "bg_root",
                vec![
                    ScriptedTurn::call(
                        "bg-only",
                        "codemode",
                        json!({
                            "code": "return await tools.gate({ tag: 'bg-only-hold' });",
                            "background": true,
                            "description": "background task"
                        }),
                    ),
                    ScriptedTurn::text("bg root launched program"),
                ],
            ),
        ]);
        let gate = GateTool::default();
        let host = Host::default()
            .provider(provider)
            .tool(CodeMode)
            .tool(gate)
            .with_agents(AgentBinding::Immediate)
            .with_movable_programs();
        let agent = Agent::open(storage, SystemClock, host).await.unwrap();
        let runner = agent.runner().clone();
        let serve = tokio::task::spawn_local(async move {
            let _ = runner.serve().await;
        });

        // Case A: Closed parent whose child is actively running (so child's Anchor is live in parent).
        let parent = agent.create_root().await.unwrap();
        configure_root(
            &agent,
            parent.id(),
            Some(vec!["agent".into(), "codemode".into()]),
        )
        .await;
        let p_sub = parent
            .submit(Input::text("[actor:parent_root] spawn running child"))
            .await
            .unwrap();
        parent.wait_for(p_sub).await.unwrap();
        let child_id = ConversationId(
            agent.agents(parent.id(), true).await.unwrap()[0]
                .id
                .parse()
                .unwrap(),
        );
        let (child_hold, _, _) = wait_for_asking_slot(&agent, child_id).await;

        agent.archive_agent(parent.id(), parent.id()).await.unwrap();
        let p_first = agent.prune(&[parent.id()]).await.unwrap();
        assert!(p_first.deleted.is_empty());
        assert_eq!(p_first.deferred, vec![parent.id()]);
        assert!(
            agent
                .session()
                .read({
                    let id = parent.id();
                    move |r| r.conversation(id)
                })
                .await
                .unwrap()
                .is_some(),
            "busy parent must remain intact while child runs"
        );

        // Case B: Closed root that has only its own live background program.
        let bg_root = agent.create_root().await.unwrap();
        configure_root(
            &agent,
            bg_root.id(),
            Some(vec!["agent".into(), "codemode".into()]),
        )
        .await;
        let bg_sub = bg_root
            .submit(Input::text("[actor:bg_root] start bg program"))
            .await
            .unwrap();
        bg_root.wait_for(bg_sub).await.unwrap();
        let (bg_hold, _, bg_prog_opt) = wait_for_asking_slot(&agent, bg_root.id()).await;
        assert!(bg_prog_opt.is_some());

        agent
            .archive_agent(bg_root.id(), bg_root.id())
            .await
            .unwrap();
        let bg_first = agent.prune(&[bg_root.id()]).await.unwrap();
        assert!(bg_first.deleted.is_empty());
        assert_eq!(bg_first.deferred, vec![parent.id(), bg_root.id()]);
        assert!(
            agent
                .session()
                .read({
                    let id = bg_root.id();
                    move |r| r.conversation(id)
                })
                .await
                .unwrap()
                .is_some(),
            "chat with live background program must remain intact"
        );

        // Let the background program finish, then call `prune(&[])` -> bg_root is deleted on retry!
        let mut bg_live_watch = bg_root.watch();
        agent
            .conversation(bg_root.id())
            .decide(bg_hold, Decision::Allow)
            .await
            .unwrap();
        loop {
            let live = bg_live_watch.next().await.unwrap().unwrap_or_default();
            if live.programs.is_empty() {
                break;
            }
        }
        let retry_empty = agent.prune(&[]).await.unwrap();
        assert_eq!(retry_empty.deleted, vec![bg_root.id()]);
        assert_eq!(retry_empty.deferred, vec![parent.id()]);
        assert_eq!(
            agent
                .session()
                .read({
                    let id = bg_root.id();
                    move |r| r.conversation(id)
                })
                .await
                .unwrap(),
            None
        );

        // Now let parent's child finish, then prune child -> BOTH child and parent are deleted!
        let child_anchor = agent
            .session()
            .snapshot::<Registry>(parent.id())
            .await
            .unwrap()
            .unwrap()
            .agents[&child_id]
            .anchor;
        agent
            .conversation(child_id)
            .decide(child_hold, Decision::Allow)
            .await
            .unwrap();
        agent
            .conversation(child_id)
            .wait_until_idle()
            .await
            .unwrap();
        agent.session().wait_for_task(child_anchor).await.unwrap();

        agent.archive_agent(parent.id(), child_id).await.unwrap();
        let finish_both = agent.prune(&[child_id]).await.unwrap();
        assert_eq!(finish_both.deleted, vec![child_id, parent.id()]);
        assert!(finish_both.deferred.is_empty());
        assert_eq!(
            agent
                .session()
                .read({
                    let id = child_id;
                    move |r| r.conversation(id)
                })
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            agent
                .session()
                .read({
                    let id = parent.id();
                    move |r| r.conversation(id)
                })
                .await
                .unwrap(),
            None
        );

        agent.session().close().await.unwrap();
        let _ = serve.await;
    });
}
