//! Public-API tests proving `attnx` storage, off-thread code mode, and panic isolation are safe
//! for many concurrent chats in one process (P1 / C16).
//!
//! Uses scripted and fake providers exclusively; never makes live provider calls.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

use attnx::SystemClock;
use attnx_agent::{Agent, AgentBinding, Call, Host, Input, Settings, Tool, ToolError, ToolOutput};
use attnx_codemode::{CodeMode, active_vms};
use attnx_models::{
    Answer, Block, CallError, Message, Model, Part, Provider, Request, StopReason, ToolCall,
    ToolSpec,
};
use futures::FutureExt;
use futures::future::{LocalBoxFuture, join_all};
use serde_json::{Map, Value, json};
use tireless::{ConversationId, InputProgress, SessionError, SubmissionProgress};
use tokio::runtime::Builder;
use tokio::task::LocalSet;

const PLAN_STALL_BOUND_MS: f64 = 50.0;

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

fn push_text(answer: &Answer, chunk: &str) {
    answer.message.change(|message| {
        if let Some(Block::Text { text, .. }) = message.content.last_mut() {
            text.push_str(chunk);
        } else {
            message.content.push(Block::Text {
                text: chunk.into(),
                text_signature: None,
            });
        }
    });
}

fn push_tool_call(answer: &Answer, id: &str, name: &str, arguments: Map<String, Value>) {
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

fn last_user_text(request: &Request) -> String {
    for msg in request.messages.iter().rev() {
        if let Message::User(user) = msg {
            for part in &user.content {
                if let Part::Text { text } = part {
                    return text.clone();
                }
            }
        }
    }
    String::new()
}

fn has_tool_result(request: &Request) -> bool {
    request
        .messages
        .iter()
        .any(|msg| matches!(msg, Message::ToolResult(_)))
}

struct BusyAndFanoutProvider {
    fanout_code: String,
    fanout_prompt: String,
}

impl Provider for BusyAndFanoutProvider {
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
        let fanout_code = self.fanout_code.clone();
        let fanout_prompt = self.fanout_prompt.clone();
        async move {
            let prompt = last_user_text(&request);
            if prompt == fanout_prompt {
                if !has_tool_result(&request) {
                    let mut arguments = Map::new();
                    arguments.insert("code".into(), Value::String(fanout_code));
                    push_tool_call(answer, "fanout_call", "codemode", arguments);
                    finish_answer(answer);
                } else {
                    push_text(answer, "fanout done");
                    finish_answer(answer);
                }
                return Ok(());
            }
            if let Some(idx) = prompt.find("agent-job-") {
                let job = prompt[idx..]
                    .split_whitespace()
                    .next()
                    .unwrap_or("agent-job");
                push_text(answer, &format!("ok:{job}"));
                finish_answer(answer);
                return Ok(());
            }
            for chunk in 0..4 {
                tokio::time::sleep(Duration::from_millis(5)).await;
                push_text(answer, &format!("chunk-{chunk} "));
            }
            finish_answer(answer);
            Ok(())
        }
        .boxed_local()
    }
}

/// Measures session-thread event-loop stall by sampling a 2 ms `tokio::time::interval` while
/// `work` runs on the same `LocalSet`.
async fn measure_loop_stall<F, T>(work: F) -> (T, f64)
where
    F: std::future::Future<Output = T>,
{
    let done = Rc::new(Cell::new(false));
    let max_stall_ms = Rc::new(Cell::new(0.0f64));
    let probe_done = done.clone();
    let probe_max = max_stall_ms.clone();
    let probe = tokio::task::spawn_local(async move {
        let tick = Duration::from_millis(2);
        let mut interval = tokio::time::interval(tick);
        interval.tick().await;
        let mut last = Instant::now();
        while !probe_done.get() {
            interval.tick().await;
            let now = Instant::now();
            let elapsed_ms = now.saturating_duration_since(last).as_secs_f64() * 1000.0;
            let stall_ms = (elapsed_ms - 2.0).max(0.0);
            if stall_ms > probe_max.get() {
                probe_max.set(stall_ms);
            }
            last = now;
        }
    });
    let value = work.await;
    done.set(true);
    let _ = probe.await;
    (value, max_stall_ms.get())
}

#[test]
fn ten_busy_chats_and_84_agent_codemode_fanout_complete_without_stalling_the_loop() {
    run_local(async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("attnx.db");
        let storage = tireless_sqlite::open(&db_path).unwrap();

        let fanout_code = r#"
            const total = 84;
            const batchSize = 12;
            let done = 0;
            for (let start = 0; start < total; start += batchSize) {
                const jobs = [];
                for (let i = start; i < Math.min(total, start + batchSize); i++) {
                    jobs.push(tools.agent({
                        name: `worker_${i}`,
                        task: `agent-job-${i}`,
                        once: true,
                    }));
                }
                const results = await Promise.all(jobs);
                for (const r of results) {
                    if (r.text && r.text.startsWith("ok:agent-job-")) done++;
                }
            }
            return `${done}/${total}`;
        "#
        .to_owned();
        let fanout_prompt = "run-84-agent-fanout".to_owned();

        let provider = Rc::new(BusyAndFanoutProvider {
            fanout_code,
            fanout_prompt: fanout_prompt.clone(),
        });
        let host = Host::default()
            .provider(provider)
            .tool(CodeMode)
            .with_agents(AgentBinding::Immediate)
            .with_movable_programs();
        let agent = Agent::open(storage, SystemClock, host).await.unwrap();

        let storage_calls = Rc::new(Cell::new(0usize));
        let storage_commits = Rc::new(Cell::new(0usize));
        let calls_ref = storage_calls.clone();
        let commits_ref = storage_commits.clone();
        agent.session().on_storage_call(move |call| {
            calls_ref.set(calls_ref.get() + 1);
            commits_ref.set(commits_ref.get() + call.commits);
        });

        let runner = agent.runner().clone();
        let _runner_task = tokio::task::spawn_local(async move {
            let _ = runner.serve().await;
        });

        let setup_chat = |conv: ConversationId| {
            let chat = agent.conversation(conv);
            async move {
                chat.configure(|s: &mut Settings| {
                    s.model = Some("fake/one".parse().unwrap());
                    s.free_tools = None;
                })
                .await
                .unwrap();
            }
        };

        let fanout_conv = agent.root().id();
        setup_chat(fanout_conv).await;

        let busy_convs: Vec<ConversationId> = agent
            .session()
            .commit(async |tx| {
                let mut ids = Vec::with_capacity(10);
                for _ in 0..10 {
                    ids.push(tx.create_conversation(None).await?);
                }
                Ok::<_, SessionError>(ids)
            })
            .await
            .unwrap();
        for &conv in &busy_convs {
            setup_chat(conv).await;
        }

        let started = Instant::now();
        let ((), max_stall_ms) = measure_loop_stall(async {
            let busy_futures = busy_convs.iter().copied().map(|conv| {
                let chat = agent.conversation(conv);
                async move {
                    for turn in 0..3 {
                        let sub = chat
                            .submit(Input::text(format!("busy-{conv}-turn-{turn}")))
                            .await
                            .unwrap();
                        let record = chat.wait_for(sub).await.unwrap();
                        assert!(
                            matches!(
                                record.progress,
                                SubmissionProgress::Input(InputProgress::Done { .. })
                            ),
                            "busy chat {conv} turn {turn} failed: {record:?}"
                        );
                    }
                }
            });
            let fanout_future = async {
                let chat = agent.conversation(fanout_conv);
                let sub = chat.submit(Input::text(fanout_prompt)).await.unwrap();
                let record = chat.wait_for(sub).await.unwrap();
                assert!(
                    matches!(
                        record.progress,
                        SubmissionProgress::Input(InputProgress::Done { .. })
                    ),
                    "fanout chat failed: {record:?}"
                );
            };
            futures::future::join(join_all(busy_futures), fanout_future).await;
        })
        .await;
        let wall_ms = started.elapsed().as_secs_f64() * 1000.0;

        let fanout_entries = agent.conversation(fanout_conv).entries(None).await.unwrap();
        let tool_output = fanout_entries
            .iter()
            .filter_map(|e| e.model.as_ref())
            .flatten()
            .filter_map(|v| serde_json::from_value::<Message>(v.clone()).ok())
            .find_map(|msg| match msg {
                Message::ToolResult(result) if result.tool_call_id == "fanout_call" => Some(result),
                _ => None,
            })
            .expect("fanout tool result must exist");
        assert!(!tool_output.is_error, "{tool_output:?}");
        let result_text = tool_output
            .content
            .iter()
            .filter_map(|p| match p {
                Part::Text { text } => Some(text.as_str()),
                Part::Image { .. } => None,
            })
            .collect::<String>();
        assert_eq!(result_text, "84/84");

        let all_agents = agent.agents(fanout_conv, true).await.unwrap();
        let archived_count = all_agents.iter().filter(|a| a.archived).count();
        assert_eq!(all_agents.len(), 84);
        assert_eq!(archived_count, 84);
        assert_eq!(active_vms(), 0);

        eprintln!(
            "C16-stress: wall={wall_ms:.1} ms | max_loop_stall={max_stall_ms:.2} ms (bound {PLAN_STALL_BOUND_MS:.0} ms) | storage_calls={} ({} commits) | agents={archived_count}/84 archived",
            storage_calls.get(),
            storage_commits.get(),
        );
        if !cfg!(debug_assertions) {
            assert!(
                max_stall_ms < PLAN_STALL_BOUND_MS,
                "max loop stall {max_stall_ms:.2} ms exceeded {PLAN_STALL_BOUND_MS} ms bound"
            );
        }

        agent.session().close().await.unwrap();
    });
}

struct StreamingVsLoopProvider {
    loop_code: String,
    chunk_count: usize,
    chunk_interval: Duration,
    stream_ticks: Rc<RefCell<Vec<Instant>>>,
}

impl Provider for StreamingVsLoopProvider {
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
        let loop_code = self.loop_code.clone();
        let chunk_count = self.chunk_count;
        let chunk_interval = self.chunk_interval;
        let stream_ticks = self.stream_ticks.clone();
        async move {
            let prompt = last_user_text(&request);
            if prompt == "heavy-loop" {
                if !has_tool_result(&request) {
                    let mut arguments = Map::new();
                    arguments.insert("code".into(), Value::String(loop_code));
                    push_tool_call(answer, "loop_call", "codemode", arguments);
                    finish_answer(answer);
                } else {
                    push_text(answer, "loop finished");
                    finish_answer(answer);
                }
                return Ok(());
            }
            for i in 0..chunk_count {
                tokio::time::sleep(chunk_interval).await;
                stream_ticks.borrow_mut().push(Instant::now());
                push_text(answer, &format!("tok{i} "));
            }
            finish_answer(answer);
            Ok(())
        }
        .boxed_local()
    }
}

#[test]
fn long_synchronous_codemode_script_does_not_stall_sibling_chat_stream() {
    run_local(async {
        let dir = tempfile::tempdir().unwrap();
        let storage = tireless_sqlite::open(dir.path().join("stream.db")).unwrap();

        // In release builds run a finite heavy synchronous JS loop (~600–900 ms) matching spike F2
        // so we measure token stalls and verify both chats finish cleanly. In debug builds run an
        // unbounded loop and abort Chat A only after Chat B completes, so CI asserts causality by
        // state with zero wall-clock assumptions.
        let loop_code = if cfg!(debug_assertions) {
            "let acc = 0; while (true) { acc = (acc + 1) | 0; }".to_owned()
        } else {
            "let acc = 0; for (let i = 0; i < 40000000; i++) { acc = (acc + i) | 0; } return String(acc);".to_owned()
        };
        let chunk_count = 20;
        let chunk_interval = Duration::from_millis(20);
        let stream_ticks = Rc::new(RefCell::new(Vec::<Instant>::new()));

        let provider = Rc::new(StreamingVsLoopProvider {
            loop_code,
            chunk_count,
            chunk_interval,
            stream_ticks: stream_ticks.clone(),
        });
        let host = Host::default()
            .provider(provider)
            .tool(CodeMode)
            .with_movable_programs();
        let agent = Agent::open(storage, SystemClock, host).await.unwrap();
        let runner = agent.runner().clone();
        let _runner_task = tokio::task::spawn_local(async move {
            let _ = runner.serve().await;
        });

        let chat_a = agent.root();
        let chat_b_id = agent
            .session()
            .commit(async |tx| tx.create_conversation(None).await)
            .await
            .unwrap();
        let chat_b = agent.conversation(chat_b_id);
        for chat in [&chat_a, &chat_b] {
            chat.configure(|s: &mut Settings| {
                s.model = Some("fake/one".parse().unwrap());
                s.free_tools = None;
            })
            .await
            .unwrap();
        }

        let sub_a = chat_a
            .submit(Input::text("heavy-loop").request_id("heavy-loop"))
            .await
            .unwrap();
        let mut watch_a = chat_a.watch();
        loop {
            let live = watch_a.next().await.unwrap().unwrap_or_default();
            if !live.programs.is_empty() || !live.tools.is_empty() {
                break;
            }
        }

        let sub_b = chat_b.submit(Input::text("stream-chat-b")).await.unwrap();
        let mut watch_b = chat_b.watch();
        let live_times = Rc::new(RefCell::new(Vec::<Instant>::new()));
        let live_ref = live_times.clone();
        let watcher = tokio::task::spawn_local(async move {
            let mut last_len = 0usize;
            loop {
                let Some(live) = watch_b.next().await.unwrap() else {
                    break;
                };
                let text_len: usize = live
                    .attempt
                    .as_ref()
                    .and_then(|a| a.message.as_ref())
                    .map(|msg| msg.text().len())
                    .unwrap_or(0);
                if text_len > last_len {
                    live_ref.borrow_mut().push(Instant::now());
                    last_len = text_len;
                }
                if live.run.is_none() && last_len > 0 {
                    break;
                }
            }
        });

        let rec_b = chat_b.wait_for(sub_b).await.unwrap();
        let b_done_at = Instant::now();
        let _ = watcher.await;
        assert!(matches!(
            rec_b.progress,
            SubmissionProgress::Input(InputProgress::Done { .. })
        ));

        let ticks = stream_ticks.take();
        assert_eq!(ticks.len(), chunk_count);
        let max_token_gap_ms = ticks
            .windows(2)
            .map(|w| w[1].saturating_duration_since(w[0]).as_secs_f64() * 1000.0)
            .fold(0.0f64, f64::max);
        let max_token_stall_ms = (max_token_gap_ms - 20.0).max(0.0);

        // `Live` updates are throttled by `SHOW_EVERY = 100 ms` in `attnx-agent/src/progress.rs`.
        let lives = live_times.take();
        assert!(
            !lives.is_empty(),
            "expected live streaming updates on Chat B during Chat A's JS loop"
        );
        let max_live_gap_ms = lives
            .windows(2)
            .map(|w| w[1].saturating_duration_since(w[0]).as_secs_f64() * 1000.0)
            .fold(0.0f64, f64::max);

        if cfg!(debug_assertions) {
            // Causality proof by state: Chat A is still running its synchronous JS loop after
            // Chat B finished streaming.
            let mid_a = chat_a.submission("heavy-loop").await.unwrap().unwrap();
            assert!(
                matches!(
                    mid_a.progress,
                    SubmissionProgress::Input(InputProgress::Placed { .. })
                ),
                "expected Chat A's synchronous JS loop to still be running when Chat B finished, got {:?}",
                mid_a.progress
            );
            chat_a.abort().await.unwrap();
            let rec_a = chat_a.wait_for(sub_a).await.unwrap();
            assert!(matches!(
                rec_a.progress,
                SubmissionProgress::Input(InputProgress::Unanswered { .. })
            ));
            eprintln!(
                "C16-stream-vs-js (debug): tokens={} max_token_gap={max_token_gap_ms:.2} ms | live_updates={} | chat_a_still_running_when_chat_b_finished=true",
                ticks.len(),
                lives.len(),
            );
        } else {
            let rec_a = chat_a.wait_for(sub_a).await.unwrap();
            let a_done_at = Instant::now();
            assert!(matches!(
                rec_a.progress,
                SubmissionProgress::Input(InputProgress::Done { .. })
            ));
            let b_finished_before_a_ms =
                a_done_at.saturating_duration_since(b_done_at).as_secs_f64() * 1000.0;
            eprintln!(
                "C16-stream-vs-js: tokens={} max_token_gap={max_token_gap_ms:.2} ms (20 ms cadence, stall={max_token_stall_ms:.2} ms, bound {PLAN_STALL_BOUND_MS:.0} ms) | live_updates={} max_live_gap={max_live_gap_ms:.2} ms (100 ms SHOW_EVERY) | chat_b_finished_before_chat_a={b_finished_before_a_ms:.1} ms",
                ticks.len(),
                lives.len(),
            );
            assert!(
                lives.len() >= 3,
                "expected >=3 live streaming updates on Chat B during Chat A's JS loop, saw {}",
                lives.len()
            );
            assert!(
                b_done_at < a_done_at,
                "Chat B must finish streaming before Chat A's synchronous JS loop ends"
            );
            assert!(
                max_token_stall_ms < PLAN_STALL_BOUND_MS,
                "Chat B token stream stall {max_token_stall_ms:.2} ms exceeded {PLAN_STALL_BOUND_MS} ms bound"
            );
            assert_eq!(active_vms(), 0);
        }

        agent.session().close().await.unwrap();
    });
}

#[test]
fn cancelling_a_long_codemode_script_returns_promptly_without_stalling_sibling_chats() {
    run_local(async {
        let dir = tempfile::tempdir().unwrap();
        let storage = tireless_sqlite::open(dir.path().join("cancel.db")).unwrap();

        let loop_code = "let x = 0; while (true) { x = (x + 1) | 0; }".to_owned();
        let provider = Rc::new(StreamingVsLoopProvider {
            loop_code,
            chunk_count: 3,
            chunk_interval: Duration::from_millis(5),
            stream_ticks: Rc::default(),
        });
        let host = Host::default().provider(provider).tool(CodeMode);
        let agent = Agent::open(storage, SystemClock, host).await.unwrap();
        let runner = agent.runner().clone();
        let _runner_task = tokio::task::spawn_local(async move {
            let _ = runner.serve().await;
        });

        let chat_a = agent.root();
        let chat_b_id = agent
            .session()
            .commit(async |tx| tx.create_conversation(None).await)
            .await
            .unwrap();
        let chat_b = agent.conversation(chat_b_id);
        for chat in [&chat_a, &chat_b] {
            chat.configure(|s: &mut Settings| {
                s.model = Some("fake/one".parse().unwrap());
                s.free_tools = None;
            })
            .await
            .unwrap();
        }

        let sub_a = chat_a.submit(Input::text("heavy-loop")).await.unwrap();
        let mut watch_a = chat_a.watch();
        loop {
            let live = watch_a.next().await.unwrap().unwrap_or_default();
            if !live.tools.is_empty() {
                break;
            }
        }

        let cancel_started = Instant::now();
        chat_a.abort().await.unwrap();
        let rec_a = chat_a.wait_for(sub_a).await.unwrap();
        let cancel_ms = cancel_started.elapsed().as_secs_f64() * 1000.0;
        assert!(matches!(
            rec_a.progress,
            SubmissionProgress::Input(InputProgress::Unanswered { .. })
        ));

        let sub_b = chat_b
            .submit(Input::text("healthy-after-cancel"))
            .await
            .unwrap();
        let rec_b = chat_b.wait_for(sub_b).await.unwrap();
        assert!(matches!(
            rec_b.progress,
            SubmissionProgress::Input(InputProgress::Done { .. })
        ));
        eprintln!("C16-cancel: abort_and_settle={cancel_ms:.2} ms");
        if !cfg!(debug_assertions) {
            assert!(
                cancel_ms < 500.0,
                "cancelling a running JS stretch should not wait for JS timeout (took {cancel_ms:.2} ms)"
            );
        }

        agent.session().close().await.unwrap();
    });
}

struct BoomTool;

impl Tool for BoomTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "boom".into(),
            description: "Panics when invoked.".into(),
            parameters: json!({"type": "object"}),
        }
    }

    fn run<'a>(&'a self, _call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            panic!("tool exploded in chat A");
        }
        .boxed_local()
    }
}

struct PanicProvider {
    seen: RefCell<HashMap<String, usize>>,
}

impl Provider for PanicProvider {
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
        let prompt = last_user_text(&request);
        let turn_num = {
            let mut seen = self.seen.borrow_mut();
            let count = seen.entry(prompt.clone()).or_default();
            *count += 1;
            *count
        };
        async move {
            if prompt == "panic-provider" {
                tokio::time::sleep(Duration::from_millis(5)).await;
                panic!("provider exploded in chat A");
            }
            if prompt == "panic-tool" {
                if turn_num == 1 {
                    push_tool_call(answer, "boom1", "boom", Map::new());
                    finish_answer(answer);
                } else {
                    push_text(answer, "recovered after tool panic");
                    finish_answer(answer);
                }
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            push_text(answer, &format!("healthy:{prompt}"));
            finish_answer(answer);
            Ok(())
        }
        .boxed_local()
    }
}

#[test]
fn panic_in_one_chat_fails_only_that_chat_while_sibling_chat_finishes() {
    run_local(async {
        let dir = tempfile::tempdir().unwrap();
        let storage = tireless_sqlite::open(dir.path().join("panic.db")).unwrap();

        let provider = Rc::new(PanicProvider {
            seen: RefCell::default(),
        });
        let host = Host::default().provider(provider).tool(BoomTool);
        let agent = Agent::open(storage, SystemClock, host).await.unwrap();
        let runner = agent.runner().clone();
        let runner_ended = Rc::new(Cell::new(false));
        let runner_ended_flag = runner_ended.clone();
        let _runner_task = tokio::task::spawn_local(async move {
            let _ = runner.serve().await;
            runner_ended_flag.set(true);
        });

        let chat_provider_panic = agent.root();
        let (chat_tool_panic_id, chat_healthy_id) = agent
            .session()
            .commit(async |tx| {
                let a = tx.create_conversation(None).await?;
                let b = tx.create_conversation(None).await?;
                Ok::<_, SessionError>((a, b))
            })
            .await
            .unwrap();
        let chat_tool_panic = agent.conversation(chat_tool_panic_id);
        let chat_healthy = agent.conversation(chat_healthy_id);
        for chat in [&chat_provider_panic, &chat_tool_panic, &chat_healthy] {
            chat.configure(|s: &mut Settings| {
                s.model = Some("fake/one".parse().unwrap());
                s.free_tools = None;
            })
            .await
            .unwrap();
        }

        let sub_prov = chat_provider_panic
            .submit(Input::text("panic-provider"))
            .await
            .unwrap();
        let sub_tool = chat_tool_panic
            .submit(Input::text("panic-tool"))
            .await
            .unwrap();
        let sub_ok = chat_healthy
            .submit(Input::text("sibling-ok"))
            .await
            .unwrap();

        let (rec_prov, rec_tool, rec_ok) = futures::future::join3(
            chat_provider_panic.wait_for(sub_prov),
            chat_tool_panic.wait_for(sub_tool),
            chat_healthy.wait_for(sub_ok),
        )
        .await;
        let rec_prov = rec_prov.unwrap();
        let rec_tool = rec_tool.unwrap();
        let rec_ok = rec_ok.unwrap();

        assert!(
            !runner_ended.get(),
            "Runner::serve must stay alive after a task panic"
        );

        match &rec_prov.progress {
            SubmissionProgress::Input(InputProgress::Unanswered { why, .. }) => {
                assert_eq!(why.reason, "faulted");
                let detail = why.detail.as_ref().and_then(Value::as_str).unwrap_or("");
                assert!(
                    detail.contains("provider exploded in chat A"),
                    "unexpected failure detail: {detail:?}"
                );
            }
            other => panic!("expected faulted unanswered submission, got {other:?}"),
        }

        assert!(matches!(
            rec_tool.progress,
            SubmissionProgress::Input(InputProgress::Done { .. })
        ));
        let tool_entries = chat_tool_panic.entries(None).await.unwrap();
        let boom_result = tool_entries
            .iter()
            .filter_map(|e| e.model.as_ref())
            .flatten()
            .filter_map(|v| serde_json::from_value::<Message>(v.clone()).ok())
            .find_map(|m| match m {
                Message::ToolResult(r) if r.tool_call_id == "boom1" => Some(r),
                _ => None,
            })
            .expect("faulted tool result must be recorded");
        assert!(boom_result.is_error);
        let boom_text: String = boom_result
            .content
            .iter()
            .filter_map(|p| match p {
                Part::Text { text } => Some(text.as_str()),
                Part::Image { .. } => None,
            })
            .collect();
        assert!(
            boom_text.contains("tool exploded in chat A"),
            "unexpected tool error text: {boom_text:?}"
        );

        assert!(matches!(
            rec_ok.progress,
            SubmissionProgress::Input(InputProgress::Done { .. })
        ));
        let ok_entries = chat_healthy.entries(None).await.unwrap();
        let answered = ok_entries
            .iter()
            .filter_map(|e| e.model.as_ref())
            .flatten()
            .filter_map(|v| serde_json::from_value::<Message>(v.clone()).ok())
            .any(|m| matches!(m, Message::Assistant(a) if a.text() == "healthy:sibling-ok"));
        assert!(answered, "healthy chat must receive its answer");

        let sub_follow = chat_healthy.submit(Input::text("follow-up")).await.unwrap();
        let rec_follow = chat_healthy.wait_for(sub_follow).await.unwrap();
        assert!(matches!(
            rec_follow.progress,
            SubmissionProgress::Input(InputProgress::Done { .. })
        ));

        agent.session().close().await.unwrap();
    });
}
