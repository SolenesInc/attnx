//! Durable recursive subagents: `Anchor` + `Carrier` ownership, family registry, delivery
//! deduplication (`DeliveredDoc` + `StopsDoc` + `Quiet`), binding, wait-cycle detection, and the
//! single `agent` tool.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use attnx_kernel::delta::Op;
use attnx_kernel::{
    ConversationId, ConversationQuery, Document, EntryId, EntryQuery, History, InputProgress,
    JoinPolicy, LatestFork, Place, Run, ScanOrder, Session, SessionError, Settlement, Signal,
    Signalled, Step, SubmissionId, SubmissionNotify, SubmissionProgress, SubmissionSettled, Task,
    TaskError, TaskId, TaskOutcome, TaskOwner, TaskQuery, TaskStatus, Tx,
};
use attnx_models::{Message, Part, ToolCall, ToolSpec, UserMessage};
use attnx_telemetry::ToolCallEnd;
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};

use crate::documents::{Ask, Inbox, Live, ModelRef, Note, Settings, SlotStatus};
use crate::host::Host;
use crate::reply::{self, ASK_REPLY, REPLY_TOOL, ReplyDoc};
use crate::runs;
use crate::tool::{
    self, At as ToolAt, Call, SettledTelemetry, Tool, ToolError, ToolInput, ToolOutput, ToolTask,
};

/// The single tool name for spawning, messaging, inspecting, updating, and stopping subagents.
pub const AGENT_TOOL: &str = "agent";

const MAX_NAME_LEN: usize = 200;
const SCAN_PAGE: usize = 64;

/// Host identity (`session` and optional `anchor`) persisted durably per conversation.
/// Not copied on fork so a new fork never inherits another conversation's attn identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MainActor {
    pub session: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<String>,
}

impl Document for MainActor {
    const KIND: &'static str = "actor";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        true
    }
}

/// Resolved per-call host identity (attached as `_meta["attn/actor"]` for MCP servers marked
/// `"attn": true` and `ATTN_TERMINAL_ID` for bash under `attnx serve`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CallActor {
    pub root: ConversationId,
    pub conversation: ConversationId,
    pub session: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<String>,
}

/// How newly spawned subagents bind to an external home session identity.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AgentBinding {
    /// Bind immediately inside the spawn commit without waiting for an external home session.
    #[default]
    Immediate,
    /// Park the spawn and initial `Carrier` until the host calls `Agent::bind_agent`.
    Deferred,
}

/// The host's decision for a pending agent identity binding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum BindDecision {
    Bound {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        anchor: Option<String>,
    },
    Refused {
        reason: String,
    },
}

/// Result of calling `Agent::bind_agent`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BindOutcome {
    /// Applied the binding decision for the first time.
    Applied,
    /// The same binding decision had already been applied (idempotent retry).
    AlreadyApplied,
}

/// A spawned agent waiting for external identity binding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingBinding {
    pub root: ConversationId,
    pub agent: ConversationId,
    pub parent: ConversationId,
    pub name: String,
    pub request: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_generation: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_call: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_program: Option<TaskId>,
}

/// Stored binding state of an agent inside its root's `Registry`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum AgentBindingState {
    Pending {
        request: String,
        carrier: TaskId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        launcher: Option<TaskId>,
    },
    Bound {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        anchor: Option<String>,
    },
    Refused {
        reason: String,
    },
}

/// Family registry stored on each root conversation. A root fork starts with an empty registry.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Registry {
    #[serde(default)]
    pub retired: bool,
    #[serde(default)]
    pub root_archived: bool,
    #[serde(default)]
    pub agents: BTreeMap<ConversationId, AgentRecord>,
}

impl Document for Registry {
    const KIND: &'static str = "agents";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        true
    }
}

/// One subagent registered under a root conversation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentRecord {
    pub id: ConversationId,
    pub root: ConversationId,
    pub parent: ConversationId,
    pub anchor: TaskId,
    pub name: String,
    #[serde(default)]
    pub archived: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_generation: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_call: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_program: Option<TaskId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_override: Option<ModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_override: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools_override: Option<Vec<String>>,
    #[serde(default)]
    pub has_reply_schema: bool,
    #[serde(default)]
    pub once: bool,
    pub binding: AgentBindingState,
}

impl Registry {
    /// Whether `id` (either this tree's root or a registered agent in this tree) is archived.
    pub fn is_archived(&self, id: ConversationId) -> bool {
        match self.agents.get(&id) {
            Some(record) => record.archived,
            None => self.root_archived,
        }
    }

    /// Active (non-archived, non-refused) agent holding `name`, if any.
    pub(crate) fn active_named(&self, name: &str) -> Option<&AgentRecord> {
        self.agents.values().find(|record| {
            !record.archived
                && !matches!(record.binding, AgentBindingState::Refused { .. })
                && record.name == name
        })
    }

    /// Suggests a free active name when `base` collides with an existing active agent.
    pub(crate) fn suggest_free_name(&self, base: &str) -> String {
        for n in 2u64.. {
            let candidate = format!("{base} {n}");
            if !is_reserved_name(&candidate) && self.active_named(&candidate).is_none() {
                return candidate;
            }
        }
        unreachable!("u64 space cannot be exhausted by active agent names")
    }
}

/// What of a subagent's conversation has been delivered to each sender (keyed by sender conversation ID).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DeliveredDoc {
    #[serde(default)]
    pub senders: BTreeMap<String, DeliveredMark>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DeliveredMark {
    #[serde(default)]
    pub answer: u64,
    #[serde(default)]
    pub stops: u64,
}

impl Document for DeliveredDoc {
    const KIND: &'static str = "delivered";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        true
    }
}

/// Counts explicit stops before abort so carriers distinguish real stops from retries/errors
/// and report each stop at most once per sender.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StopsDoc {
    #[serde(default)]
    pub count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<StoppedRun>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub(crate) enum StoppedRun {
    Submission { id: SubmissionId },
    Task { id: TaskId },
}

impl Document for StopsDoc {
    const KIND: &'static str = "stops";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        true
    }
}

/// Returns the current stop counter of `conversation` without mutating `StopsDoc`.
pub(crate) async fn stop_count_of(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<u64, SessionError> {
    Ok(tx
        .existing_doc::<StopsDoc>(conversation)
        .await?
        .map(|s| s.count)
        .unwrap_or(0))
}

/// Records an explicit stop on `conversation` before calling `abort_conversation` and returns the
/// incremented stop counter.
pub(crate) async fn record_stop(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<u64, SessionError> {
    let run = {
        let live = tx.existing_doc::<Live>(conversation).await?;
        live.and_then(|live| live.run.as_ref()).map(|run| {
            if let Some(first) = run.inputs.first().copied() {
                StoppedRun::Submission { id: first }
            } else {
                StoppedRun::Task { id: run.task }
            }
        })
    };
    let stops = tx.doc(conversation, StopsDoc::default).await?;
    stops.count += 1;
    stops.run = run;
    Ok(stops.count)
}

/// Live carriers targeting this conversation that have not yet queued their current attempt
/// (in `Bind`, `Setup`, `Deliver`, or `Ask`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CarriersDoc {
    #[serde(default)]
    pub pending: Vec<PendingCarrier>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PendingCarrier {
    pub task: TaskId,
    pub from: ConversationId,
    /// Launcher `ToolTask` sleeping in `ToolAt::AwaitBind` (for deferred detached spawns).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launcher: Option<TaskId>,
}

impl Document for CarriersDoc {
    const KIND: &'static str = "agent-carriers";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        true
    }
}

async fn add_pending_carrier(
    tx: &mut Tx<'_>,
    target: ConversationId,
    carrier: PendingCarrier,
) -> Result<(), SessionError> {
    let doc = tx.doc(target, CarriersDoc::default).await?;
    if !doc.pending.iter().any(|p| p.task == carrier.task) {
        doc.pending.push(carrier);
    }
    Ok(())
}

async fn take_pending_carrier(
    tx: &mut Tx<'_>,
    target: ConversationId,
    task: TaskId,
) -> Result<bool, SessionError> {
    let Some(doc) = tx.existing_doc::<CarriersDoc>(target).await? else {
        return Ok(false);
    };
    let before = doc.pending.len();
    doc.pending.retain(|p| p.task != task);
    Ok(doc.pending.len() != before)
}

/// Sent to active/queued carriers belonging to the caller of `stop` so the stopping caller is not
/// echoed back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Quiet {}

impl Quiet {
    pub(crate) const KEY: &'static str = "quiet";
}

impl Signal for Quiet {
    const NAME: &'static str = "agent-quiet";
    const VERSION: u32 = 1;
}

/// Sent to pre-queue carriers (and deferred spawn launchers) when their target is stopped or
/// archived before the carrier queues its submission.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StopSignal {
    /// `"aborted"` or `"archived"`.
    pub reason: String,
    /// True when the stopper is the carrier's own sender (or a launcher already reported the stop).
    pub quiet: bool,
    /// The `StopsDoc.count` recorded for this stop/archive event.
    pub stop_count: u64,
}

impl StopSignal {
    pub(crate) const KEY: &'static str = "stop";
}

impl Signal for StopSignal {
    const NAME: &'static str = "agent-stop";
    const VERSION: u32 = 1;
}

/// Sent when external identity binding settles for a deferred spawn.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BindSignal(pub BindDecision);

impl BindSignal {
    pub(crate) const KEY: &'static str = "bind";
}

impl Signal for BindSignal {
    const NAME: &'static str = "agent-bind";
    const VERSION: u32 = 1;
}

/// Tiny background task that owns a subagent conversation and its initial `Carrier`.
/// Completes immediately and rests in `Completing` while the child has work.
pub(crate) struct Anchor;

impl Task for Anchor {
    const KIND: &'static str = "anchor";
    const VERSION: u32 = 1;
    type Input = ();
    type Checkpoint = ();
    type Output = ();

    fn start(_: &()) {}

    async fn run(&self, run: &Run<Self>, _: ()) -> Result<(), TaskError> {
        run.commit(async |_| Ok::<_, SessionError>(Step::Done(())))
            .await?;
        Ok(())
    }

    async fn abort(&self, run: &Run<Self>, _: ()) -> Result<(), TaskError> {
        run.commit(async |_| {
            Ok::<_, SessionError>(Step::Aborted {
                reason: None,
                result: None,
            })
        })
        .await?;
        Ok(())
    }
}

/// Per-request durable delivery task (`Bind -> Setup -> Deliver -> Settled(1|2) -> Ask -> Archive`).
pub(crate) struct Carrier(pub Rc<Host>);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CarrierInput {
    pub root: ConversationId,
    pub to: ConversationId,
    pub name: String,
    pub from: ConversationId,
    pub from_name: String,
    pub text: String,
    pub first: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waits: Option<WaitSpec>,
    #[serde(default)]
    pub needs_binding: bool,
    /// The program host task that originated this request, if invoked inside a program.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_program: Option<TaskId>,
    /// The sender's stable run origin task ID (`LiveRun::origin`), when invoked outside a movable
    /// program host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_run: Option<TaskId>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct WaitSpec {
    pub reply: bool,
    pub archive: bool,
    /// Frozen reply schema kept on the carrier so `phase_ask` can re-arm `ReplyDoc` for the one
    /// corrective turn after `runs::end` clears `ReplyDoc` at the end of attempt 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub(crate) enum CarrierState {
    Bind,
    Setup,
    Deliver,
    Settled {
        attempt: u8,
        #[serde(default)]
        stop_count: u64,
    },
    Ask,
    Archive {
        outcome: AgentOutcome,
    },
}

/// Result of a settled message to a subagent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub(crate) enum AgentOutcome {
    Answered {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reply: Option<Value>,
    },
    Failed {
        text: String,
    },
    Stopped {
        text: String,
    },
}

const NO_CLOSING: &str = "It left no closing message.";
const STOPPED_TEXT: &str = "The agent was stopped.";
const STOPPED_BEFORE_RUN_TEXT: &str = "The agent was stopped before this request ran.";
const ARCHIVED_BEFORE_RUN_TEXT: &str = "The agent was archived before this request ran.";

fn stopped_outcome(reason: &str, ran: bool) -> AgentOutcome {
    let text = match (reason, ran) {
        ("archived", false) => ARCHIVED_BEFORE_RUN_TEXT,
        (_, false) => STOPPED_BEFORE_RUN_TEXT,
        (_, true) => STOPPED_TEXT,
    };
    AgentOutcome::Stopped { text: text.into() }
}

impl AgentOutcome {
    fn to_waited_value(&self, has_schema: bool) -> Value {
        match self {
            AgentOutcome::Answered { text, reply } => {
                if has_schema {
                    match reply {
                        Some(value) => json!({ "result": value }),
                        None => json!({ "error": "It answered without calling reply." }),
                    }
                } else {
                    json!({ "text": text })
                }
            }
            AgentOutcome::Failed { text } | AgentOutcome::Stopped { text } => {
                json!({ "error": text })
            }
        }
    }

    fn report_text(&self, name: &str) -> String {
        match self {
            AgentOutcome::Answered { text, .. } => format!("[agent: {name}]\n{text}"),
            AgentOutcome::Failed { text } => format!("[agent: {name} failed]\n{text}"),
            AgentOutcome::Stopped { text } => format!("[agent: {name} stopped]\n{text}"),
        }
    }
}

impl Task for Carrier {
    const KIND: &'static str = "carrier";
    const VERSION: u32 = 1;
    type Input = CarrierInput;
    type Checkpoint = CarrierState;
    type Output = Option<AgentOutcome>;

    fn start(input: &CarrierInput) -> CarrierState {
        if input.needs_binding {
            CarrierState::Bind
        } else {
            CarrierState::Setup
        }
    }

    async fn run(&self, run: &Run<Self>, at: CarrierState) -> Result<(), TaskError> {
        match at {
            CarrierState::Bind => self.phase_bind(run).await,
            CarrierState::Setup => self.phase_setup(run).await,
            CarrierState::Deliver => self.phase_deliver(run).await,
            CarrierState::Settled {
                attempt,
                stop_count,
            } => self.phase_settled(run, attempt, stop_count).await,
            CarrierState::Ask => self.phase_ask(run).await,
            CarrierState::Archive { outcome } => self.phase_archive(run, outcome).await,
        }
    }

    async fn abort(&self, run: &Run<Self>, _: CarrierState) -> Result<(), TaskError> {
        let input = run.input();
        run.commit(async |tx| {
            let _ = take_pending_carrier(tx, input.to, run.id()).await?;
            if input.waits.as_ref().is_some_and(|w| w.reply) {
                clear_reply_schema(tx, input.root, input.to).await?;
            }
            Ok::<_, SessionError>(Step::Aborted {
                reason: None,
                result: None,
            })
        })
        .await?;
        Ok(())
    }
}

impl Carrier {
    async fn phase_bind(&self, run: &Run<Self>) -> Result<(), TaskError> {
        let input = run.input();
        if let Some(Signalled::Value(stop)) = run.signal::<StopSignal>(StopSignal::KEY).await? {
            return self.end_stopped(run, stop, false).await;
        }
        match run.signal::<BindSignal>(BindSignal::KEY).await? {
            Some(Signalled::Value(BindSignal(BindDecision::Bound { .. }))) => {
                run.commit(async |_| Ok::<_, SessionError>(Step::Go(CarrierState::Setup)))
                    .await?;
                Ok(())
            }
            Some(Signalled::Value(BindSignal(BindDecision::Refused { reason }))) => {
                let outcome = AgentOutcome::Failed {
                    text: format!("Agent binding refused: {reason}"),
                };
                self.end_unsent(run, outcome).await
            }
            Some(Signalled::Expired) => {
                let outcome = AgentOutcome::Failed {
                    text: "Agent binding expired before the host registered this agent.".into(),
                };
                self.end_unsent(run, outcome).await
            }
            None => {
                // Belt-and-suspenders check in case binding already settled before sleep.
                let registry = run.session().snapshot::<Registry>(input.root).await?;
                if registry.as_ref().is_some_and(|reg| reg.retired) {
                    run.commit(async |tx| {
                        let _ = take_pending_carrier(tx, input.to, run.id()).await?;
                        Ok::<_, SessionError>(Step::Done(None))
                    })
                    .await?;
                    return Ok(());
                }
                if let Some(rec) = registry.as_ref().and_then(|reg| reg.agents.get(&input.to)) {
                    match &rec.binding {
                        AgentBindingState::Bound { .. } => {
                            run.commit(async |_| {
                                Ok::<_, SessionError>(Step::Go(CarrierState::Setup))
                            })
                            .await?;
                            return Ok(());
                        }
                        AgentBindingState::Refused { reason } => {
                            let outcome = AgentOutcome::Failed {
                                text: format!("Agent binding refused: {reason}"),
                            };
                            return self.end_unsent(run, outcome).await;
                        }
                        AgentBindingState::Pending { .. } => {}
                    }
                }
                run.commit(async |_| {
                    Ok::<_, SessionError>(Step::Sleep {
                        then: CarrierState::Bind,
                        until: None,
                        signals: vec![
                            BindSignal::key(BindSignal::KEY),
                            StopSignal::key(StopSignal::KEY),
                        ],
                    })
                })
                .await?;
                Ok(())
            }
        }
    }

    async fn phase_setup(&self, run: &Run<Self>) -> Result<(), TaskError> {
        let input = run.input();
        if let Some(Signalled::Value(stop)) = run.signal::<StopSignal>(StopSignal::KEY).await? {
            return self.end_stopped(run, stop, false).await;
        }
        let registry = run.session().snapshot::<Registry>(input.root).await?;
        if registry.as_ref().is_some_and(|reg| reg.retired) {
            run.commit(async |tx| {
                let _ = take_pending_carrier(tx, input.to, run.id()).await?;
                Ok::<_, SessionError>(Step::Done(None))
            })
            .await?;
            return Ok(());
        }
        if let Some(record) = registry.as_ref().and_then(|reg| reg.agents.get(&input.to)) {
            match &record.binding {
                AgentBindingState::Refused { reason } => {
                    let outcome = AgentOutcome::Failed {
                        text: format!("Agent binding refused: {reason}"),
                    };
                    return self.end_unsent(run, outcome).await;
                }
                AgentBindingState::Pending { .. } => {
                    run.commit(async |_| Ok::<_, SessionError>(Step::Go(CarrierState::Bind)))
                        .await?;
                    return Ok(());
                }
                AgentBindingState::Bound { .. } => {}
            }
        }
        // Validate model, provider credentials (`available()`), and effort before dispatch
        // (catches provider or credential loss across restarts).
        let settings = run
            .session()
            .snapshot::<Settings>(input.to)
            .await?
            .unwrap_or_default();
        if let Err(why) = self.0.validate_settings_model(&settings) {
            let outcome = AgentOutcome::Failed {
                text: format!("no_model: {why}"),
            };
            return self.end_unsent(run, outcome).await;
        }
        run.commit(async |_| Ok::<_, SessionError>(Step::Go(CarrierState::Deliver)))
            .await?;
        Ok(())
    }

    async fn phase_deliver(&self, run: &Run<Self>) -> Result<(), TaskError> {
        let input = run.input();
        if let Some(Signalled::Value(stop)) = run.signal::<StopSignal>(StopSignal::KEY).await? {
            return self.end_stopped(run, stop, false).await;
        }
        let request_id = carrier_request_id(run.id(), 1);
        let key = settled_key(1);
        let notify = SubmissionNotify {
            task_id: run.id(),
            key: key.clone(),
        };
        let mut started = false;
        let mut cancelled_in_commit = false;
        run.commit(async |tx| {
            let existing = tx.submission_by_request(input.to, &request_id).await?;
            let was_pending = take_pending_carrier(tx, input.to, run.id()).await?;
            if existing.is_none() && !was_pending {
                cancelled_in_commit = true;
                return Ok::<_, SessionError>(Step::Stay);
            }
            let stop_count = tx
                .existing_doc::<StopsDoc>(input.to)
                .await?
                .map(|s| s.count)
                .unwrap_or(0);
            if existing.is_none() {
                let has_agent_tool = if input.first {
                    let registry = tx.existing_doc::<Registry>(input.root).await?.cloned();
                    grantable_tool_names(&self.0, registry.as_ref(), input.to)
                        .iter()
                        .any(|tool| tool == AGENT_TOOL)
                } else {
                    false
                };
                let body = format_carrier_message(input, has_agent_tool);
                let ask = Ask::Agent {
                    from: input.from,
                    from_name: input.from_name.clone(),
                    report: false,
                    content: vec![Part::text(body)],
                };
                let (_, has_started) =
                    runs::queue_with_notify(tx, input.to, Some(request_id), ask, Some(notify))
                        .await?;
                started = has_started;
            }
            Ok::<_, SessionError>(Step::Sleep {
                then: CarrierState::Settled {
                    attempt: 1,
                    stop_count,
                },
                until: None,
                signals: vec![SubmissionSettled::key(key)],
            })
        })
        .await?;
        if cancelled_in_commit {
            if let Some(Signalled::Value(stop)) = run.signal::<StopSignal>(StopSignal::KEY).await? {
                return self.end_stopped(run, stop, false).await;
            }
            let stop_count = run
                .session()
                .snapshot::<StopsDoc>(input.to)
                .await?
                .map(|s| s.count)
                .unwrap_or(0);
            return self
                .end_stopped(
                    run,
                    StopSignal {
                        reason: "aborted".into(),
                        quiet: false,
                        stop_count,
                    },
                    false,
                )
                .await;
        }
        self.0.report_run(input.to, None, started);
        Ok(())
    }

    async fn phase_ask(&self, run: &Run<Self>) -> Result<(), TaskError> {
        let input = run.input();
        if let Some(Signalled::Value(stop)) = run.signal::<StopSignal>(StopSignal::KEY).await? {
            return self.end_stopped(run, stop, true).await;
        }
        let request_id = carrier_request_id(run.id(), 2);
        let key = settled_key(2);
        let notify = SubmissionNotify {
            task_id: run.id(),
            key: key.clone(),
        };
        let mut started = false;
        let mut cancelled_in_commit = false;
        let mut archived_in_commit = false;
        run.commit(async |tx| {
            let existing = tx.submission_by_request(input.to, &request_id).await?;
            let was_pending = take_pending_carrier(tx, input.to, run.id()).await?;
            let target_archived = tx
                .existing_doc::<Registry>(input.root)
                .await?
                .and_then(|reg| reg.agents.get(&input.to))
                .is_some_and(|rec| rec.archived);
            if existing.is_none() && (!was_pending || target_archived) {
                clear_reply_schema(tx, input.root, input.to).await?;
                cancelled_in_commit = true;
                archived_in_commit = target_archived;
                return Ok::<_, SessionError>(Step::Stay);
            }
            // Re-arm ReplyDoc for the corrective attempt (cleared at the end of attempt 1).
            if let Some(schema) = input.waits.as_ref().and_then(|w| w.schema.as_ref()) {
                *tx.doc(input.to, || ReplyDoc {
                    schema: schema.clone(),
                })
                .await? = ReplyDoc {
                    schema: schema.clone(),
                };
                if let Some(reg) = tx.existing_doc::<Registry>(input.root).await?
                    && let Some(rec) = reg.agents.get_mut(&input.to)
                {
                    rec.has_reply_schema = true;
                }
            }
            let stop_count = tx
                .existing_doc::<StopsDoc>(input.to)
                .await?
                .map(|s| s.count)
                .unwrap_or(0);
            if existing.is_none() {
                let ask = Ask::Agent {
                    from: input.from,
                    from_name: input.from_name.clone(),
                    report: false,
                    content: vec![Part::text(ASK_REPLY)],
                };
                let (_, has_started) =
                    runs::queue_with_notify(tx, input.to, Some(request_id), ask, Some(notify))
                        .await?;
                started = has_started;
            }
            Ok::<_, SessionError>(Step::Sleep {
                then: CarrierState::Settled {
                    attempt: 2,
                    stop_count,
                },
                until: None,
                signals: vec![SubmissionSettled::key(key)],
            })
        })
        .await?;
        if cancelled_in_commit {
            if let Some(Signalled::Value(stop)) = run.signal::<StopSignal>(StopSignal::KEY).await? {
                return self.end_stopped(run, stop, true).await;
            }
            let stop_count = run
                .session()
                .snapshot::<StopsDoc>(input.to)
                .await?
                .map(|s| s.count)
                .unwrap_or(0);
            return self
                .end_stopped(
                    run,
                    StopSignal {
                        reason: if archived_in_commit {
                            "archived".into()
                        } else {
                            "aborted".into()
                        },
                        quiet: false,
                        stop_count,
                    },
                    true,
                )
                .await;
        }
        self.0.report_run(input.to, None, started);
        Ok(())
    }

    async fn phase_settled(
        &self,
        run: &Run<Self>,
        attempt: u8,
        stop_count: u64,
    ) -> Result<(), TaskError> {
        let input = run.input();
        let key = settled_key(attempt);
        let Some(Signalled::Value(SubmissionSettled(record))) = run.signal(&key).await? else {
            return Err(TaskError::new("carrier woke without its settlement"));
        };
        let outcome = outcome_from_submission(run.session(), input.to, &record).await?;
        let sender_key = sender_key_of(input.from);

        if let Some(waits) = &input.waits {
            run.commit(async |tx| {
                if let SubmissionProgress::Input(InputProgress::Done { answer, .. }) =
                    &record.progress
                {
                    mark_delivered(tx, input.to, &sender_key, *answer).await?;
                }
                if waits.reply
                    && attempt == 1
                    && matches!(&outcome, AgentOutcome::Answered { reply: None, .. })
                {
                    let target_archived = tx
                        .existing_doc::<Registry>(input.root)
                        .await?
                        .and_then(|reg| reg.agents.get(&input.to))
                        .is_some_and(|rec| rec.archived);
                    let cur_stops = tx
                        .existing_doc::<StopsDoc>(input.to)
                        .await?
                        .map(|s| s.count)
                        .unwrap_or(0);
                    if target_archived || cur_stops > stop_count {
                        clear_reply_schema(tx, input.root, input.to).await?;
                        let stopped = stopped_outcome(
                            if target_archived {
                                "archived"
                            } else {
                                "aborted"
                            },
                            true,
                        );
                        // Stop never archives, even for `once: true` agents.
                        return Ok::<_, SessionError>(Step::Done(Some(stopped)));
                    }
                    add_pending_carrier(
                        tx,
                        input.to,
                        PendingCarrier {
                            task: run.id(),
                            from: input.from,
                            launcher: None,
                        },
                    )
                    .await?;
                    return Ok(Step::Go(CarrierState::Ask));
                }
                if waits.reply {
                    clear_reply_schema(tx, input.root, input.to).await?;
                }
                if waits.archive && !matches!(outcome, AgentOutcome::Stopped { .. }) {
                    Ok(Step::Go(CarrierState::Archive { outcome }))
                } else {
                    Ok(Step::Done(Some(outcome)))
                }
            })
            .await?;
            return Ok(());
        }

        // Detached delivery: apply DeliveredDoc + StopsDoc + Quiet deduplication atomically.
        let quiet = run.signal::<Quiet>(Quiet::KEY).await?.is_some();
        let mut started = false;
        let report_req_id = format!("agent-report:{}", run.id());
        run.commit(async |tx| {
            let registry = tx.existing_doc::<Registry>(input.root).await?;
            if registry.as_ref().is_some_and(|reg| reg.retired) {
                return Ok::<_, SessionError>(Step::Done(None));
            }
            let sender_archived = registry
                .as_ref()
                .is_some_and(|reg| reg.is_archived(input.from));

            let should_send = match &record.progress {
                SubmissionProgress::Input(InputProgress::Done { answer, .. }) => {
                    // An answer that won the race still reports even if Quiet was sent.
                    let delivered = tx.doc(input.to, DeliveredDoc::default).await?;
                    let mark = delivered.senders.entry(sender_key.clone()).or_default();
                    if answer.0 <= mark.answer {
                        false
                    } else {
                        mark.answer = answer.0;
                        true
                    }
                }
                SubmissionProgress::Input(InputProgress::Unanswered { why, .. })
                    if why.reason == "aborted" || why.reason == "archived" =>
                {
                    if quiet {
                        false
                    } else {
                        let stops = tx
                            .existing_doc::<StopsDoc>(input.to)
                            .await?
                            .map(|s| s.count)
                            .unwrap_or(0);
                        let delivered = tx.doc(input.to, DeliveredDoc::default).await?;
                        let mark = delivered.senders.entry(sender_key.clone()).or_default();
                        if stops == 0 || stops <= mark.stops {
                            false
                        } else {
                            mark.stops = stops;
                            true
                        }
                    }
                }
                _ => true,
            };

            if should_send {
                started = deliver_to_sender(
                    tx,
                    input.from,
                    sender_archived,
                    input.to,
                    &input.name,
                    true,
                    outcome.report_text(&input.name),
                    Some(report_req_id),
                )
                .await?;
            }
            Ok::<_, SessionError>(Step::Done(None))
        })
        .await?;
        self.0.report_run(input.from, None, started);
        Ok(())
    }

    async fn phase_archive(&self, run: &Run<Self>, outcome: AgentOutcome) -> Result<(), TaskError> {
        let input = run.input();
        run.commit(async |tx| {
            // Auto-archive `once` after success or failure unless new work intervened.
            let has_live_work = tx
                .existing_doc::<Live>(input.to)
                .await?
                .is_some_and(|live| {
                    live.run.is_some() || !live.programs.is_empty() || !live.background.is_empty()
                });
            let has_pending_carriers = tx
                .existing_doc::<CarriersDoc>(input.to)
                .await?
                .is_some_and(|doc| !doc.pending.is_empty());
            let mut has_queued_work = false;
            if let Some(inbox) = tx.existing_doc::<Inbox>(input.to).await?.cloned() {
                for item in &inbox.items {
                    if !runs::is_notice(tx, item).await? {
                        has_queued_work = true;
                        break;
                    }
                }
            }
            if !has_live_work && !has_pending_carriers && !has_queued_work {
                stop_target(tx, input.root, input.to, None, true).await?;
            }
            Ok::<_, SessionError>(Step::Done(Some(outcome)))
        })
        .await?;
        Ok(())
    }

    async fn end_stopped(
        &self,
        run: &Run<Self>,
        stop: StopSignal,
        ran: bool,
    ) -> Result<(), TaskError> {
        let input = run.input();
        let outcome = stopped_outcome(&stop.reason, ran);
        let sender_key = sender_key_of(input.from);
        if let Some(waits) = &input.waits {
            run.commit(async |tx| {
                let _ = take_pending_carrier(tx, input.to, run.id()).await?;
                if waits.reply {
                    clear_reply_schema(tx, input.root, input.to).await?;
                }
                // Stop never archives a `once: true` agent; only an explicit archive does.
                Ok::<_, SessionError>(Step::Done(Some(outcome)))
            })
            .await?;
            return Ok(());
        }
        let mut started = false;
        let report_req_id = format!("agent-report:{}", run.id());
        run.commit(async |tx| {
            let _ = take_pending_carrier(tx, input.to, run.id()).await?;
            let registry = tx.existing_doc::<Registry>(input.root).await?;
            if registry.as_ref().is_some_and(|reg| reg.retired) {
                return Ok::<_, SessionError>(Step::Done(None));
            }
            if stop.quiet {
                return Ok(Step::Done(None));
            }
            let sender_archived = registry
                .as_ref()
                .is_some_and(|reg| reg.is_archived(input.from));
            let stops = if stop.stop_count > 0 {
                stop.stop_count
            } else {
                tx.existing_doc::<StopsDoc>(input.to)
                    .await?
                    .map(|s| s.count)
                    .unwrap_or(0)
            };
            let delivered = tx.doc(input.to, DeliveredDoc::default).await?;
            let mark = delivered.senders.entry(sender_key.clone()).or_default();
            let should_send = stops == 0 || stops > mark.stops;
            if should_send {
                if stops > mark.stops {
                    mark.stops = stops;
                }
                started = deliver_to_sender(
                    tx,
                    input.from,
                    sender_archived,
                    input.to,
                    &input.name,
                    true,
                    outcome.report_text(&input.name),
                    Some(report_req_id),
                )
                .await?;
            }
            Ok::<_, SessionError>(Step::Done(None))
        })
        .await?;
        self.0.report_run(input.from, None, started);
        Ok(())
    }

    async fn end_unsent(&self, run: &Run<Self>, outcome: AgentOutcome) -> Result<(), TaskError> {
        let input = run.input();
        if let Some(waits) = &input.waits {
            run.commit(async |tx| {
                let _ = take_pending_carrier(tx, input.to, run.id()).await?;
                if waits.reply {
                    clear_reply_schema(tx, input.root, input.to).await?;
                }
                if waits.archive {
                    Ok::<_, SessionError>(Step::Go(CarrierState::Archive { outcome }))
                } else {
                    Ok(Step::Done(Some(outcome)))
                }
            })
            .await?;
            return Ok(());
        }
        let mut started = false;
        let report_req_id = format!("agent-report:{}", run.id());
        run.commit(async |tx| {
            let _ = take_pending_carrier(tx, input.to, run.id()).await?;
            let registry = tx.existing_doc::<Registry>(input.root).await?;
            if registry.as_ref().is_some_and(|reg| reg.retired) {
                return Ok::<_, SessionError>(Step::Done(None));
            }
            let sender_archived = registry
                .as_ref()
                .is_some_and(|reg| reg.is_archived(input.from));
            started = deliver_to_sender(
                tx,
                input.from,
                sender_archived,
                input.to,
                &input.name,
                true,
                outcome.report_text(&input.name),
                Some(report_req_id),
            )
            .await?;
            Ok::<_, SessionError>(Step::Done(None))
        })
        .await?;
        self.0.report_run(input.from, None, started);
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
async fn deliver_to_sender(
    tx: &mut Tx<'_>,
    recipient: ConversationId,
    recipient_archived: bool,
    from: ConversationId,
    from_name: &str,
    report: bool,
    text: String,
    request_id: Option<String>,
) -> Result<bool, SessionError> {
    if recipient_archived {
        let message = Message::User(UserMessage {
            content: vec![Part::text(text)],
            timestamp: tx.now(),
        });
        let note = Note::AgentMessage {
            from,
            from_name: from_name.to_owned(),
            report,
        };
        let kind = if report {
            "agent-report"
        } else {
            "agent-message"
        };
        runs::append(tx, recipient, kind, &message, Some(note)).await?;
        return Ok(false);
    }
    if let Some(req) = &request_id
        && tx.submission_by_request(recipient, req).await?.is_some()
    {
        return Ok(false);
    }
    let ask = Ask::Agent {
        from,
        from_name: from_name.to_owned(),
        report,
        content: vec![Part::text(text)],
    };
    let (_, started) = runs::queue_with_notify(tx, recipient, request_id, ask, None).await?;
    Ok(started)
}

/// Clears `ReplyDoc` on `conversation` and clears `has_reply_schema` in `root`'s `Registry`.
async fn clear_reply_schema(
    tx: &mut Tx<'_>,
    root: ConversationId,
    conversation: ConversationId,
) -> Result<(), SessionError> {
    tx.retire_doc::<ReplyDoc>(conversation).await?;
    if let Some(reg) = tx.existing_doc::<Registry>(root).await?
        && let Some(rec) = reg.agents.get_mut(&conversation)
    {
        rec.has_reply_schema = false;
    }
    Ok(())
}

/// Runs inside `runs::end` right after `run.inputs` settle and BEFORE `runs::start_next`:
/// 1. Pre-marks `DeliveredDoc` when a waited `Carrier` settles with an answer so an earlier-polled
///    detached `Carrier` from the same sender on the same run cannot emit a duplicate report.
/// 2. Retires `ReplyDoc` and clears `has_reply_schema` whenever a schema-constrained run finishes
///    so follow-up plain turns never inherit the expired `reply` tool (if attempt 1 needs a
///    corrective `ASK_REPLY`, `Carrier::phase_ask` re-arms `ReplyDoc` from `WaitSpec.schema`).
pub(crate) async fn on_run_end(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    inputs: &[SubmissionId],
    settlement: &Settlement,
) -> Result<(), SessionError> {
    let mut clear_schema_root: Option<ConversationId> = None;
    for &input_id in inputs {
        let Some(notify) = tx.submission(input_id).await?.and_then(|sub| sub.notify) else {
            continue;
        };
        let Some(task) = tx.task(notify.task_id).await? else {
            continue;
        };
        if task.kind != Carrier::KIND {
            continue;
        }
        if let Ok(carrier_input) = serde_json::from_value::<CarrierInput>(task.input.clone())
            && let Some(waits) = &carrier_input.waits
        {
            if let Settlement::Answered(answer) = settlement {
                let sender_key = sender_key_of(carrier_input.from);
                mark_delivered(tx, conversation, &sender_key, *answer).await?;
            }
            if waits.reply {
                clear_schema_root = Some(carrier_input.root);
            }
        }
    }
    if let Some(root) = clear_schema_root {
        clear_reply_schema(tx, root, conversation).await?;
    }
    Ok(())
}

async fn mark_delivered(
    tx: &mut Tx<'_>,
    to: ConversationId,
    sender_key: &str,
    answer: EntryId,
) -> Result<(), SessionError> {
    let delivered = tx.doc(to, DeliveredDoc::default).await?;
    let mark = delivered.senders.entry(sender_key.to_owned()).or_default();
    if answer.0 > mark.answer {
        mark.answer = answer.0;
    }
    Ok(())
}

fn sender_key_of(sender: ConversationId) -> String {
    sender.0.to_string()
}

fn format_carrier_message(input: &CarrierInput, has_agent_tool: bool) -> String {
    if input.first {
        let has_schema = input.waits.as_ref().is_some_and(|w| w.reply);
        let return_note = if has_schema {
            "For this task, return your final answer by calling the `reply` tool. Plain text alone is not returned."
        } else {
            "Your final message goes back to the agent that messaged you."
        };
        let intro = if has_agent_tool {
            format!(
                "You are now agent {:?}, started by {:?}. {return_note} \
                 You can also send one-way messages to \"parent\" with the `agent` tool.",
                input.name, input.from_name
            )
        } else {
            format!(
                "You are now agent {:?}, started by {:?}. {return_note}",
                input.name, input.from_name
            )
        };
        format!(
            "{intro}\n\n[from agent: {}]\n{}",
            input.from_name, input.text
        )
    } else {
        format!("[from agent: {}]\n{}", input.from_name, input.text)
    }
}

fn carrier_request_id(carrier: TaskId, attempt: u8) -> String {
    format!("agent:{}:{attempt}", carrier.0)
}

fn settled_key(attempt: u8) -> String {
    format!("settled-{attempt}")
}

fn is_reserved_name(name: &str) -> bool {
    matches!(name, "main" | "parent")
}

async fn outcome_from_submission(
    session: &Session,
    conversation: ConversationId,
    record: &attnx_kernel::SubmissionRecord,
) -> Result<AgentOutcome, SessionError> {
    match &record.progress {
        SubmissionProgress::Input(InputProgress::Done { answer, .. }) => {
            answered_at(session, conversation, *answer).await
        }
        SubmissionProgress::Input(InputProgress::Unanswered { entry, why }) => {
            let detail = why.detail.as_ref().map(|d| match d {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            });
            Ok(outcome_ended(
                &why.reason,
                detail.as_deref(),
                entry.is_some(),
            ))
        }
        _ => Ok(AgentOutcome::Failed {
            text: "Submission settled in an unexpected state.".into(),
        }),
    }
}

async fn answered_at(
    session: &Session,
    conversation: ConversationId,
    answer: EntryId,
) -> Result<AgentOutcome, SessionError> {
    let entry = session.read(move |records| records.entry(answer)).await?;
    let message = entry
        .and_then(|stored| stored.entry.model)
        .and_then(|mut m| m.drain(..).next())
        .and_then(|v| serde_json::from_value::<Message>(v).ok());
    let reply = match &message {
        Some(msg) => reply::reply_of(session, conversation, answer, msg).await?,
        None => None,
    };
    let text = match &message {
        Some(Message::Assistant(assistant)) => assistant.text(),
        _ => String::new(),
    };
    let text = if text.trim().is_empty() {
        NO_CLOSING.into()
    } else {
        text
    };
    Ok(AgentOutcome::Answered { text, reply })
}

fn outcome_ended(reason: &str, detail: Option<&str>, ran: bool) -> AgentOutcome {
    if reason == "aborted" || reason == "archived" {
        return stopped_outcome(reason, ran);
    }
    let text = match detail {
        Some(detail) if !detail.is_empty() => format!("Failed ({reason}): {detail}"),
        _ => format!("Failed ({reason})."),
    };
    AgentOutcome::Failed { text }
}

/// Summary of an agent returned by `list`, `update`, `stop`, and public inspection APIs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSummary {
    pub id: String,
    pub name: String,
    pub parent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<String>,
    pub state: AgentState,
    pub archived: bool,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    pub tools: Vec<String>,
}

/// Current execution state of an agent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AgentState {
    Working,
    Idle,
    Failed,
    Stopped,
}

/// Immediate snapshot of an agent's current or latest answer (`action: "answer"`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentAnswer {
    pub state: AgentState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Finds the root conversation of `conversation` by walking immutable `owner` links.
pub(crate) async fn root_of_tx(
    tx: &Tx<'_>,
    mut id: ConversationId,
) -> Result<ConversationId, SessionError> {
    while let Some(owner) = tx.conversation(id).await?.and_then(|c| c.owner) {
        id = owner.conversation_id;
    }
    Ok(id)
}

/// Finds the root conversation of `conversation` using a read-only `Session` handle.
pub(crate) async fn root_of_session(
    session: &Session,
    mut id: ConversationId,
) -> Result<ConversationId, SessionError> {
    loop {
        let conv = session
            .read(move |records| records.conversation(id))
            .await?;
        match conv.and_then(|c| c.owner) {
            Some(owner) => id = owner.conversation_id,
            None => return Ok(id),
        }
    }
}

/// Persists or clears the durable host actor identity for `conversation` inside an open transaction.
pub(crate) async fn set_main_actor_in_tx(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    actor: Option<MainActor>,
) -> Result<(), SessionError> {
    match actor {
        Some(actor) => {
            let doc = tx.doc(conversation, || actor.clone()).await?;
            *doc = actor;
        }
        None => {
            tx.retire_doc::<MainActor>(conversation).await?;
        }
    }
    Ok(())
}

/// Persists or clears the durable host actor identity for `conversation`.
pub(crate) async fn set_main_actor(
    session: &Session,
    conversation: ConversationId,
    actor: Option<MainActor>,
) -> Result<(), SessionError> {
    session
        .commit(async |tx| set_main_actor_in_tx(tx, conversation, actor).await)
        .await
}

/// Reads the durable host actor identity for `conversation`.
pub(crate) async fn main_actor(
    session: &Session,
    conversation: ConversationId,
) -> Result<Option<MainActor>, SessionError> {
    session.snapshot::<MainActor>(conversation).await
}

/// Lists conversations currently referenced by any live `Carrier` task (`from` or `to`) or
/// pending in `CarriersDoc` for the requested conversations.
pub(crate) async fn busy_carrier_conversations(
    session: &Session,
    requested: &[ConversationId],
) -> Result<BTreeSet<ConversationId>, SessionError> {
    let mut busy = BTreeSet::new();
    for status in [
        TaskStatus::Pending,
        TaskStatus::Running,
        TaskStatus::Waiting,
        TaskStatus::Sleeping,
        TaskStatus::Completing,
    ] {
        let mut cursor = None;
        loop {
            let query = TaskQuery {
                kind: Some(Carrier::KIND.into()),
                status: Some(status),
                ..TaskQuery::default()
            };
            let page = session
                .read(move |records| records.scan_tasks(query, SCAN_PAGE, cursor))
                .await?;
            for task in page.items {
                busy.insert(task.conversation_id);
                if let Ok(input) = serde_json::from_value::<CarrierInput>(task.input) {
                    busy.insert(input.to);
                    busy.insert(input.from);
                }
            }
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
    }
    for &id in requested {
        if session
            .snapshot::<CarriersDoc>(id)
            .await?
            .is_some_and(|doc| !doc.pending.is_empty())
        {
            busy.insert(id);
        }
    }
    Ok(busy)
}

/// Resolves the bound host actor identity for a tool call on `conversation` from durable storage.
/// Never falls back from a child agent to its root conversation.
pub(crate) async fn actor_for_session(
    session: &Session,
    conversation: ConversationId,
) -> Result<Option<CallActor>, SessionError> {
    let root = root_of_session(session, conversation).await?;
    let Some(actor) = main_actor(session, conversation).await? else {
        return Ok(None);
    };
    Ok(Some(CallActor {
        root,
        conversation,
        session: actor.session,
        anchor: actor.anchor,
    }))
}

/// The tools that `conversation` can hand to an agent: all of its own without the withheld ones.
fn grantable_tool_names(
    host: &Host,
    registry: Option<&Registry>,
    conversation: ConversationId,
) -> Vec<String> {
    effective_tool_names(host, registry, conversation, &[])
}

/// Computes the effective allowed tool names for `conversation` (excluding `reply`), intersecting
/// every ancestor's allowlist down from root with the tools of the host. `extra` is
/// `Settings::extra_tools` of `conversation`.
pub(crate) fn effective_tool_names(
    host: &Host,
    registry: Option<&Registry>,
    conversation: ConversationId,
    extra: &[String],
) -> Vec<String> {
    let mut allowed: Vec<String> = host.tool_names(extra);
    let Some(registry) = registry else {
        return allowed;
    };
    // Walk up from `conversation` to root collecting every explicit `tools_override`.
    let mut chain = Vec::new();
    let mut cursor = conversation;
    let mut seen = BTreeSet::new();
    while seen.insert(cursor) {
        if let Some(record) = registry.agents.get(&cursor) {
            if let Some(override_tools) = &record.tools_override {
                chain.push(override_tools);
            }
            cursor = record.parent;
        } else {
            break;
        }
    }
    for filter in chain {
        allowed.retain(|name| filter.iter().any(|allowed_name| allowed_name == name));
    }
    allowed
}

/// Computes the effective tool specs for `conversation`, including `reply` if `ReplyDoc` is set.
pub(crate) async fn effective_tools_for_session(
    session: &Session,
    host: &Host,
    conversation: ConversationId,
) -> Result<Vec<ToolSpec>, SessionError> {
    let root = root_of_session(session, conversation).await?;
    let registry = session.snapshot::<Registry>(root).await?;
    let settings = session.snapshot::<Settings>(conversation).await?;
    let extra = settings.unwrap_or_default().extra_tools;
    let names = effective_tool_names(host, registry.as_ref(), conversation, &extra);
    let mut specs: Vec<ToolSpec> = names
        .into_iter()
        .filter_map(|name| host.effective_spec(&name))
        .collect();
    if let Some(reply_doc) = session.snapshot::<ReplyDoc>(conversation).await? {
        specs.push(reply::reply_spec(reply_doc.schema));
    }
    Ok(specs)
}

/// Whether `tool_name` is currently allowed to execute in `conversation`.
pub(crate) async fn is_tool_allowed(
    session: &Session,
    host: &Host,
    conversation: ConversationId,
    tool_name: &str,
) -> Result<bool, SessionError> {
    if tool_name == REPLY_TOOL {
        return Ok(session.snapshot::<ReplyDoc>(conversation).await?.is_some());
    }
    let root = root_of_session(session, conversation).await?;
    let registry = session.snapshot::<Registry>(root).await?;
    let settings = session.snapshot::<Settings>(conversation).await?;
    let extra = settings.unwrap_or_default().extra_tools;
    let names = effective_tool_names(host, registry.as_ref(), conversation, &extra);
    Ok(names.iter().any(|n| n == tool_name))
}

/// Sweeps any live `Anchor` task whose owned conversation is missing or absent from its root's `Registry`.
pub(crate) async fn sweep_orphan_anchors(session: &Session) -> Result<Vec<TaskId>, SessionError> {
    let mut orphan_ids = Vec::new();
    for status in [
        TaskStatus::Pending,
        TaskStatus::Running,
        TaskStatus::Completing,
    ] {
        let mut cursor = None;
        loop {
            let query = TaskQuery {
                kind: Some(Anchor::KIND.into()),
                status: Some(status),
                ..TaskQuery::default()
            };
            let page = session
                .read(move |records| records.scan_tasks(query, SCAN_PAGE, cursor))
                .await?;
            for anchor in page.items {
                if anchor.abort_requested {
                    continue;
                }
                let conv_query = ConversationQuery {
                    owner_task: Some(anchor.id),
                    ..ConversationQuery::default()
                };
                let owned = session
                    .read(move |records| records.scan_conversations(conv_query, 1, None))
                    .await?
                    .items
                    .into_iter()
                    .next();
                let is_registered = match owned {
                    None => false,
                    Some(conv) => {
                        let root = root_of_session(session, conv.id).await?;
                        let reg = session.snapshot::<Registry>(root).await?;
                        reg.as_ref()
                            .and_then(|r| r.agents.get(&conv.id))
                            .is_some_and(|rec| rec.anchor == anchor.id)
                    }
                };
                if !is_registered {
                    orphan_ids.push(anchor.id);
                }
            }
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
    }
    if !orphan_ids.is_empty() {
        let to_abort = orphan_ids.clone();
        session
            .commit(async |tx| {
                for id in &to_abort {
                    let _ = tx.abort_task(*id).await?;
                }
                Ok::<_, SessionError>(())
            })
            .await?;
    }
    Ok(orphan_ids)
}

/// Lists pending bindings in `root`'s registry.
pub(crate) async fn pending_bindings(
    session: &Session,
    root: ConversationId,
) -> Result<Vec<PendingBinding>, SessionError> {
    let Some(registry) = session.snapshot::<Registry>(root).await? else {
        return Ok(Vec::new());
    };
    let mut pending = Vec::new();
    for rec in registry.agents.values() {
        if rec.archived {
            continue;
        }
        if let AgentBindingState::Pending { request, .. } = &rec.binding {
            pending.push(PendingBinding {
                root: rec.root,
                agent: rec.id,
                parent: rec.parent,
                name: rec.name.clone(),
                request: request.clone(),
                origin_generation: rec.origin_generation,
                origin_call: rec.origin_call.clone(),
                origin_program: rec.origin_program,
            });
        }
    }
    Ok(pending)
}

/// Applies an external identity binding decision (idempotent on exact match; rejects conflicting retries).
pub(crate) async fn bind_agent(
    session: &Session,
    root: ConversationId,
    agent: ConversationId,
    request: &str,
    decision: BindDecision,
) -> Result<BindOutcome, SessionError> {
    session
        .commit(async |tx| bind_agent_in_tx(tx, root, agent, request, decision).await)
        .await
}

pub(crate) async fn bind_agent_in_tx(
    tx: &mut Tx<'_>,
    root: ConversationId,
    agent: ConversationId,
    request: &str,
    decision: BindDecision,
) -> Result<BindOutcome, SessionError> {
    let request = request.to_owned();
    let registry = tx.doc(root, Registry::default).await?;
    let Some(rec) = registry.agents.get_mut(&agent) else {
        return Err(SessionError::Rejected(format!(
            "Agent {agent} does not belong to conversation {root}."
        )));
    };
    match &rec.binding {
        AgentBindingState::Bound { session, anchor } => match &decision {
            BindDecision::Bound {
                session: want_s,
                anchor: want_a,
            } if session == want_s && anchor == want_a => Ok(BindOutcome::AlreadyApplied),
            _ => Err(SessionError::Rejected(format!(
                "Agent {agent} is already bound to a different session."
            ))),
        },
        AgentBindingState::Refused { reason } => match &decision {
            BindDecision::Refused { reason: want } if reason == want => {
                Ok(BindOutcome::AlreadyApplied)
            }
            _ => Err(SessionError::Rejected(format!(
                "Agent {agent} binding was already refused with a different reason."
            ))),
        },
        AgentBindingState::Pending {
            request: expected,
            launcher,
            ..
        } => {
            if expected != &request {
                return Err(SessionError::Rejected(format!(
                    "Binding request {request:?} for agent {agent} does not match the pending request {expected:?}."
                )));
            }
            let launcher = *launcher;
            let anchor_task = rec.anchor;
            let signal = BindSignal(decision.clone());
            match &decision {
                BindDecision::Bound { session, anchor } => {
                    rec.binding = AgentBindingState::Bound {
                        session: session.clone(),
                        anchor: anchor.clone(),
                    };
                    if let Some(bound_session) = session {
                        let actor = MainActor {
                            session: bound_session.clone(),
                            anchor: anchor.clone(),
                        };
                        let doc = tx.doc(agent, || actor.clone()).await?;
                        *doc = actor;
                    }
                    // Signal only carriers still in `CarriersDoc.pending` (an agent archived
                    // during `Bind` already drained `CarriersDoc.pending` and must not run).
                    // Clear `launcher` on each entry once signalled so a later stop/archive
                    // before `Deliver` reports through the Carrier instead of targeting the
                    // already-completed launcher.
                    let pending: Vec<PendingCarrier> =
                        match tx.existing_doc::<CarriersDoc>(agent).await? {
                            Some(doc) => {
                                let snapshot = doc.pending.clone();
                                for item in &mut doc.pending {
                                    item.launcher = None;
                                }
                                snapshot
                            }
                            None => Vec::new(),
                        };
                    for item in pending {
                        let _ = tx.signal(item.task, BindSignal::KEY, &signal).await?;
                        if let Some(l) = item.launcher {
                            let _ = tx.signal(l, BindSignal::KEY, &signal).await?;
                        }
                    }
                }
                BindDecision::Refused { reason } => {
                    rec.binding = AgentBindingState::Refused {
                        reason: reason.clone(),
                    };
                    rec.archived = true;
                    clear_reply_schema(tx, root, agent).await?;
                    let pending: Vec<PendingCarrier> = tx
                        .existing_doc::<CarriersDoc>(agent)
                        .await?
                        .map(|doc| std::mem::take(&mut doc.pending))
                        .unwrap_or_default();
                    for item in pending {
                        if let Some(l) = item.launcher {
                            let _ = tx.signal(l, BindSignal::KEY, &signal).await?;
                        } else {
                            let _ = tx.signal(item.task, BindSignal::KEY, &signal).await?;
                        }
                    }
                    if let Some(l) = launcher {
                        let _ = tx.signal(l, BindSignal::KEY, &signal).await?;
                        // Detached deferred spawn: launcher already returned the refusal,
                        // so abort Anchor (and its initial Carrier) to avoid duplicate reports.
                        tx.abort_task(anchor_task).await?;
                    }
                }
            }
            Ok(BindOutcome::Applied)
        }
    }
}

/// Computes an `AgentSummary` for `rec` using current `Live` and `Settings` documents.
pub(crate) async fn summarize_record(
    session: &Session,
    host: &Host,
    registry: &Registry,
    rec: &AgentRecord,
) -> Result<AgentSummary, SessionError> {
    let live = session.snapshot::<Live>(rec.id).await?.unwrap_or_default();
    let settings = session
        .snapshot::<Settings>(rec.id)
        .await?
        .unwrap_or_default();
    let state = state_of_live(&live);
    let mut tools = effective_tool_names(host, Some(registry), rec.id, &settings.extra_tools);
    if rec.has_reply_schema {
        tools.push(REPLY_TOOL.into());
    }
    Ok(AgentSummary {
        id: rec.id.0.to_string(),
        name: rec.name.clone(),
        parent: rec.parent.0.to_string(),
        program: rec.origin_program.map(|p| p.0.to_string()),
        state,
        archived: rec.archived,
        model: settings.model.map(|m| m.to_string()).unwrap_or_default(),
        effort: settings.effort,
        tools,
    })
}

async fn summarize_record_tx(
    tx: &mut Tx<'_>,
    host: &Host,
    registry: &Registry,
    rec: &AgentRecord,
) -> Result<AgentSummary, SessionError> {
    let live = tx
        .existing_doc::<Live>(rec.id)
        .await?
        .cloned()
        .unwrap_or_default();
    let settings = tx
        .existing_doc::<Settings>(rec.id)
        .await?
        .cloned()
        .unwrap_or_default();
    let state = state_of_live(&live);
    let mut tools = effective_tool_names(host, Some(registry), rec.id, &settings.extra_tools);
    if rec.has_reply_schema {
        tools.push(REPLY_TOOL.into());
    }
    Ok(AgentSummary {
        id: rec.id.0.to_string(),
        name: rec.name.clone(),
        parent: rec.parent.0.to_string(),
        program: rec.origin_program.map(|p| p.0.to_string()),
        state,
        archived: rec.archived,
        model: settings.model.map(|m| m.to_string()).unwrap_or_default(),
        effort: settings.effort,
        tools,
    })
}

fn state_of_live(live: &Live) -> AgentState {
    if live.run.is_some() {
        return AgentState::Working;
    }
    if let Some(failure) = &live.failure {
        if failure.reason == attnx_telemetry::RunEnd::Aborted {
            return AgentState::Stopped;
        }
        return AgentState::Failed;
    }
    AgentState::Idle
}

/// Immediate snapshot of `target`'s current or latest answer (never waits).
pub(crate) async fn answer_of(
    session: &Session,
    target: ConversationId,
) -> Result<AgentAnswer, SessionError> {
    let live = session.snapshot::<Live>(target).await?.unwrap_or_default();
    if live.run.is_some() {
        return Ok(AgentAnswer {
            state: AgentState::Working,
            text: None,
            result: None,
            error: None,
        });
    }
    if let Some(failure) = &live.failure {
        let state = if failure.reason == attnx_telemetry::RunEnd::Aborted {
            AgentState::Stopped
        } else {
            AgentState::Failed
        };
        let error = match (&state, &failure.detail) {
            (AgentState::Stopped, _) => STOPPED_TEXT.to_owned(),
            (_, Some(detail)) if !detail.is_empty() => detail.clone(),
            _ => format!("{:?}", failure.reason),
        };
        return Ok(AgentAnswer {
            state,
            text: None,
            result: None,
            error: Some(error),
        });
    }
    // Scan descending for the newest assistant entry of this conversation.
    let mut cursor = None;
    loop {
        let query = EntryQuery {
            conversation: target,
            oldest: None,
            newest: None,
            order: Some(ScanOrder::Descending),
        };
        let page = session
            .read(move |records| records.scan_entries(query, 20, cursor))
            .await?;
        for entry in page.items {
            let Some(first) = entry.model.and_then(|mut m| m.drain(..).next()) else {
                continue;
            };
            if let Ok(Message::Assistant(_)) = serde_json::from_value::<Message>(first) {
                let outcome = answered_at(session, target, entry.id).await?;
                return Ok(match outcome {
                    AgentOutcome::Answered { text, reply } => AgentAnswer {
                        state: AgentState::Idle,
                        text: if reply.is_some() { None } else { Some(text) },
                        result: reply,
                        error: None,
                    },
                    AgentOutcome::Failed { text } => AgentAnswer {
                        state: AgentState::Failed,
                        text: None,
                        result: None,
                        error: Some(text),
                    },
                    AgentOutcome::Stopped { text } => AgentAnswer {
                        state: AgentState::Stopped,
                        text: None,
                        result: None,
                        error: Some(text),
                    },
                });
            }
        }
        cursor = page.next;
        if cursor.is_none() {
            return Ok(AgentAnswer {
                state: AgentState::Idle,
                text: None,
                result: None,
                error: None,
            });
        }
    }
}

/// Lists all registered agents under `root` (for host/person inspection).
pub(crate) async fn list_all(
    session: &Session,
    host: &Host,
    root: ConversationId,
    include_archived: bool,
) -> Result<Vec<AgentSummary>, SessionError> {
    let Some(registry) = session.snapshot::<Registry>(root).await? else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for rec in registry.agents.values() {
        if matches!(rec.binding, AgentBindingState::Refused { .. }) {
            continue;
        }
        if !include_archived && rec.archived {
            continue;
        }
        out.push(summarize_record(session, host, &registry, rec).await?);
    }
    Ok(out)
}

async fn summarize_root_tx(
    tx: &mut Tx<'_>,
    host: &Host,
    registry: &Registry,
    root: ConversationId,
) -> Result<AgentSummary, SessionError> {
    let live = tx
        .existing_doc::<Live>(root)
        .await?
        .cloned()
        .unwrap_or_default();
    let settings = tx
        .existing_doc::<Settings>(root)
        .await?
        .cloned()
        .unwrap_or_default();
    let state = state_of_live(&live);
    let tools = effective_tool_names(host, Some(registry), root, &settings.extra_tools);
    Ok(AgentSummary {
        id: root.0.to_string(),
        name: "main".into(),
        parent: root.0.to_string(),
        program: None,
        state,
        archived: registry.root_archived,
        model: settings.model.map(|m| m.to_string()).unwrap_or_default(),
        effort: settings.effort,
        tools,
    })
}

/// Archives `target` under `root` (either `root` itself or a registered agent in its tree):
/// stops its active turn and foreground programs, withdraws queued items (preserving passive
/// notices in the log), settles any pre-queue carriers, and releases an agent's active name.
/// Children and background work stay alive.
pub(crate) async fn archive_agent(
    session: &Session,
    host: &Host,
    root: ConversationId,
    target: ConversationId,
) -> Result<AgentSummary, SessionError> {
    session
        .commit(async |tx| archive_agent_in_tx(tx, host, root, target).await)
        .await
}

pub(crate) async fn archive_agent_in_tx(
    tx: &mut Tx<'_>,
    host: &Host,
    root: ConversationId,
    target: ConversationId,
) -> Result<AgentSummary, SessionError> {
    let Some(root_conv) = tx.conversation(root).await? else {
        return Err(SessionError::Rejected(format!(
            "Conversation {root} does not exist."
        )));
    };
    if root_conv.owner.is_some() {
        return Err(SessionError::Rejected(format!(
            "Conversation {root} is not a root conversation."
        )));
    }
    if tx.conversation(target).await?.is_none() || root_of_tx(tx, target).await? != root {
        return Err(SessionError::Rejected(format!(
            "Agent {target} does not belong to conversation {root}."
        )));
    }
    let reg = tx.doc(root, Registry::default).await?;
    if target != root && !reg.agents.contains_key(&target) {
        return Err(SessionError::Rejected(format!(
            "Agent {target} does not belong to conversation {root}."
        )));
    }
    stop_target(tx, root, target, None, true).await?;
    let reg = tx.doc(root, Registry::default).await?.clone();
    if target == root {
        summarize_root_tx(tx, host, &reg, root).await
    } else {
        let rec = reg.agents[&target].clone();
        summarize_record_tx(tx, host, &reg, &rec).await
    }
}

/// Restores an archived conversation under `root` (either `root` itself or a registered agent in
/// its tree), optionally assigning a new free name for a registered agent.
pub(crate) async fn restore_agent(
    session: &Session,
    host: &Host,
    root: ConversationId,
    target: ConversationId,
    new_name: Option<String>,
) -> Result<AgentSummary, SessionError> {
    session
        .commit(async |tx| restore_agent_in_tx(tx, host, root, target, new_name).await)
        .await
}

pub(crate) async fn restore_agent_in_tx(
    tx: &mut Tx<'_>,
    host: &Host,
    root: ConversationId,
    target: ConversationId,
    new_name: Option<String>,
) -> Result<AgentSummary, SessionError> {
    let Some(root_conv) = tx.conversation(root).await? else {
        return Err(SessionError::Rejected(format!(
            "Conversation {root} does not exist."
        )));
    };
    if root_conv.owner.is_some() {
        return Err(SessionError::Rejected(format!(
            "Conversation {root} is not a root conversation."
        )));
    }
    if tx.conversation(target).await?.is_none() || root_of_tx(tx, target).await? != root {
        return Err(SessionError::Rejected(format!(
            "Agent {target} does not belong to conversation {root}."
        )));
    }
    let reg = tx.doc(root, Registry::default).await?;
    if target == root {
        if new_name.is_some() {
            return Err(SessionError::Rejected(
                "A root conversation cannot be renamed on restore. Omit the name.".into(),
            ));
        }
        reg.root_archived = false;
        let reg_clone = reg.clone();
        return summarize_root_tx(tx, host, &reg_clone, root).await;
    }
    let Some(existing) = reg.agents.get(&target).cloned() else {
        return Err(SessionError::Rejected(format!(
            "Agent {target} does not belong to conversation {root}."
        )));
    };
    if matches!(existing.binding, AgentBindingState::Refused { .. }) {
        return Err(SessionError::Rejected(format!(
            "Agent {target} did not start because its session was refused, so it cannot be restored."
        )));
    }
    let desired = match new_name {
        Some(name) => validate_name(&name).map_err(SessionError::Rejected)?,
        None => existing.name.clone(),
    };
    if let Some(holder) = reg.active_named(&desired)
        && holder.id != target
    {
        let suggestion = reg.suggest_free_name(&desired);
        return Err(SessionError::Rejected(format!(
            "Active agent name {desired:?} is already in use. Pass a free name such as {suggestion:?}."
        )));
    }
    let rec = reg.agents.get_mut(&target).expect("checked above");
    rec.name = desired;
    rec.archived = false;
    let rec_clone = rec.clone();
    let reg_clone = reg.clone();
    summarize_record_tx(tx, host, &reg_clone, &rec_clone).await
}

/// Signals `Quiet` to a submission's `Carrier` ONLY if `stopper` is `Some(from)` matching that
/// carrier's sender (R1).
async fn quiet_submission_carrier_for(
    tx: &mut Tx<'_>,
    submission_id: SubmissionId,
    stopper: ConversationId,
) -> Result<(), SessionError> {
    let Some(notify) = tx.submission(submission_id).await?.and_then(|s| s.notify) else {
        return Ok(());
    };
    let Some(task) = tx.task(notify.task_id).await? else {
        return Ok(());
    };
    if task.kind != Carrier::KIND {
        return Ok(());
    }
    if let Ok(input) = serde_json::from_value::<CarrierInput>(task.input.clone())
        && input.from == stopper
    {
        let _ = tx.signal(notify.task_id, Quiet::KEY, &Quiet {}).await?;
    }
    Ok(())
}

/// Signals `Quiet` to active run carriers belonging to `stopper` (if any).
async fn quiet_run_carriers_for(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    stopper: Option<ConversationId>,
) -> Result<(), SessionError> {
    let Some(stopper) = stopper else {
        return Ok(());
    };
    let inputs: Vec<SubmissionId> = tx
        .existing_doc::<Live>(conversation)
        .await?
        .and_then(|live| live.run.as_ref())
        .map(|run| run.inputs.clone())
        .unwrap_or_default();
    for input in inputs {
        quiet_submission_carrier_for(tx, input, stopper).await?;
    }
    Ok(())
}

/// Withdraws every queued item in `conversation`'s `Inbox`, placing passive notices (`Ask::Hear`,
/// agent reports, one-way steers) into the log so they are never dropped on archive, and quieting
/// only carriers whose sender is `stopper` (R1 + R2).
async fn withdraw_all_queued(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    reason: &str,
    stopper: Option<ConversationId>,
) -> Result<(), SessionError> {
    let Some(inbox) = tx.existing_doc::<Inbox>(conversation).await? else {
        return Ok(());
    };
    let items: Vec<_> = std::mem::take(&mut inbox.items);
    for item in items {
        if runs::is_notice(tx, &item).await? {
            let (id, _) = runs::place(tx, conversation, item).await?;
            tx.settle_submission(id, runs::unanswered(reason, None))
                .await?;
            continue;
        }
        if let Some(stopper) = stopper {
            quiet_submission_carrier_for(tx, item.id, stopper).await?;
        }
        tx.settle_submission(item.id, runs::unanswered(reason, None))
            .await?;
    }
    Ok(())
}

/// Drains pre-queue carriers (`Bind`/`Setup`/`Deliver`/`Ask`) targeting `target` in the same commit
/// as a stop or archive, signalling `StopSignal` under the R1/R2 reporting rules (R3).
pub(crate) async fn cancel_pending_carriers(
    tx: &mut Tx<'_>,
    root: ConversationId,
    target: ConversationId,
    stopper: Option<ConversationId>,
    reason: &str,
    stop_count: u64,
) -> Result<(), SessionError> {
    clear_reply_schema(tx, root, target).await?;
    let pending: Vec<PendingCarrier> = tx
        .existing_doc::<CarriersDoc>(target)
        .await?
        .map(|doc| std::mem::take(&mut doc.pending))
        .unwrap_or_default();
    for item in pending {
        if let Some(launcher) = item.launcher {
            // Detached deferred spawn whose ToolTask is still in `AwaitBind`: wake launcher with
            // the failure and quiet the paired Carrier so the caller does not get a duplicate report.
            let launcher_stop = StopSignal {
                reason: reason.to_owned(),
                quiet: false,
                stop_count,
            };
            let _ = tx.signal(launcher, StopSignal::KEY, &launcher_stop).await?;
            let carrier_stop = StopSignal {
                reason: reason.to_owned(),
                quiet: true,
                stop_count,
            };
            let _ = tx.signal(item.task, StopSignal::KEY, &carrier_stop).await?;
        } else {
            let carrier_stop = StopSignal {
                reason: reason.to_owned(),
                quiet: stopper == Some(item.from),
                stop_count,
            };
            let _ = tx.signal(item.task, StopSignal::KEY, &carrier_stop).await?;
        }
    }
    Ok(())
}

/// Signals `Quiet` to an explicit set of `Carrier` tasks (used by confirmed group stops so only
/// the stopped scope's own carriers are silenced and unrelated senders still hear of the stop).
pub(crate) async fn quiet_specific_carriers(
    tx: &mut Tx<'_>,
    carriers: &BTreeSet<TaskId>,
) -> Result<(), SessionError> {
    for &carrier_id in carriers {
        let _ = tx.signal(carrier_id, Quiet::KEY, &Quiet {}).await?;
    }
    Ok(())
}

/// Cancels ONLY the named pre-queue `carriers` in `CarriersDoc(target)`, leaving any unrelated
/// senders' pending carriers untouched. Only carriers present in `quiet_carriers` are silenced.
pub(crate) async fn cancel_specific_pending_carriers(
    tx: &mut Tx<'_>,
    root: ConversationId,
    target: ConversationId,
    carriers: &BTreeSet<TaskId>,
    quiet_carriers: &BTreeSet<TaskId>,
    reason: &str,
    stop_count: u64,
) -> Result<(), SessionError> {
    if carriers.is_empty() {
        return Ok(());
    }
    let cancelled: Vec<PendingCarrier> = match tx.existing_doc::<CarriersDoc>(target).await? {
        Some(doc) => doc
            .pending
            .extract_if(.., |item| carriers.contains(&item.task))
            .collect(),
        None => Vec::new(),
    };
    let mut clear_schema = false;
    for item in cancelled {
        if let Some(task) = tx.task(item.task).await?
            && let Ok(input) = serde_json::from_value::<CarrierInput>(task.input.clone())
            && input.waits.as_ref().is_some_and(|w| w.reply)
        {
            clear_schema = true;
        }
        if let Some(launcher) = item.launcher {
            let launcher_stop = StopSignal {
                reason: reason.to_owned(),
                quiet: false,
                stop_count,
            };
            let _ = tx.signal(launcher, StopSignal::KEY, &launcher_stop).await?;
            let carrier_stop = StopSignal {
                reason: reason.to_owned(),
                quiet: true,
                stop_count,
            };
            let _ = tx.signal(item.task, StopSignal::KEY, &carrier_stop).await?;
        } else {
            let carrier_stop = StopSignal {
                reason: reason.to_owned(),
                quiet: quiet_carriers.contains(&item.task),
                stop_count,
            };
            let _ = tx.signal(item.task, StopSignal::KEY, &carrier_stop).await?;
        }
    }
    if clear_schema {
        clear_reply_schema(tx, root, target).await?;
    }
    Ok(())
}

/// Atomically stops (and optionally archives) `target`: records stop, quiets only `stopper`'s
/// carriers, aborts the active turn and foreground program hosts, withdraws queued items, and
/// cancels all pre-queue carriers.
async fn stop_target(
    tx: &mut Tx<'_>,
    root: ConversationId,
    target: ConversationId,
    stopper: Option<ConversationId>,
    archive: bool,
) -> Result<(), SessionError> {
    let reason = if archive { "archived" } else { "aborted" };
    quiet_run_carriers_for(tx, target, stopper).await?;
    let stop_count = record_stop(tx, target).await?;
    crate::program::abort_foreground_in_tx(tx, target).await?;
    tx.abort_conversation(target, false);
    if archive {
        withdraw_all_queued(tx, target, "archived", stopper).await?;
        let reg = tx.doc(root, Registry::default).await?;
        if target == root {
            reg.root_archived = true;
        } else if let Some(rec) = reg.agents.get_mut(&target) {
            rec.archived = true;
        }
    } else {
        let withdrawn = runs::extract_non_notices(tx, target).await?;
        for item in withdrawn {
            if let Some(stopper) = stopper {
                quiet_submission_carrier_for(tx, item.id, stopper).await?;
            }
            tx.settle_submission(item.id, runs::unanswered("aborted", None))
                .await?;
        }
    }
    cancel_pending_carriers(tx, root, target, stopper, reason, stop_count).await?;
    Ok(())
}

/// Checks if adding a foreground wait edge `sender -> target` would form a cycle.
/// Scans both `Live.tools` and active `Live.programs[*].slots` so programs that leave the
/// foreground stay visible to cycle detection.
async fn would_cycle(
    tx: &mut Tx<'_>,
    sender: ConversationId,
    target: ConversationId,
) -> Result<bool, SessionError> {
    let mut todo = vec![target];
    let mut seen = BTreeSet::new();
    while let Some(id) = todo.pop() {
        if id == sender {
            return Ok(true);
        }
        if !seen.insert(id) {
            continue;
        }
        if let Some(live) = tx.existing_doc::<Live>(id).await? {
            for slot in &live.tools {
                if slot.status != SlotStatus::Done
                    && let Some(waiting) = slot.waiting_for
                {
                    todo.push(waiting);
                }
            }
            for program in &live.programs {
                for slot in &program.slots {
                    if slot.status != SlotStatus::Done
                        && let Some(waiting) = slot.waiting_for
                    {
                        todo.push(waiting);
                    }
                }
            }
        }
    }
    Ok(false)
}

/// Finds `fork_point` for `context: "fork"`:
/// - During an active run, newest visible entry with `id <= Live.run.first - 1` (fresh if turn 1
///   has no prior entry).
/// - When `sender` is idle (`Live.run` is `None`, e.g. a detached background program), newest
///   visible entry of `sender` (fresh if `sender` has no entries yet).
async fn fork_point_for(
    session: &Session,
    sender: ConversationId,
) -> Result<Option<EntryId>, SessionError> {
    let live = session.snapshot::<Live>(sender).await?;
    let newest = match live.and_then(|l| l.run) {
        Some(run) => match run.first {
            Some(EntryId(first)) if first > 1 => Some(EntryId(first - 1)),
            _ => return Ok(None),
        },
        None => None,
    };
    let query = EntryQuery {
        conversation: sender,
        oldest: None,
        newest,
        order: Some(ScanOrder::Descending),
    };
    let page = session
        .read(move |records| records.scan_entries(query, 1, None))
        .await?;
    Ok(page.items.first().map(|e| e.id))
}

/// The `agent` tool exposed directly and in code mode when enabled on `Host`.
pub struct AgentTool;

impl Tool for AgentTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: AGENT_TOOL.into(),
            description: "Start, message, inspect, update, and stop agents in this session. \
                 Call directly or as `await tools.agent(...)` in code mode (returns the parsed \
                 object).\n\n\
                 Agents share this folder and its files, so keep concurrent edits on separate \
                 files. If your host offers a separate delegation tool, use that when a task needs \
                 its own checkout or handoff.\n\n\
                 By default, `spawn` and `send` run detached and return immediately. The answer \
                 arrives later as a message, so keep working or end your turn instead of polling \
                 `answer`. Pass `wait: true` when you need the answer before continuing, or \
                 `once: true` on `spawn` to wait and archive the agent afterward. To collect \
                 answers from several agents at once, make parallel waited calls in one turn, or \
                 run `await Promise.all(items.map((x) => tools.agent({ name: \"check-\" + x, \
                 task: \"Check \" + x, once: true, tools: [\"read\"] })))` in code mode.\n\n\
                 Actions:\n\
                 - `spawn` (default when `action` is omitted): start a child with `name` and \
                 `task`, plus optional `context`, `model`, `effort`, `tools`, `wait`, `once`, and \
                 `schema`. Returns `{id, name, request, tools, note?}` when detached, or \
                 `{text}`, `{result}`, or `{error}` when waited.\n\
                 - `send`: send `message` to `to` (name, `{id}`, `\"parent\"`, or `\"main\"`). \
                 Pass `wait: true` only for direct children or active siblings (`\"parent\"` and \
                 `\"main\"` take one-way messages). Sending by `{id}` to an archived direct child \
                 restores it if its name is free. Returns `{id, name, request}` when detached, or \
                 `{text}` or `{error}` when waited.\n\
                 - `list`: return `{agents, tools}` for your direct children, your siblings, and \
                 the tools you can grant.\n\
                 - `answer`: immediately read `{state, text?, result?, error?}` for a direct child \
                 or sibling without waiting.\n\
                 - `update`: change a direct child's `model`, `effort`, or `tools` for later turns \
                 (`null` resets a field to inherited). Returns its summary.\n\
                 - `stop`: stop a direct child's active turn and drop queued messages. Pass \
                 `archive: true` to archive it and free its name. Returns its summary."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["spawn", "send", "list", "answer", "update", "stop"],
                        "description": "What to do. Defaults to \"spawn\" when omitted."
                    },
                    "name": {
                        "oneOf": [
                            { "type": "string" },
                            {
                                "type": "object",
                                "properties": { "id": { "type": "string" } },
                                "required": ["id"],
                                "additionalProperties": false
                            }
                        ],
                        "description": "For spawn, a unique active name (not \"main\" or \"parent\"). For answer, update, and stop, the target's name or {id}."
                    },
                    "to": {
                        "oneOf": [
                            { "type": "string" },
                            {
                                "type": "object",
                                "properties": { "id": { "type": "string" } },
                                "required": ["id"],
                                "additionalProperties": false
                            }
                        ],
                        "description": "Target for send: an active name, {id}, \"parent\", or \"main\"."
                    },
                    "task": {
                        "type": "string",
                        "description": "Initial task for spawn."
                    },
                    "message": {
                        "type": "string",
                        "description": "Message text for send."
                    },
                    "context": {
                        "type": "string",
                        "enum": ["fresh", "fork"],
                        "description": "For spawn: \"fresh\" (default) starts clean, or \"fork\" copies history and kept values from before your current turn."
                    },
                    "model": {
                        "type": ["string", "null"],
                        "description": "For spawn or update, \"provider/model\". Omit to inherit. Pass null in update to reset to inherited."
                    },
                    "effort": {
                        "type": ["string", "null"],
                        "description": "For spawn or update, a reasoning effort supported by the model. Omit to inherit. Pass null in update to reset to inherited."
                    },
                    "tools": {
                        "type": ["array", "null"],
                        "items": { "type": "string" },
                        "description": "For spawn or update, a subset of your grantable tools (use list to see them). Pass [] for no ordinary tools (keeps reply when schema is set). Pass null in update to reset to inherited."
                    },
                    "wait": {
                        "type": "boolean",
                        "description": "Block until the turn ends and return the outcome. Cannot be combined with once."
                    },
                    "once": {
                        "type": "boolean",
                        "description": "For spawn, wait for the outcome and archive the agent afterward. Cannot be combined with wait."
                    },
                    "schema": {
                        "type": "object",
                        "description": "For spawn with wait or once, a Draft 2020-12 object JSON Schema that the agent must satisfy by calling reply."
                    },
                    "archived": {
                        "type": "boolean",
                        "description": "For list, include archived agents."
                    },
                    "archive": {
                        "type": "boolean",
                        "description": "For stop, archive the agent, withdraw all queued messages, and free its name."
                    }
                }
            }),
        }
    }

    fn can_repeat(&self) -> bool {
        // `ToolTask` handles `agent` directly with durable atomic commits and kernel waits.
        false
    }

    fn run<'a>(&'a self, _call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        futures::future::ready(Err(ToolError::Failed(
            "agent tool must execute through ToolTask".into(),
        )))
        .boxed_local()
    }
}

/// Three-state patch field for `update` (`omitted` vs `null` vs value).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum Patch<T> {
    #[default]
    Keep,
    Reset,
    Set(T),
}

fn deserialize_patch<'de, D, T>(deserializer: D) -> Result<Patch<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    match Option::<T>::deserialize(deserializer)? {
        None => Ok(Patch::Reset),
        Some(value) => Ok(Patch::Set(value)),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
enum Target {
    Name(String),
    ById(TargetId),
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct TargetId {
    id: String,
}

impl Target {
    fn parse_id(id: &str) -> Result<ConversationId, String> {
        id.parse::<u64>().map(ConversationId).map_err(|_| {
            format!(
                "Invalid agent id {id:?}. Pass the numeric id string returned by `spawn` or `list`."
            )
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
enum SpawnContext {
    #[default]
    Fresh,
    Fork,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SpawnArgs {
    #[serde(default)]
    #[allow(dead_code)]
    action: Option<String>,
    name: String,
    task: String,
    #[serde(default)]
    context: SpawnContext,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    effort: Option<String>,
    #[serde(default)]
    tools: Option<Vec<String>>,
    #[serde(default)]
    wait: Option<bool>,
    #[serde(default)]
    once: Option<bool>,
    #[serde(default)]
    schema: Option<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SendArgs {
    #[allow(dead_code)]
    action: String,
    to: Target,
    message: String,
    #[serde(default)]
    wait: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListArgs {
    #[allow(dead_code)]
    action: String,
    #[serde(default)]
    archived: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AnswerArgs {
    #[allow(dead_code)]
    action: String,
    name: Target,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateArgs {
    #[allow(dead_code)]
    action: String,
    name: Target,
    #[serde(default, deserialize_with = "deserialize_patch")]
    model: Patch<String>,
    #[serde(default, deserialize_with = "deserialize_patch")]
    effort: Patch<String>,
    #[serde(default, deserialize_with = "deserialize_patch")]
    tools: Patch<Vec<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StopArgs {
    #[allow(dead_code)]
    action: String,
    name: Target,
    #[serde(default)]
    archive: bool,
}

enum AgentAction {
    Spawn(SpawnArgs),
    Send(SendArgs),
    List(ListArgs),
    Answer(AnswerArgs),
    Update(UpdateArgs),
    Stop(StopArgs),
}

const ONE_WAY_ONLY: &str =
    "Parent and main accept one-way messages only. Retry without `wait: true`.";
const SELF_SEND: &str =
    "Cannot send a message to yourself. Choose another agent, \"parent\", or \"main\".";

fn unavailable_tool_error(tool_name: &str, grantable: &[String]) -> String {
    if grantable.is_empty() {
        format!("Tool {tool_name:?} is not available to grant. You have no grantable tools.")
    } else {
        format!(
            "Tool {tool_name:?} is not available to grant. Choose from: {}.",
            grantable.join(", ")
        )
    }
}

fn parse_action(arguments: &Map<String, Value>) -> Result<AgentAction, String> {
    let action_str = match arguments.get("action") {
        None => "spawn",
        Some(Value::String(s)) => s.as_str(),
        Some(_) => {
            return Err(
                "`action` must be one of \"spawn\", \"send\", \"list\", \"answer\", \"update\", or \"stop\"."
                    .into(),
            );
        }
    };
    let value = Value::Object(arguments.clone());
    match action_str {
        "spawn" => serde_json::from_value(value)
            .map(AgentAction::Spawn)
            .map_err(|e| e.to_string()),
        "send" => serde_json::from_value(value)
            .map(AgentAction::Send)
            .map_err(|e| e.to_string()),
        "list" => serde_json::from_value(value)
            .map(AgentAction::List)
            .map_err(|e| e.to_string()),
        "answer" => serde_json::from_value(value)
            .map(AgentAction::Answer)
            .map_err(|e| e.to_string()),
        "update" => serde_json::from_value(value)
            .map(AgentAction::Update)
            .map_err(|e| e.to_string()),
        "stop" => serde_json::from_value(value)
            .map(AgentAction::Stop)
            .map_err(|e| e.to_string()),
        other => Err(format!(
            "Unknown action {other:?}. Use one of: spawn, send, list, answer, update, or stop."
        )),
    }
}

fn validate_name(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("`name` cannot be empty. Give the agent a short descriptive name.".into());
    }
    if trimmed.len() > MAX_NAME_LEN {
        return Err(format!(
            "`name` is longer than {MAX_NAME_LEN} bytes. Use a shorter name."
        ));
    }
    if is_reserved_name(trimmed) {
        return Err(format!(
            "Name {trimmed:?} is reserved. Choose a different name."
        ));
    }
    Ok(trimmed.to_owned())
}

fn structured_output(value: Value) -> ToolOutput {
    let text = serde_json::to_string(&value).expect("JSON value serializes");
    ToolOutput {
        content: vec![Part::text(text)],
        program_value: Some(value),
        ..ToolOutput::default()
    }
}

/// Outcome of executing an `agent` tool call inside `ToolTask`.
pub(crate) enum AgentToolStep {
    /// Finished immediately with a tool output / error (read-only or validation failure; no side effects).
    Immediate(Box<Result<ToolOutput, ToolError>>),
    /// Side-effecting immediate action already settled `ToolTask` in the same atomic commit.
    Settled(SettledTelemetry),
    /// Parked cleanly in `Step::Wait` or `Step::Sleep` inside `ToolTask`.
    Parked,
}

impl AgentToolStep {
    fn immediate(result: Result<ToolOutput, ToolError>) -> Self {
        Self::Immediate(Box::new(result))
    }
}

/// Executes an `agent` tool call directly inside `ToolTask`, handling all six actions atomically.
pub(crate) async fn run_tool(
    host: &Rc<Host>,
    run: &Run<ToolTask>,
    asked: &ToolCall,
) -> Result<AgentToolStep, TaskError> {
    let action = match parse_action(&asked.arguments) {
        Ok(action) => action,
        Err(why) => return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(why)))),
    };
    match action {
        AgentAction::Spawn(args) => handle_spawn(host, run, asked, args).await,
        AgentAction::Send(args) => handle_send(host, run, asked, args).await,
        AgentAction::List(args) => handle_list(host, run, args).await,
        AgentAction::Answer(args) => handle_answer(run, args).await,
        AgentAction::Update(args) => handle_update(host, run, asked, args).await,
        AgentAction::Stop(args) => handle_stop(host, run, asked, args).await,
    }
}

/// Resumes a `ToolTask` parked in `At::AwaitAgent` once its `Carrier` has ended.
pub(crate) async fn finish_await_agent(
    run: &Run<ToolTask>,
    carrier: TaskId,
    has_schema: bool,
) -> Result<ToolOutput, TaskError> {
    let outcome = run.session().wait_for_task(carrier).await?;
    let value = match outcome {
        TaskOutcome::Completed { result } => {
            match serde_json::from_value::<Option<AgentOutcome>>(result) {
                Ok(Some(agent_outcome)) => agent_outcome.to_waited_value(has_schema),
                Ok(None) => json!({ "error": "The agent ended without an outcome." }),
                Err(error) => json!({ "error": format!("Unreadable agent outcome: {error}") }),
            }
        }
        TaskOutcome::Failed { error, .. } | TaskOutcome::Faulted { error } => {
            json!({ "error": error.message })
        }
        TaskOutcome::Aborted { .. } => json!({ "error": "The agent request was aborted." }),
        TaskOutcome::Orphaned { reason } => json!({ "error": reason }),
    };
    Ok(structured_output(value))
}

/// Resumes a `ToolTask` parked in `At::AwaitBind` once `StopSignal` or `BindSignal` arrives.
pub(crate) async fn finish_await_bind(
    run: &Run<ToolTask>,
    started: Value,
) -> Result<Result<ToolOutput, ToolError>, TaskError> {
    if let Some(Signalled::Value(stop)) = run.signal::<StopSignal>(StopSignal::KEY).await? {
        let AgentOutcome::Stopped { text } = stopped_outcome(&stop.reason, false) else {
            unreachable!();
        };
        return Ok(Err(ToolError::Failed(text)));
    }
    match run.signal::<BindSignal>(BindSignal::KEY).await? {
        Some(Signalled::Value(BindSignal(BindDecision::Bound { .. }))) => {
            Ok(Ok(structured_output(started)))
        }
        Some(Signalled::Value(BindSignal(BindDecision::Refused { reason }))) => Ok(Err(
            ToolError::Failed(format!("Agent binding refused: {reason}")),
        )),
        Some(Signalled::Expired) | None => Ok(Err(ToolError::Failed(
            "Agent binding did not complete. Retry `spawn` or check the host.".into(),
        ))),
    }
}

async fn handle_spawn(
    host: &Rc<Host>,
    run: &Run<ToolTask>,
    asked: &ToolCall,
    args: SpawnArgs,
) -> Result<AgentToolStep, TaskError> {
    let name = match validate_name(&args.name) {
        Ok(name) => name,
        Err(why) => return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(why)))),
    };
    if args.task.trim().is_empty() {
        return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
            "`task` cannot be empty. Describe what the agent should do.".into(),
        ))));
    }
    let wait = args.wait.unwrap_or(false);
    let once = args.once.unwrap_or(false);
    if wait && once {
        return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
            "Set either `wait: true` or `once: true`, not both. Use `once: true` to wait and archive the agent when it finishes."
                .into(),
        ))));
    }
    let waits = wait || once;
    if args.schema.is_some() && !waits {
        return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
            "`schema` requires `wait: true` or `once: true`. Add one of them, or omit `schema` for a detached agent."
                .into(),
        ))));
    }
    if let Some(schema) = &args.schema
        && let Err(why) = reply::compile_schema(schema)
    {
        return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(why))));
    }
    let requested_model = match &args.model {
        Some(raw) => match raw.parse::<ModelRef>() {
            Ok(model) => Some(model),
            Err(why) => return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(why)))),
        },
        None => None,
    };

    let session = run.session();
    let sender = run.conversation();
    let root = root_of_session(session, sender).await?;

    // Compute fork point and ended background calls BEFORE the atomic commit (avoiding scans after writes).
    let (fork_point, fork_ended_bg) = match args.context {
        SpawnContext::Fresh => (None, Vec::new()),
        SpawnContext::Fork => match fork_point_for(session, sender).await? {
            None => (None, Vec::new()),
            Some(at) => {
                let later = crate::context::entries(session, sender, Some(at)).await?;
                let ended: Vec<_> = later
                    .iter()
                    .filter_map(|entry| match Note::of(entry) {
                        Some(Note::Background { background, end }) => Some((background, end)),
                        _ => None,
                    })
                    .collect();
                (Some(at), ended)
            }
        },
    };

    let mut immediate: Option<Result<ToolOutput, ToolError>> = None;
    let mut settled: Option<SettledTelemetry> = None;
    let needs_binding = host.agent_binding == AgentBinding::Deferred;
    let caller_task = run.id();
    let origin_call = Some(asked.id.clone());

    run.commit(async |tx| {
        let parent_settings = tx
            .existing_doc::<Settings>(sender)
            .await?
            .cloned()
            .unwrap_or_default();
        let resolved_model = match host.validate_model_choice(
            requested_model.as_ref(),
            parent_settings.model.as_ref(),
            args.effort.as_deref(),
            parent_settings.effort.as_deref(),
        ) {
            Ok(resolved) => resolved,
            Err(why) => {
                immediate = Some(Err(ToolError::Arguments(why)));
                return Ok::<_, SessionError>(Step::Stay);
            }
        };

        let registry_snapshot = tx
            .existing_doc::<Registry>(root)
            .await?
            .cloned()
            .unwrap_or_default();
        if registry_snapshot.retired {
            immediate = Some(Err(ToolError::Failed(
                "This conversation branch is retired and cannot spawn agents.".into(),
            )));
            return Ok(Step::Stay);
        }
        if registry_snapshot.active_named(&name).is_some() {
            let suggestion = registry_snapshot.suggest_free_name(&name);
            immediate = Some(Err(ToolError::Arguments(format!(
                "An active agent named {name:?} already exists. Use `send` to message it, or spawn with a free name such as {suggestion:?}."
            ))));
            return Ok(Step::Stay);
        }

        // Validate requested tools against caller's current grantable authority.
        let parent_allowed = grantable_tool_names(host, Some(&registry_snapshot), sender);
        let tools_override = match &args.tools {
            None => None,
            Some(requested) => {
                let mut deduped = Vec::new();
                for tool_name in requested {
                    if !parent_allowed.iter().any(|allowed| allowed == tool_name) {
                        immediate = Some(Err(ToolError::Arguments(unavailable_tool_error(
                            tool_name,
                            &parent_allowed,
                        ))));
                        return Ok(Step::Stay);
                    }
                    if !deduped.contains(tool_name) {
                        deduped.push(tool_name.clone());
                    }
                }
                Some(deduped)
            }
        };

        // Determine effective child tools in canonical `parent_allowed` order (matching
        // `grantable_tool_names` and `Setup.tools`) so reordering does not bust prompt caches.
        let mut child_tools = match &tools_override {
            None => parent_allowed.clone(),
            Some(list) => parent_allowed
                .iter()
                .filter(|name| list.iter().any(|allowed| allowed == *name))
                .cloned()
                .collect(),
        };
        if args.schema.is_some() {
            child_tools.push(REPLY_TOOL.into());
        }
        let parent_has_reply = tx.existing_doc::<ReplyDoc>(sender).await?.is_some();

        let from_name = if sender == root {
            "main".to_owned()
        } else {
            registry_snapshot
                .agents
                .get(&sender)
                .map(|r| r.name.clone())
                .unwrap_or_else(|| sender.0.to_string())
        };

        let parent_live = tx
            .existing_doc::<Live>(sender)
            .await?
            .cloned()
            .unwrap_or_default();
        let (origin_program, origin_generation, origin_run) = match run.input() {
            ToolInput::Nested {
                generation: Some(prog_gen),
                program,
                ..
            } => (program.or(run.record().owner), Some(*prog_gen), None),
            ToolInput::Nested {
                generation: None,
                program,
                ..
            } => (
                program.or(run.record().owner),
                parent_live.run.as_ref().map(|r| r.task),
                parent_live
                    .run
                    .as_ref()
                    .map(|r| r.origin.unwrap_or(r.task)),
            ),
            _ => (
                None,
                parent_live.run.as_ref().map(|r| r.task),
                parent_live
                    .run
                    .as_ref()
                    .map(|r| r.origin.unwrap_or(r.task)),
            ),
        };
        let running_bg = parent_live.background.clone();

        // 1. Create Anchor background task owned by sender conversation.
        let anchor = tx
            .create_task::<Anchor>(TaskOwner::Background(sender), ())
            .await?;

        // 2. Create child conversation (fresh or forked at `Live.run.first - 1`) owned by Anchor.
        let child = match fork_point {
            None => tx.create_conversation(Some(anchor)).await?,
            Some(at) => {
                let queued_hear: Vec<_> = tx
                    .existing_doc::<Inbox>(sender)
                    .await?
                    .map(|inbox| {
                        inbox
                            .items
                            .iter()
                            .filter_map(|item| match &item.ask {
                                Ask::Hear {
                                    background, end, ..
                                } => Some((background.clone(), *end)),
                                _ => None,
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let forked = tx.fork_conversation(sender, at, Some(anchor)).await?;
                let gone = fork_ended_bg
                    .into_iter()
                    .chain(queued_hear)
                    .chain(running_bg.into_iter().map(|c| (c, ToolCallEnd::Aborted)));
                for (bg, end) in gone.filter(|(bg, _)| bg.id.0 < at.0) {
                    runs::tell_gone(tx, forked, bg, end).await?;
                }
                forked
            }
        };

        // 3. Configure child's Settings (inheriting cwd, free_tools, instructions; resolving model/effort/cache_key).
        // It gets no `extra_tools`: those are for the parent alone.
        let now = tx.now();
        let model_changed = parent_settings.model.as_ref() != Some(&resolved_model.model);
        let extra = &parent_settings.extra_tools;
        let mut parent_effective =
            effective_tool_names(host, Some(&registry_snapshot), sender, extra);
        if parent_has_reply {
            parent_effective.push(REPLY_TOOL.into());
        }
        let tools_changed = child_tools != parent_effective;
        let cache_key = if fork_point.is_some() && !model_changed && !tools_changed {
            if parent_settings.cache_key.is_empty() {
                format!("attnx-{now}-{}", child.0)
            } else {
                parent_settings.cache_key.clone()
            }
        } else {
            format!("attnx-{now}-{}", child.0)
        };
        let child_settings = Settings {
            model: Some(resolved_model.model.clone()),
            effort: resolved_model.effort.clone(),
            cwd: parent_settings.cwd.clone(),
            free_tools: parent_settings.free_tools.clone(),
            extra_tools: Vec::new(),
            instructions: parent_settings.instructions.clone(),
            cache_key,
        };
        *tx.doc(child, Settings::default).await? = child_settings;

        // 4. Freeze reply schema if provided.
        if let Some(schema) = &args.schema {
            *tx.doc(child, || ReplyDoc {
                schema: schema.clone(),
            })
            .await? = ReplyDoc {
                schema: schema.clone(),
            };
        }

        // 5. Create initial Carrier owned by Anchor and record it as pending pre-queue work.
        let wait_spec = waits.then(|| WaitSpec {
            reply: args.schema.is_some(),
            archive: once,
            schema: args.schema.clone(),
        });
        let carrier = tx
            .create_task::<Carrier>(
                TaskOwner::Task(anchor),
                CarrierInput {
                    root,
                    to: child,
                    name: name.clone(),
                    from: sender,
                    from_name,
                    text: args.task.clone(),
                    first: true,
                    waits: wait_spec,
                    needs_binding,
                    origin_program,
                    origin_run,
                },
            )
            .await?;
        let request = carrier_request_id(carrier, 1);
        let launcher = (needs_binding && !waits).then_some(caller_task);
        add_pending_carrier(
            tx,
            child,
            PendingCarrier {
                task: carrier,
                from: sender,
                launcher,
            },
        )
        .await?;

        // 6. Register child in root's Registry atomically.
        let binding = if needs_binding {
            AgentBindingState::Pending {
                request: request.clone(),
                carrier,
                launcher,
            }
        } else {
            AgentBindingState::Bound {
                session: None,
                anchor: None,
            }
        };
        let record = AgentRecord {
            id: child,
            root,
            parent: sender,
            anchor,
            name: name.clone(),
            archived: false,
            origin_generation,
            origin_call: origin_call.clone(),
            origin_program,
            model_override: requested_model,
            effort_override: args.effort.clone(),
            tools_override,
            has_reply_schema: args.schema.is_some(),
            once,
            binding,
        };
        tx.doc(root, Registry::default)
            .await?
            .agents
            .insert(child, record);

        if waits {
            let live = tx.doc(sender, Live::default).await?;
            if let Some(slot) = live.slot(caller_task) {
                slot.status = SlotStatus::Running;
                slot.waiting_for = Some(child);
            }
            return Ok(Step::Wait {
                then: ToolAt::AwaitAgent {
                    carrier,
                    has_schema: args.schema.is_some(),
                },
                on: vec![carrier],
                policy: JoinPolicy::AllSettled,
            });
        }

        let mut started = json!({
            "id": child.0.to_string(),
            "name": name,
            "request": request,
            "tools": child_tools,
        });
        if fork_point.is_some() && (model_changed || tools_changed) {
            let changed = match (model_changed, tools_changed) {
                (true, true) => "model and tools",
                (true, false) => "the model",
                (false, true) => "tools",
                (false, false) => unreachable!(),
            };
            started["note"] = json!(format!(
                "Context not cached: this fork changed {changed}, so its first turn reads the copied history at full input price. Keep the same model and tools to reuse the prompt cache."
            ));
        }

        if needs_binding {
            let live = tx.doc(sender, Live::default).await?;
            if let Some(slot) = live.slot(caller_task) {
                slot.status = SlotStatus::Running;
            }
            return Ok(Step::Sleep {
                then: ToolAt::AwaitBind {
                    root,
                    agent: child,
                    request,
                    started,
                },
                until: None,
                signals: vec![
                    BindSignal::key(BindSignal::KEY),
                    StopSignal::key(StopSignal::KEY),
                ],
            });
        }

        let (step, tel) =
            tool::settle_in_tx(tx, run, asked, Ok(structured_output(started))).await?;
        settled = Some(tel);
        Ok(step)
    })
    .await?;

    if let Some(tel) = settled {
        return Ok(AgentToolStep::Settled(tel));
    }
    match immediate {
        Some(result) => Ok(AgentToolStep::immediate(result)),
        None => Ok(AgentToolStep::Parked),
    }
}

async fn handle_send(
    host: &Rc<Host>,
    run: &Run<ToolTask>,
    asked: &ToolCall,
    args: SendArgs,
) -> Result<AgentToolStep, TaskError> {
    if args.message.trim().is_empty() {
        return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
            "`message` cannot be empty. Provide the text to send.".into(),
        ))));
    }
    let wait = args.wait.unwrap_or(false);
    let session = run.session();
    let sender = run.conversation();
    let root = root_of_session(session, sender).await?;
    let caller_task = run.id();

    let mut immediate: Option<Result<ToolOutput, ToolError>> = None;
    let mut settled: Option<SettledTelemetry> = None;
    let mut started_one_way: Option<ConversationId> = None;

    run.commit(async |tx| {
        let registry = tx
            .existing_doc::<Registry>(root)
            .await?
            .cloned()
            .unwrap_or_default();
        if registry.retired {
            immediate = Some(Err(ToolError::Failed(
                "This conversation branch is retired and cannot send messages.".into(),
            )));
            return Ok::<_, SessionError>(Step::Stay);
        }
        let self_rec = registry.agents.get(&sender).cloned();
        let from_name = match &self_rec {
            Some(rec) => rec.name.clone(),
            None => "main".to_owned(),
        };

        // Resolve target and check one-way parent/main steering vs child/sibling messaging.
        enum ResolvedSend {
            OneWay {
                target: ConversationId,
                name: String,
                archived: bool,
            },
            Agent {
                record: Box<AgentRecord>,
                restore: bool,
            },
        }

        let resolved = match &args.to {
            Target::Name(name) if name == "parent" => {
                let Some(rec) = &self_rec else {
                    immediate = Some(Err(ToolError::Arguments(
                        "The main conversation has no parent. Send to a direct child by name or {id}, or use `list` to see them."
                            .into(),
                    )));
                    return Ok(Step::Stay);
                };
                if wait {
                    immediate = Some(Err(ToolError::Arguments(ONE_WAY_ONLY.into())));
                    return Ok(Step::Stay);
                }
                let parent_id = rec.parent;
                let parent_name = if parent_id == root {
                    "main".to_owned()
                } else {
                    registry
                        .agents
                        .get(&parent_id)
                        .map(|r| r.name.clone())
                        .unwrap_or_else(|| parent_id.0.to_string())
                };
                ResolvedSend::OneWay {
                    target: parent_id,
                    name: parent_name,
                    archived: registry.is_archived(parent_id),
                }
            }
            Target::Name(name) if name == "main" => {
                if sender == root {
                    immediate = Some(Err(ToolError::Arguments(SELF_SEND.into())));
                    return Ok(Step::Stay);
                }
                if wait {
                    immediate = Some(Err(ToolError::Arguments(ONE_WAY_ONLY.into())));
                    return Ok(Step::Stay);
                }
                ResolvedSend::OneWay {
                    target: root,
                    name: "main".to_owned(),
                    archived: registry.is_archived(root),
                }
            }
            Target::ById(TargetId { id }) => {
                let target_id = match Target::parse_id(id) {
                    Ok(id) => id,
                    Err(why) => {
                        immediate = Some(Err(ToolError::Arguments(why)));
                        return Ok(Step::Stay);
                    }
                };
                if target_id == sender {
                    immediate = Some(Err(ToolError::Arguments(SELF_SEND.into())));
                    return Ok(Step::Stay);
                }
                if target_id == root || self_rec.as_ref().is_some_and(|r| r.parent == target_id) {
                    if wait {
                        immediate = Some(Err(ToolError::Arguments(ONE_WAY_ONLY.into())));
                        return Ok(Step::Stay);
                    }
                    let tname = if target_id == root {
                        "main".to_owned()
                    } else {
                        registry
                            .agents
                            .get(&target_id)
                            .map(|r| r.name.clone())
                            .unwrap_or_else(|| target_id.0.to_string())
                    };
                    ResolvedSend::OneWay {
                        target: target_id,
                        name: tname,
                        archived: registry.is_archived(target_id),
                    }
                } else {
                    let Some(target) = registry.agents.get(&target_id).cloned() else {
                        immediate = Some(Err(ToolError::Arguments(format!(
                            "No agent with id {id:?} exists. Use `list` (with `archived: true` if needed) to find valid ids."
                        ))));
                        return Ok(Step::Stay);
                    };
                    if matches!(target.binding, AgentBindingState::Refused { .. }) {
                        immediate = Some(Err(ToolError::Failed(format!(
                            "Agent {id:?} did not start because its session was refused, so it cannot receive messages. Spawn a new agent instead."
                        ))));
                        return Ok(Step::Stay);
                    }
                    let is_child = target.parent == sender;
                    let is_sibling = self_rec
                        .as_ref()
                        .is_some_and(|me| target.parent == me.parent && target.id != sender);
                    if !is_child && !is_sibling {
                        immediate = Some(Err(ToolError::Failed(format!(
                            "Cannot message {:?} ({id}): you can only send to your direct children, your active siblings, \"parent\", or \"main\".",
                            target.name
                        ))));
                        return Ok(Step::Stay);
                    }
                    if target.archived {
                        if !is_child {
                            immediate = Some(Err(ToolError::Failed(format!(
                                "Sibling {:?} is archived and cannot receive messages. Only its parent can restore it.",
                                target.name
                            ))));
                            return Ok(Step::Stay);
                        }
                        if let Some(holder) = registry.active_named(&target.name)
                            && holder.id != target.id
                        {
                            let suggestion = registry.suggest_free_name(&target.name);
                            immediate = Some(Err(ToolError::Failed(format!(
                                "Cannot restore archived agent {:?}: an active agent already uses \
                                 that name. Archive the active agent first, or spawn a new agent \
                                 (for example {suggestion:?}).",
                                target.name
                            ))));
                            return Ok(Step::Stay);
                        }
                        ResolvedSend::Agent {
                            record: Box::new(target),
                            restore: true,
                        }
                    } else {
                        ResolvedSend::Agent {
                            record: Box::new(target),
                            restore: false,
                        }
                    }
                }
            }
            Target::Name(name) => {
                // Prefer an active agent with this exact name.
                if let Some(target) = registry.active_named(name).cloned() {
                    if target.id == sender {
                        immediate = Some(Err(ToolError::Arguments(SELF_SEND.into())));
                        return Ok(Step::Stay);
                    }
                    let is_child = target.parent == sender;
                    let is_sibling = self_rec
                        .as_ref()
                        .is_some_and(|me| target.parent == me.parent && target.id != sender);
                    if !is_child && !is_sibling {
                        immediate = Some(Err(ToolError::Failed(format!(
                            "Cannot message {name:?}: you can only send to your direct children, your active siblings, \"parent\", or \"main\"."
                        ))));
                        return Ok(Step::Stay);
                    }
                    ResolvedSend::Agent {
                        record: Box::new(target),
                        restore: false,
                    }
                } else {
                    // Check if an archived agent has this name to give an accurate error (excluding refused).
                    let archived_child = registry.agents.values().find(|r| {
                        r.archived
                            && !matches!(r.binding, AgentBindingState::Refused { .. })
                            && r.name == *name
                            && r.parent == sender
                    });
                    let archived_sibling = registry.agents.values().find(|r| {
                        r.archived
                            && !matches!(r.binding, AgentBindingState::Refused { .. })
                            && r.name == *name
                            && self_rec
                                .as_ref()
                                .is_some_and(|me| r.parent == me.parent && r.id != sender)
                    });
                    if let Some(child) = archived_child {
                        immediate = Some(Err(ToolError::Failed(format!(
                            "Agent {name:?} is archived. Send to {{\"id\": \"{}\"}} to restore and message it.",
                            child.id.0
                        ))));
                    } else if archived_sibling.is_some() {
                        immediate = Some(Err(ToolError::Failed(format!(
                            "Sibling {name:?} is archived and cannot receive messages. Only its parent can restore it."
                        ))));
                    } else {
                        immediate = Some(Err(ToolError::Arguments(format!(
                            "No active agent is named {name:?}. Use `list` to check active agents, or pass `archived: true` to find archived ones."
                        ))));
                    }
                    return Ok(Step::Stay);
                }
            }
        };

        match resolved {
            ResolvedSend::OneWay {
                target,
                name,
                archived,
            } => {
                let req_id = format!("agent-steer:{}", caller_task.0);
                let started = deliver_to_sender(
                    tx,
                    target,
                    archived,
                    sender,
                    &from_name,
                    false,
                    format!("[from agent: {from_name}]\n{}", args.message),
                    Some(req_id.clone()),
                )
                .await?;
                if started {
                    started_one_way = Some(target);
                }
                let output = structured_output(json!({
                    "id": target.0.to_string(),
                    "name": name,
                    "request": req_id,
                }));
                let (step, tel) = tool::settle_in_tx(tx, run, asked, Ok(output)).await?;
                settled = Some(tel);
                Ok(step)
            }
            ResolvedSend::Agent { record, restore } => {
                if wait && would_cycle(tx, sender, record.id).await? {
                    immediate = Some(Err(ToolError::Failed(format!(
                        "Waiting on {:?} would create a wait cycle. Retry without `wait: true` to send the message detached.",
                        record.name
                    ))));
                    return Ok(Step::Stay);
                }
                // Validate target's model/credentials/effort before queuing.
                let target_settings = tx
                    .existing_doc::<Settings>(record.id)
                    .await?
                    .cloned()
                    .unwrap_or_default();
                if let Err(why) = host.validate_settings_model(&target_settings) {
                    immediate = Some(Err(ToolError::Failed(format!("no_model: {why}"))));
                    return Ok(Step::Stay);
                }
                if restore {
                    let reg = tx.doc(root, Registry::default).await?;
                    if let Some(entry) = reg.agents.get_mut(&record.id) {
                        entry.archived = false;
                    }
                }
                let wait_spec = wait.then_some(WaitSpec {
                    reply: false,
                    archive: false,
                    schema: None,
                });
                let needs_binding = matches!(record.binding, AgentBindingState::Pending { .. });
                let sender_live = tx
                    .existing_doc::<Live>(sender)
                    .await?
                    .cloned()
                    .unwrap_or_default();
                let (origin_program, origin_run) = match run.input() {
                    ToolInput::Nested {
                        generation: Some(_),
                        program,
                        ..
                    } => (program.or(run.record().owner), None),
                    ToolInput::Nested {
                        generation: None,
                        program,
                        ..
                    } => (
                        program.or(run.record().owner),
                        sender_live
                            .run
                            .as_ref()
                            .map(|r| r.origin.unwrap_or(r.task)),
                    ),
                    _ => (
                        None,
                        sender_live
                            .run
                            .as_ref()
                            .map(|r| r.origin.unwrap_or(r.task)),
                    ),
                };
                // Follow-up send uses an independent background Carrier owned by the sender conversation.
                let carrier = tx
                    .create_task::<Carrier>(
                        TaskOwner::Background(sender),
                        CarrierInput {
                            root,
                            to: record.id,
                            name: record.name.clone(),
                            from: sender,
                            from_name,
                            text: args.message.clone(),
                            first: false,
                            waits: wait_spec,
                            needs_binding,
                            origin_program,
                            origin_run,
                        },
                    )
                    .await?;
                add_pending_carrier(
                    tx,
                    record.id,
                    PendingCarrier {
                        task: carrier,
                        from: sender,
                        launcher: None,
                    },
                )
                .await?;
                let req_id = carrier_request_id(carrier, 1);
                if wait {
                    let live = tx.doc(sender, Live::default).await?;
                    if let Some(slot) = live.slot(caller_task) {
                        slot.status = SlotStatus::Running;
                        slot.waiting_for = Some(record.id);
                    }
                    return Ok(Step::Wait {
                        then: ToolAt::AwaitAgent {
                            carrier,
                            has_schema: false,
                        },
                        on: vec![carrier],
                        policy: JoinPolicy::AllSettled,
                    });
                }
                let output = structured_output(json!({
                    "id": record.id.0.to_string(),
                    "name": record.name,
                    "request": req_id,
                }));
                let (step, tel) = tool::settle_in_tx(tx, run, asked, Ok(output)).await?;
                settled = Some(tel);
                Ok(step)
            }
        }
    })
    .await?;

    if let Some(target) = started_one_way {
        host.report_run(target, None, true);
    }
    if let Some(tel) = settled {
        return Ok(AgentToolStep::Settled(tel));
    }
    match immediate {
        Some(result) => Ok(AgentToolStep::immediate(result)),
        None => Ok(AgentToolStep::Parked),
    }
}

async fn handle_list(
    host: &Rc<Host>,
    run: &Run<ToolTask>,
    args: ListArgs,
) -> Result<AgentToolStep, TaskError> {
    let session = run.session();
    let sender = run.conversation();
    let root = root_of_session(session, sender).await?;
    let registry = session
        .snapshot::<Registry>(root)
        .await?
        .unwrap_or_default();
    let self_parent = registry.agents.get(&sender).map(|r| r.parent);
    let mut agents = Vec::new();
    for rec in registry.agents.values() {
        if matches!(rec.binding, AgentBindingState::Refused { .. }) {
            continue;
        }
        if !args.archived && rec.archived {
            continue;
        }
        let is_child = rec.parent == sender;
        let is_sibling = self_parent.is_some_and(|p| rec.parent == p && rec.id != sender);
        if is_child || is_sibling {
            agents.push(summarize_record(session, host, &registry, rec).await?);
        }
    }
    let tools = grantable_tool_names(host, Some(&registry), sender);
    Ok(AgentToolStep::immediate(Ok(structured_output(json!({
        "agents": agents,
        "tools": tools,
    })))))
}

async fn handle_answer(run: &Run<ToolTask>, args: AnswerArgs) -> Result<AgentToolStep, TaskError> {
    let session = run.session();
    let sender = run.conversation();
    let root = root_of_session(session, sender).await?;
    let registry = session
        .snapshot::<Registry>(root)
        .await?
        .unwrap_or_default();
    let self_parent = registry.agents.get(&sender).map(|r| r.parent);
    let is_accessible = |rec: &AgentRecord| {
        !matches!(rec.binding, AgentBindingState::Refused { .. })
            && (rec.parent == sender
                || self_parent.is_some_and(|p| rec.parent == p && rec.id != sender))
    };

    let target = match &args.name {
        Target::ById(TargetId { id }) => {
            let target_id = match Target::parse_id(id) {
                Ok(id) => id,
                Err(why) => return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(why)))),
            };
            match registry.agents.get(&target_id) {
                Some(rec) if is_accessible(rec) => rec.id,
                Some(_) => {
                    return Ok(AgentToolStep::immediate(Err(ToolError::Failed(format!(
                        "Cannot read answer for agent {id:?}: you can only inspect your direct children and siblings. Use `list` to see them."
                    )))));
                }
                None => {
                    return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
                        format!(
                            "No agent with id {id:?} exists. Use `list` (with `archived: true` if needed) to find valid ids."
                        ),
                    ))));
                }
            }
        }
        Target::Name(name) => {
            if let Some(rec) = registry.active_named(name) {
                if !is_accessible(rec) {
                    return Ok(AgentToolStep::immediate(Err(ToolError::Failed(format!(
                        "Cannot read answer for {name:?}: you can only inspect your direct children and siblings. Use `list` to see them."
                    )))));
                }
                rec.id
            } else {
                let matches: Vec<_> = registry
                    .agents
                    .values()
                    .filter(|r| r.name == *name && is_accessible(r))
                    .collect();
                match matches.as_slice() {
                    [only] => only.id,
                    [] => {
                        return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
                            format!(
                                "No accessible agent is named {name:?}. Use `list` (with `archived: true` if needed) to see your children and siblings."
                            ),
                        ))));
                    }
                    _ => {
                        return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
                            format!(
                                "Multiple archived agents share the name {name:?}. Run `list` with `archived: true` and pass {{\"id\": \"...\"}}."
                            ),
                        ))));
                    }
                }
            }
        }
    };

    let answer = answer_of(session, target).await?;
    Ok(AgentToolStep::immediate(Ok(structured_output(
        serde_json::to_value(answer).expect("AgentAnswer serializes"),
    ))))
}

async fn handle_update(
    host: &Rc<Host>,
    run: &Run<ToolTask>,
    asked: &ToolCall,
    args: UpdateArgs,
) -> Result<AgentToolStep, TaskError> {
    let session = run.session();
    let sender = run.conversation();
    let root = root_of_session(session, sender).await?;
    let mut immediate: Option<Result<ToolOutput, ToolError>> = None;
    let mut settled: Option<SettledTelemetry> = None;

    let parsed_model = match &args.model {
        Patch::Keep => Patch::Keep,
        Patch::Reset => Patch::Reset,
        Patch::Set(raw) => match raw.parse::<ModelRef>() {
            Ok(model) => Patch::Set(model),
            Err(why) => return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(why)))),
        },
    };

    run.commit(async |tx| {
        let registry = tx
            .existing_doc::<Registry>(root)
            .await?
            .cloned()
            .unwrap_or_default();
        let target_id = match resolve_managed_child(&registry, sender, &args.name) {
            Ok(id) => id,
            Err(err) => {
                immediate = Some(Err(err));
                return Ok::<_, SessionError>(Step::Stay);
            }
        };
        let existing = registry.agents[&target_id].clone();
        let parent_settings = tx
            .existing_doc::<Settings>(sender)
            .await?
            .cloned()
            .unwrap_or_default();

        let next_model_override = match &parsed_model {
            Patch::Keep => existing.model_override.clone(),
            Patch::Reset => None,
            Patch::Set(model) => Some(model.clone()),
        };
        let next_effort_override = match &args.effort {
            Patch::Keep => existing.effort_override.clone(),
            Patch::Reset => None,
            Patch::Set(effort) => Some(effort.clone()),
        };
        let resolved_model = match host.validate_model_choice(
            next_model_override.as_ref(),
            parent_settings.model.as_ref(),
            next_effort_override.as_deref(),
            parent_settings.effort.as_deref(),
        ) {
            Ok(resolved) => resolved,
            Err(why) => {
                immediate = Some(Err(ToolError::Arguments(why)));
                return Ok(Step::Stay);
            }
        };

        let parent_allowed = grantable_tool_names(host, Some(&registry), sender);
        let next_tools_override = match &args.tools {
            Patch::Keep => existing.tools_override.clone(),
            Patch::Reset => None,
            Patch::Set(requested) => {
                let mut deduped = Vec::new();
                for tool_name in requested {
                    if !parent_allowed.iter().any(|allowed| allowed == tool_name) {
                        immediate = Some(Err(ToolError::Arguments(unavailable_tool_error(
                            tool_name,
                            &parent_allowed,
                        ))));
                        return Ok(Step::Stay);
                    }
                    if !deduped.contains(tool_name) {
                        deduped.push(tool_name.clone());
                    }
                }
                Some(deduped)
            }
        };

        // Update child Settings and Registry record atomically.
        let child_settings = tx.doc(target_id, Settings::default).await?;
        child_settings.model = Some(resolved_model.model);
        child_settings.effort = resolved_model.effort;

        let reg = tx.doc(root, Registry::default).await?;
        let rec = reg.agents.get_mut(&target_id).expect("checked above");
        rec.model_override = next_model_override;
        rec.effort_override = next_effort_override;
        rec.tools_override = next_tools_override;
        let rec_clone = rec.clone();
        let reg_clone = reg.clone();
        let summary = summarize_record_tx(tx, host, &reg_clone, &rec_clone).await?;
        let output =
            structured_output(serde_json::to_value(summary).expect("AgentSummary serializes"));
        let (step, tel) = tool::settle_in_tx(tx, run, asked, Ok(output)).await?;
        settled = Some(tel);
        Ok(step)
    })
    .await?;

    if let Some(tel) = settled {
        return Ok(AgentToolStep::Settled(tel));
    }
    Ok(AgentToolStep::immediate(
        immediate.expect("update always completes immediately"),
    ))
}

async fn handle_stop(
    host: &Rc<Host>,
    run: &Run<ToolTask>,
    asked: &ToolCall,
    args: StopArgs,
) -> Result<AgentToolStep, TaskError> {
    let session = run.session();
    let sender = run.conversation();
    let root = root_of_session(session, sender).await?;
    let mut immediate: Option<Result<ToolOutput, ToolError>> = None;
    let mut settled: Option<SettledTelemetry> = None;

    run.commit(async |tx| {
        let registry = tx
            .existing_doc::<Registry>(root)
            .await?
            .cloned()
            .unwrap_or_default();
        let target_id = match resolve_managed_child(&registry, sender, &args.name) {
            Ok(id) => id,
            Err(err) => {
                immediate = Some(Err(err));
                return Ok::<_, SessionError>(Step::Stay);
            }
        };
        stop_target(tx, root, target_id, Some(sender), args.archive).await?;
        let reg = tx.doc(root, Registry::default).await?.clone();
        let rec = reg.agents[&target_id].clone();
        let summary = summarize_record_tx(tx, host, &reg, &rec).await?;
        let output =
            structured_output(serde_json::to_value(summary).expect("AgentSummary serializes"));
        let (step, tel) = tool::settle_in_tx(tx, run, asked, Ok(output)).await?;
        settled = Some(tel);
        Ok(step)
    })
    .await?;

    if let Some(tel) = settled {
        return Ok(AgentToolStep::Settled(tel));
    }
    Ok(AgentToolStep::immediate(
        immediate.expect("stop always completes immediately"),
    ))
}

fn resolve_managed_child(
    registry: &Registry,
    sender: ConversationId,
    target: &Target,
) -> Result<ConversationId, ToolError> {
    match target {
        Target::ById(TargetId { id }) => {
            let target_id = Target::parse_id(id).map_err(ToolError::Arguments)?;
            let Some(rec) = registry.agents.get(&target_id) else {
                return Err(ToolError::Arguments(format!(
                    "No agent with id {id:?} exists. Use `list` (with `archived: true` if needed) to find your direct children."
                )));
            };
            if matches!(rec.binding, AgentBindingState::Refused { .. }) {
                return Err(ToolError::Failed(format!(
                    "Agent {id:?} did not start because its session was refused, so it cannot be updated or stopped."
                )));
            }
            if rec.parent != sender {
                return Err(ToolError::Failed(format!(
                    "Cannot manage {:?} ({id}): only its direct parent can update or stop it.",
                    rec.name
                )));
            }
            Ok(target_id)
        }
        Target::Name(name) => {
            if let Some(rec) = registry.active_named(name) {
                if rec.parent != sender {
                    return Err(ToolError::Failed(format!(
                        "Cannot manage {name:?}: only its direct parent can update or stop it."
                    )));
                }
                return Ok(rec.id);
            }
            let archived: Vec<_> = registry
                .agents
                .values()
                .filter(|r| {
                    !matches!(r.binding, AgentBindingState::Refused { .. })
                        && r.name == *name
                        && r.parent == sender
                })
                .collect();
            match archived.as_slice() {
                [only] => Ok(only.id),
                [] => Err(ToolError::Arguments(format!(
                    "No direct child is named {name:?}. Use `list` (with `archived: true` if needed) to see your direct children."
                ))),
                _ => Err(ToolError::Arguments(format!(
                    "Multiple archived children share the name {name:?}. Run `list` with `archived: true` and pass {{\"id\": \"...\"}}."
                ))),
            }
        }
    }
}
