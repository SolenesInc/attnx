//! Durable recursive subagents: `Anchor` + `Carrier` ownership, family registry, delivery
//! deduplication (`DeliveredDoc` + `StopsDoc` + `Quiet`), binding, wait-cycle detection, and the
//! single `agent` tool.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use attnx_kernel::delta::Op;
use attnx_kernel::{
    ConversationId, ConversationQuery, Document, EntryId, EntryQuery, History, InputProgress,
    JoinPolicy, LatestFork, Place, Run, ScanOrder, Session, SessionError, Signal, Signalled, Step,
    SubmissionId, SubmissionNotify, SubmissionProgress, SubmissionSettled, Task, TaskError, TaskId,
    TaskOutcome, TaskOwner, TaskQuery, TaskStatus, Tx,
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
use crate::tool::{At as ToolAt, Call, Tool, ToolError, ToolOutput, ToolTask};

/// The single tool name for spawning, messaging, inspecting, updating, and stopping subagents.
pub const AGENT_TOOL: &str = "agent";

const MAX_NAME_LEN: usize = 200;
const SCAN_PAGE: usize = 64;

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

/// Records an explicit stop on `conversation` before calling `abort_conversation`.
pub(crate) async fn record_stop(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<(), SessionError> {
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
    Ok(())
}

/// Sent to active run carriers by intentional `stop(name)` so the stopping caller is not echoed back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Quiet {}

impl Quiet {
    pub(crate) const KEY: &'static str = "quiet";
}

impl Signal for Quiet {
    const NAME: &'static str = "agent-quiet";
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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WaitSpec {
    pub reply: bool,
    pub archive: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub(crate) enum CarrierState {
    Bind,
    Setup,
    Deliver,
    Settled { attempt: u8 },
    Ask,
    Archive { outcome: AgentOutcome },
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
            CarrierState::Settled { attempt } => self.phase_settled(run, attempt).await,
            CarrierState::Ask => self.phase_ask(run).await,
            CarrierState::Archive { outcome } => self.phase_archive(run, outcome).await,
        }
    }

    async fn abort(&self, run: &Run<Self>, _: CarrierState) -> Result<(), TaskError> {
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

impl Carrier {
    async fn phase_bind(&self, run: &Run<Self>) -> Result<(), TaskError> {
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
                    text: "Agent binding expired.".into(),
                };
                self.end_unsent(run, outcome).await
            }
            None => {
                run.commit(async |_| {
                    Ok::<_, SessionError>(Step::Sleep {
                        then: CarrierState::Bind,
                        until: None,
                        signals: vec![BindSignal::key(BindSignal::KEY)],
                    })
                })
                .await?;
                Ok(())
            }
        }
    }

    async fn phase_setup(&self, run: &Run<Self>) -> Result<(), TaskError> {
        let input = run.input();
        let registry = run.session().snapshot::<Registry>(input.root).await?;
        if registry.as_ref().is_some_and(|reg| reg.retired) {
            run.commit(async |_| Ok::<_, SessionError>(Step::Done(None)))
                .await?;
            return Ok(());
        }
        if let Some(record) = registry.as_ref().and_then(|reg| reg.agents.get(&input.to))
            && let AgentBindingState::Refused { reason } = &record.binding
        {
            let outcome = AgentOutcome::Failed {
                text: format!("Agent binding refused: {reason}"),
            };
            return self.end_unsent(run, outcome).await;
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
        let request_id = carrier_request_id(run.id(), 1);
        let key = settled_key(1);
        let notify = SubmissionNotify {
            task_id: run.id(),
            key: key.clone(),
        };
        let mut started = false;
        run.commit(async |tx| {
            let existing = tx.submission_by_request(input.to, &request_id).await?;
            if existing.is_none() {
                let ask = Ask::Agent {
                    from: input.from,
                    from_name: input.from_name.clone(),
                    report: false,
                    content: vec![Part::text(input.text.clone())],
                };
                let (_, has_started) =
                    runs::queue_with_notify(tx, input.to, Some(request_id), ask, Some(notify))
                        .await?;
                started = has_started;
            }
            Ok::<_, SessionError>(Step::Sleep {
                then: CarrierState::Settled { attempt: 1 },
                until: None,
                signals: vec![SubmissionSettled::key(key)],
            })
        })
        .await?;
        self.0.report_run(input.to, None, started);
        Ok(())
    }

    async fn phase_ask(&self, run: &Run<Self>) -> Result<(), TaskError> {
        let input = run.input();
        let request_id = carrier_request_id(run.id(), 2);
        let key = settled_key(2);
        let notify = SubmissionNotify {
            task_id: run.id(),
            key: key.clone(),
        };
        let mut started = false;
        run.commit(async |tx| {
            let existing = tx.submission_by_request(input.to, &request_id).await?;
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
                then: CarrierState::Settled { attempt: 2 },
                until: None,
                signals: vec![SubmissionSettled::key(key)],
            })
        })
        .await?;
        self.0.report_run(input.to, None, started);
        Ok(())
    }

    async fn phase_settled(&self, run: &Run<Self>, attempt: u8) -> Result<(), TaskError> {
        let input = run.input();
        let key = settled_key(attempt);
        let Some(Signalled::Value(SubmissionSettled(record))) = run.signal(&key).await? else {
            return Err(TaskError::new("carrier woke without its settlement"));
        };
        let outcome = outcome_from_submission(run.session(), input.to, &record).await?;
        let sender_key = sender_key_of(input.from);

        if let Some(waits) = input.waits {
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
                    return Ok::<_, SessionError>(Step::Go(CarrierState::Ask));
                }
                if waits.archive {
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
            let sender_archived = input.from != input.root
                && registry
                    .as_ref()
                    .and_then(|reg| reg.agents.get(&input.from))
                    .is_some_and(|agent| agent.archived);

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
                SubmissionProgress::Input(InputProgress::Unanswered { entry, why })
                    if why.reason == "aborted" =>
                {
                    if quiet || entry.is_none() {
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
                SubmissionProgress::Input(InputProgress::Unanswered { entry, why })
                    if why.reason == "archived" && entry.is_none() =>
                {
                    // Withdrawn while queued because the target was archived before it ran.
                    false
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
            let registry = tx.doc(input.root, Registry::default).await?;
            if let Some(record) = registry.agents.get_mut(&input.to) {
                record.archived = true;
            }
            withdraw_all_queued(tx, input.to, "archived").await?;
            Ok::<_, SessionError>(Step::Done(Some(outcome)))
        })
        .await?;
        Ok(())
    }

    async fn end_unsent(&self, run: &Run<Self>, outcome: AgentOutcome) -> Result<(), TaskError> {
        let input = run.input();
        if let Some(waits) = input.waits {
            run.commit(async |_| {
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
            let registry = tx.existing_doc::<Registry>(input.root).await?;
            if registry.as_ref().is_some_and(|reg| reg.retired) {
                return Ok::<_, SessionError>(Step::Done(None));
            }
            let sender_archived = input.from != input.root
                && registry
                    .as_ref()
                    .and_then(|reg| reg.agents.get(&input.from))
                    .is_some_and(|agent| agent.archived);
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

/// Pre-marks `DeliveredDoc` when a run settles with an answer and at least one settled input in
/// that run belongs to a waited `Carrier`. This prevents an earlier-polled detached `Carrier` from
/// the same sender from emitting a duplicate detached report alongside the waited answer.
pub(crate) async fn mark_waited_deliveries(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    inputs: &[SubmissionId],
    answer: EntryId,
) -> Result<(), SessionError> {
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
            && carrier_input.waits.is_some()
        {
            let sender_key = sender_key_of(carrier_input.from);
            mark_delivered(tx, conversation, &sender_key, answer).await?;
        }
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
        SubmissionProgress::Input(InputProgress::Unanswered { why, .. }) => {
            let detail = why.detail.as_ref().map(|d| match d {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            });
            Ok(outcome_ended(&why.reason, detail.as_deref()))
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

fn outcome_ended(reason: &str, detail: Option<&str>) -> AgentOutcome {
    if reason == "aborted" {
        return AgentOutcome::Stopped {
            text: STOPPED_TEXT.into(),
        };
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

/// Computes the effective allowed tool names for `conversation` (excluding `reply`), intersecting
/// every ancestor's allowlist down from root with `host.tools`.
pub(crate) fn effective_tool_names(
    host: &Host,
    registry: Option<&Registry>,
    conversation: ConversationId,
) -> Vec<String> {
    let mut allowed: Vec<String> = host.tools.keys().cloned().collect();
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
    let names = effective_tool_names(host, registry.as_ref(), conversation);
    let mut specs: Vec<ToolSpec> = names
        .into_iter()
        .filter_map(|name| host.tools.get(&name).map(|(spec, _)| spec.clone()))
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
    let names = effective_tool_names(host, registry.as_ref(), conversation);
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
                            .is_some_and(|rec| {
                                rec.anchor == anchor.id
                                    && !matches!(rec.binding, AgentBindingState::Refused { .. })
                            })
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
    let request = request.to_owned();
    session
        .commit(async |tx| {
            let registry = tx.doc(root, Registry::default).await?;
            let Some(rec) = registry.agents.get_mut(&agent) else {
                return Err(SessionError::Rejected(format!(
                    "agent {agent} is not registered under root {root}"
                )));
            };
            match &rec.binding {
                AgentBindingState::Bound { session, anchor } => match &decision {
                    BindDecision::Bound {
                        session: want_s,
                        anchor: want_a,
                    } if session == want_s && anchor == want_a => Ok(BindOutcome::AlreadyApplied),
                    _ => Err(SessionError::Rejected(format!(
                        "agent {agent} is already bound with a different identity"
                    ))),
                },
                AgentBindingState::Refused { reason } => match &decision {
                    BindDecision::Refused { reason: want } if reason == want => {
                        Ok(BindOutcome::AlreadyApplied)
                    }
                    _ => Err(SessionError::Rejected(format!(
                        "agent {agent} binding was already refused"
                    ))),
                },
                AgentBindingState::Pending {
                    request: expected,
                    carrier,
                    launcher,
                } => {
                    if expected != &request {
                        return Err(SessionError::Rejected(format!(
                            "binding request {request:?} does not match pending request {expected:?}"
                        )));
                    }
                    let carrier = *carrier;
                    let launcher = *launcher;
                    let anchor_task = rec.anchor;
                    match &decision {
                        BindDecision::Bound { session, anchor } => {
                            rec.binding = AgentBindingState::Bound {
                                session: session.clone(),
                                anchor: anchor.clone(),
                            };
                            let signal = BindSignal(decision.clone());
                            tx.signal(carrier, BindSignal::KEY, &signal).await?;
                            if let Some(launcher) = launcher {
                                tx.signal(launcher, BindSignal::KEY, &signal).await?;
                            }
                        }
                        BindDecision::Refused { reason } => {
                            rec.binding = AgentBindingState::Refused {
                                reason: reason.clone(),
                            };
                            rec.archived = true;
                            let signal = BindSignal(decision.clone());
                            tx.signal(carrier, BindSignal::KEY, &signal).await?;
                            if let Some(launcher) = launcher {
                                tx.signal(launcher, BindSignal::KEY, &signal).await?;
                            }
                            tx.abort_task(anchor_task).await?;
                        }
                    }
                    Ok(BindOutcome::Applied)
                }
            }
        })
        .await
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
    let mut tools = effective_tool_names(host, Some(registry), rec.id);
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
    let mut tools = effective_tool_names(host, Some(registry), rec.id);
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

/// Archives `target` under `root`: stops its active turn, withdraws all queued items, releases name.
pub(crate) async fn archive_agent(
    session: &Session,
    host: &Host,
    root: ConversationId,
    target: ConversationId,
) -> Result<AgentSummary, SessionError> {
    session
        .commit(async |tx| {
            let reg = tx.doc(root, Registry::default).await?;
            if !reg.agents.contains_key(&target) {
                return Err(SessionError::Rejected(format!(
                    "agent {target} does not exist under root {root}"
                )));
            }
            quiet_run_carriers(tx, target).await?;
            record_stop(tx, target).await?;
            tx.abort_conversation(target, false);
            withdraw_all_queued(tx, target, "archived").await?;
            let reg = tx.doc(root, Registry::default).await?;
            let rec = reg.agents.get_mut(&target).expect("checked above");
            rec.archived = true;
            let rec_clone = rec.clone();
            let reg_clone = reg.clone();
            summarize_record_tx(tx, host, &reg_clone, &rec_clone).await
        })
        .await
}

/// Restores an archived agent under `root`, optionally assigning a new free name.
pub(crate) async fn restore_agent(
    session: &Session,
    host: &Host,
    root: ConversationId,
    target: ConversationId,
    new_name: Option<String>,
) -> Result<AgentSummary, SessionError> {
    session
        .commit(async |tx| {
            let reg = tx.doc(root, Registry::default).await?;
            let Some(existing) = reg.agents.get(&target).cloned() else {
                return Err(SessionError::Rejected(format!(
                    "agent {target} does not exist under root {root}"
                )));
            };
            if matches!(existing.binding, AgentBindingState::Refused { .. }) {
                return Err(SessionError::Rejected(format!(
                    "agent {target} was never bound and cannot be restored"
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
                    "Active agent name {desired:?} is already in use; try {suggestion:?}."
                )));
            }
            let rec = reg.agents.get_mut(&target).expect("checked above");
            rec.name = desired;
            rec.archived = false;
            let rec_clone = rec.clone();
            let reg_clone = reg.clone();
            summarize_record_tx(tx, host, &reg_clone, &rec_clone).await
        })
        .await
}

async fn quiet_run_carriers(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<(), SessionError> {
    let inputs: Vec<SubmissionId> = tx
        .existing_doc::<Live>(conversation)
        .await?
        .and_then(|live| live.run.as_ref())
        .map(|run| run.inputs.clone())
        .unwrap_or_default();
    for input in inputs {
        if let Some(notify) = tx.submission(input).await?.and_then(|sub| sub.notify) {
            let _ = tx.signal(notify.task_id, Quiet::KEY, &Quiet {}).await?;
        }
    }
    Ok(())
}

async fn withdraw_all_queued(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    reason: &str,
) -> Result<(), SessionError> {
    let Some(inbox) = tx.existing_doc::<Inbox>(conversation).await? else {
        return Ok(());
    };
    let items: Vec<_> = std::mem::take(&mut inbox.items);
    for item in items {
        tx.settle_submission(item.id, runs::unanswered(reason, None))
            .await?;
    }
    Ok(())
}

/// Checks if adding a foreground wait edge `sender -> target` would form a cycle.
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
        }
    }
    Ok(false)
}

/// Finds `fork_point` for `context: "fork"`: newest visible entry with `id <= Live.run.first - 1`.
/// Returns `None` when turn 1 has no prior entry (caller starts fresh).
async fn fork_point_for(
    session: &Session,
    sender: ConversationId,
) -> Result<Option<EntryId>, SessionError> {
    let live = session.snapshot::<Live>(sender).await?;
    let Some(EntryId(first)) = live.and_then(|l| l.run).and_then(|r| r.first) else {
        return Ok(None);
    };
    if first <= 1 {
        return Ok(None);
    }
    let query = EntryQuery {
        conversation: sender,
        oldest: None,
        newest: Some(EntryId(first - 1)),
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
            description: "Spawn, message, inspect, update, and stop subagents in this session. \
                 Usable directly or as `await tools.agent(...)` in code mode.\n\
                 Actions:\n\
                 - `spawn` (default when `action` is omitted): start a new subagent with `name` and \
                 `task`. Optional `context`: \"fresh\" (default) or \"fork\" (copies history and \
                 kept values before the current turn). Optional `model` (`provider/model`), \
                 `effort`, `tools` (subset of your tools; `[]` grants no ordinary tools, omitting \
                 code mode and `agent` while keeping `reply` when `schema` is set). Detached by \
                 default, returning `{id, name, request, tools, note?}` and reporting back when \
                 done. Pass `wait: true` to await `{text}` / `{result}` / `{error}`, or `once: true` \
                 (exclusive with `wait`) to wait and archive on settlement. Pass `schema` (with \
                 `wait` or `once`, an object JSON Schema) to require a validated `reply` call.\n\
                 - `send`: message `to` (agent name, `{id}`, `\"parent\"`, or `\"main\"`) with \
                 `message`. Optional `wait: true` for children or active siblings (`parent` and \
                 `main` accept one-way steering only). Sending by `{id}` to an archived direct \
                 child restores it if its name is free.\n\
                 - `list`: list accessible agents and your grantable `tools` (optional `archived: true`).\n\
                 - `answer`: immediately read `{state, text?, result?, error?}` for a child or sibling.\n\
                 - `update`: change a direct child's `model`, `effort`, or `tools` (`null` resets to \
                 inherited).\n\
                 - `stop`: stop a direct child's active turn; optional `archive: true` also archives \
                 it and withdraws its queued messages.\n\
                 Code mode example (waited batch):\n\
                 `const results = await Promise.all(items.map((x) => tools.agent({ name: \"check-\" + x, task: \"Check \" + x, once: true, tools: [\"read\"] })));`"
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["spawn", "send", "list", "answer", "update", "stop"]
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
                        ]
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
                        ]
                    },
                    "task": { "type": "string" },
                    "message": { "type": "string" },
                    "context": { "type": "string", "enum": ["fresh", "fork"] },
                    "model": { "type": ["string", "null"] },
                    "effort": { "type": ["string", "null"] },
                    "tools": { "type": ["array", "null"], "items": { "type": "string" } },
                    "wait": { "type": "boolean" },
                    "once": { "type": "boolean" },
                    "schema": { "type": "object" },
                    "archived": { "type": "boolean" },
                    "archive": { "type": "boolean" }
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
        id.parse::<u64>()
            .map(ConversationId)
            .map_err(|_| format!("Invalid agent id {id:?}."))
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

fn parse_action(arguments: &Map<String, Value>) -> Result<AgentAction, String> {
    let action_str = match arguments.get("action") {
        None => "spawn",
        Some(Value::String(s)) => s.as_str(),
        Some(_) => return Err("`action` must be a string.".into()),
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
            "Unknown action {other:?}; expected spawn, send, list, answer, update, or stop."
        )),
    }
}

fn validate_name(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Agent `name` cannot be empty.".into());
    }
    if trimmed.len() > MAX_NAME_LEN {
        return Err(format!("Agent `name` exceeds {MAX_NAME_LEN} bytes."));
    }
    if is_reserved_name(trimmed) {
        return Err(format!(
            "Name {trimmed:?} is reserved; choose another name."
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
    /// Finished immediately with a tool output / error.
    Immediate(Box<Result<ToolOutput, ToolError>>),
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
        AgentAction::Send(args) => handle_send(host, run, args).await,
        AgentAction::List(args) => handle_list(host, run, args).await,
        AgentAction::Answer(args) => handle_answer(run, args).await,
        AgentAction::Update(args) => handle_update(host, run, args).await,
        AgentAction::Stop(args) => handle_stop(host, run, args).await,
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

/// Resumes a `ToolTask` parked in `At::AwaitBind` once `BindSignal` arrives.
pub(crate) async fn finish_await_bind(
    run: &Run<ToolTask>,
    started: Value,
) -> Result<Result<ToolOutput, ToolError>, TaskError> {
    match run.signal::<BindSignal>(BindSignal::KEY).await? {
        Some(Signalled::Value(BindSignal(BindDecision::Bound { .. }))) => {
            Ok(Ok(structured_output(started)))
        }
        Some(Signalled::Value(BindSignal(BindDecision::Refused { reason }))) => Ok(Err(
            ToolError::Failed(format!("Agent binding refused: {reason}")),
        )),
        Some(Signalled::Expired) | None => Ok(Err(ToolError::Failed(
            "Agent binding did not complete.".into(),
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
            "Agent `task` cannot be empty.".into(),
        ))));
    }
    let wait = args.wait.unwrap_or(false);
    let once = args.once.unwrap_or(false);
    if wait && once {
        return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
            "`wait` and `once` are mutually exclusive; set at most one.".into(),
        ))));
    }
    let waits = wait || once;
    if args.schema.is_some() && !waits {
        return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
            "`schema` requires either `wait: true` or `once: true`.".into(),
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
                "This branch has been retired and cannot spawn agents.".into(),
            )));
            return Ok(Step::Stay);
        }
        if registry_snapshot.active_named(&name).is_some() {
            let suggestion = registry_snapshot.suggest_free_name(&name);
            immediate = Some(Err(ToolError::Arguments(format!(
                "An active agent named {name:?} already exists; send to it or use {suggestion:?}."
            ))));
            return Ok(Step::Stay);
        }

        // Validate requested tools against caller's current grantable authority.
        let parent_allowed = effective_tool_names(host, Some(&registry_snapshot), sender);
        let tools_override = match &args.tools {
            None => None,
            Some(requested) => {
                let mut deduped = Vec::new();
                for tool_name in requested {
                    if !parent_allowed.iter().any(|allowed| allowed == tool_name) {
                        immediate = Some(Err(ToolError::Arguments(format!(
                            "Tool {tool_name:?} is not available to grant (grantable: {}).",
                            parent_allowed.join(", ")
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

        // Determine effective child tools and cache note.
        let mut child_tools = match &tools_override {
            None => parent_allowed.clone(),
            Some(list) => list.clone(),
        };
        if args.schema.is_some() {
            child_tools.push(REPLY_TOOL.into());
        }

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
        let origin_generation = parent_live.run.as_ref().map(|r| r.task);
        let running_bg = parent_live.background.clone();

        // 1. Create Anchor background task owned by sender conversation.
        let anchor = tx
            .create_task::<Anchor>(TaskOwner::Background(sender), ())
            .await?;

        // 2. Create child conversation (fresh or forked at `Live.run.first - 1`) owned by Anchor.
        let child = match fork_point {
            None => tx.create_conversation(Some(anchor)).await?,
            Some(at) => {
                let forked = tx.fork_conversation(sender, at, Some(anchor)).await?;
                let gone = fork_ended_bg
                    .into_iter()
                    .chain(running_bg.into_iter().map(|c| (c, ToolCallEnd::Aborted)));
                for (bg, end) in gone.filter(|(bg, _)| bg.id.0 < at.0) {
                    runs::tell_gone(tx, forked, bg, end).await?;
                }
                forked
            }
        };

        // 3. Configure child's Settings (inheriting cwd, free_tools, instructions; resolving model/effort/cache_key).
        let now = tx.now();
        let model_changed = parent_settings.model.as_ref() != Some(&resolved_model.model);
        let tools_changed = child_tools != parent_allowed;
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

        // 5. Create initial Carrier owned by Anchor.
        let wait_spec = waits.then_some(WaitSpec {
            reply: args.schema.is_some(),
            archive: once,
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
                },
            )
            .await?;
        let request = carrier_request_id(carrier, 1);

        // 6. Register child in root's Registry atomically.
        let binding = if needs_binding {
            AgentBindingState::Pending {
                request: request.clone(),
                carrier,
                launcher: (!waits).then_some(caller_task),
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
            origin_program: None,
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
            started["note"] = json!(
                "Context not cached: a fork on a different model or with different tools pays prompt tokens in full."
            );
        }

        if needs_binding {
            return Ok(Step::Sleep {
                then: ToolAt::AwaitBind {
                    root,
                    agent: child,
                    request,
                    started,
                },
                until: None,
                signals: vec![BindSignal::key(BindSignal::KEY)],
            });
        }

        immediate = Some(Ok(structured_output(started)));
        Ok(Step::Stay)
    })
    .await?;

    match immediate {
        Some(result) => Ok(AgentToolStep::immediate(result)),
        None => Ok(AgentToolStep::Parked),
    }
}

async fn handle_send(
    host: &Rc<Host>,
    run: &Run<ToolTask>,
    args: SendArgs,
) -> Result<AgentToolStep, TaskError> {
    if args.message.trim().is_empty() {
        return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
            "`message` cannot be empty.".into(),
        ))));
    }
    let wait = args.wait.unwrap_or(false);
    let session = run.session();
    let sender = run.conversation();
    let root = root_of_session(session, sender).await?;
    let caller_task = run.id();

    let mut immediate: Option<Result<ToolOutput, ToolError>> = None;
    let mut started_one_way: Option<ConversationId> = None;

    run.commit(async |tx| {
        let registry = tx
            .existing_doc::<Registry>(root)
            .await?
            .cloned()
            .unwrap_or_default();
        if registry.retired {
            immediate = Some(Err(ToolError::Failed(
                "This branch has been retired and cannot send messages.".into(),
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
                        "main has no parent to send to.".into(),
                    )));
                    return Ok(Step::Stay);
                };
                if wait {
                    immediate = Some(Err(ToolError::Arguments(
                        "Parent and main accept only one-way steering; `wait` is not allowed."
                            .into(),
                    )));
                    return Ok(Step::Stay);
                }
                let parent_id = rec.parent;
                let (parent_name, parent_archived) = if parent_id == root {
                    ("main".to_owned(), false)
                } else {
                    let parent_rec = registry.agents.get(&parent_id);
                    (
                        parent_rec
                            .map(|r| r.name.clone())
                            .unwrap_or_else(|| parent_id.0.to_string()),
                        parent_rec.is_some_and(|r| r.archived),
                    )
                };
                ResolvedSend::OneWay {
                    target: parent_id,
                    name: parent_name,
                    archived: parent_archived,
                }
            }
            Target::Name(name) if name == "main" => {
                if sender == root {
                    immediate = Some(Err(ToolError::Arguments(
                        "Cannot send a message to yourself.".into(),
                    )));
                    return Ok(Step::Stay);
                }
                if wait {
                    immediate = Some(Err(ToolError::Arguments(
                        "Parent and main accept only one-way steering; `wait` is not allowed."
                            .into(),
                    )));
                    return Ok(Step::Stay);
                }
                ResolvedSend::OneWay {
                    target: root,
                    name: "main".to_owned(),
                    archived: false,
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
                    immediate = Some(Err(ToolError::Arguments(
                        "Cannot send a message to yourself.".into(),
                    )));
                    return Ok(Step::Stay);
                }
                if target_id == root || self_rec.as_ref().is_some_and(|r| r.parent == target_id) {
                    if wait {
                        immediate = Some(Err(ToolError::Arguments(
                            "Parent and main accept only one-way steering; `wait` is not allowed."
                                .into(),
                        )));
                        return Ok(Step::Stay);
                    }
                    let (tname, tarch) = if target_id == root {
                        ("main".to_owned(), false)
                    } else {
                        let parent_rec = registry.agents.get(&target_id);
                        (
                            parent_rec
                                .map(|r| r.name.clone())
                                .unwrap_or_else(|| target_id.0.to_string()),
                            parent_rec.is_some_and(|r| r.archived),
                        )
                    };
                    ResolvedSend::OneWay {
                        target: target_id,
                        name: tname,
                        archived: tarch,
                    }
                } else {
                    let Some(target) = registry.agents.get(&target_id).cloned() else {
                        immediate = Some(Err(ToolError::Arguments(format!(
                            "No agent with id {id:?} exists."
                        ))));
                        return Ok(Step::Stay);
                    };
                    if matches!(target.binding, AgentBindingState::Refused { .. }) {
                        immediate = Some(Err(ToolError::Failed(format!(
                            "Agent {id:?} was never bound."
                        ))));
                        return Ok(Step::Stay);
                    }
                    let is_child = target.parent == sender;
                    let is_sibling = self_rec
                        .as_ref()
                        .is_some_and(|me| target.parent == me.parent && target.id != sender);
                    if !is_child && !is_sibling {
                        immediate = Some(Err(ToolError::Failed(format!(
                            "Agent {:?} ({id}) is neither your direct child nor your sibling.",
                            target.name
                        ))));
                        return Ok(Step::Stay);
                    }
                    if target.archived {
                        if !is_child {
                            immediate = Some(Err(ToolError::Failed(format!(
                                "Sibling {:?} is archived; only its parent can restore it.",
                                target.name
                            ))));
                            return Ok(Step::Stay);
                        }
                        if let Some(holder) = registry.active_named(&target.name)
                            && holder.id != target.id
                        {
                            let suggestion = registry.suggest_free_name(&target.name);
                            immediate = Some(Err(ToolError::Failed(format!(
                                "Cannot restore archived agent {:?}: that name is now held by an \
                                 active agent (suggested free name: {suggestion:?}).",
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
                        immediate = Some(Err(ToolError::Arguments(
                            "Cannot send a message to yourself.".into(),
                        )));
                        return Ok(Step::Stay);
                    }
                    let is_child = target.parent == sender;
                    let is_sibling = self_rec
                        .as_ref()
                        .is_some_and(|me| target.parent == me.parent && target.id != sender);
                    if !is_child && !is_sibling {
                        immediate = Some(Err(ToolError::Failed(format!(
                            "Agent {name:?} is neither your direct child nor your sibling."
                        ))));
                        return Ok(Step::Stay);
                    }
                    ResolvedSend::Agent {
                        record: Box::new(target),
                        restore: false,
                    }
                } else {
                    // Check if an archived agent has this name to give an accurate error.
                    let archived_child = registry
                        .agents
                        .values()
                        .find(|r| r.archived && r.name == *name && r.parent == sender);
                    let archived_sibling = registry.agents.values().find(|r| {
                        r.archived
                            && r.name == *name
                            && self_rec
                                .as_ref()
                                .is_some_and(|me| r.parent == me.parent && r.id != sender)
                    });
                    if let Some(child) = archived_child {
                        immediate = Some(Err(ToolError::Failed(format!(
                            "Agent {name:?} is archived; send by {{\"id\": \"{}\"}} to restore it.",
                            child.id.0
                        ))));
                    } else if archived_sibling.is_some() {
                        immediate = Some(Err(ToolError::Failed(format!(
                            "Sibling {name:?} is archived; only its parent can restore it."
                        ))));
                    } else {
                        immediate = Some(Err(ToolError::Arguments(format!(
                            "No active agent is named {name:?} (use `list` to inspect agents)."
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
                immediate = Some(Ok(structured_output(json!({
                    "id": target.0.to_string(),
                    "name": name,
                    "request": req_id,
                }))));
                Ok(Step::Stay)
            }
            ResolvedSend::Agent { record, restore } => {
                if wait && would_cycle(tx, sender, record.id).await? {
                    immediate = Some(Err(ToolError::Failed(format!(
                        "Waiting on agent {:?} would create a wait cycle.",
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
                });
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
                            needs_binding: false,
                        },
                    )
                    .await?;
                let req_id = carrier_request_id(carrier, 1);
                if wait {
                    let live = tx.doc(sender, Live::default).await?;
                    if let Some(slot) = live.slot(caller_task) {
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
                immediate = Some(Ok(structured_output(json!({
                    "id": record.id.0.to_string(),
                    "name": record.name,
                    "request": req_id,
                }))));
                Ok(Step::Stay)
            }
        }
    })
    .await?;

    if let Some(target) = started_one_way {
        host.report_run(target, None, true);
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
    let tools = effective_tool_names(host, Some(&registry), sender);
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
                        "Agent {id:?} is not accessible from this conversation."
                    )))));
                }
                None => {
                    return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
                        format!("No agent with id {id:?} exists."),
                    ))));
                }
            }
        }
        Target::Name(name) => {
            if let Some(rec) = registry.active_named(name) {
                if !is_accessible(rec) {
                    return Ok(AgentToolStep::immediate(Err(ToolError::Failed(format!(
                        "Agent {name:?} is not accessible from this conversation."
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
                            format!("No accessible agent is named {name:?}."),
                        ))));
                    }
                    _ => {
                        return Ok(AgentToolStep::immediate(Err(ToolError::Arguments(
                            format!(
                                "Multiple archived agents share the name {name:?}; specify {{\"id\": ...}}."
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
    args: UpdateArgs,
) -> Result<AgentToolStep, TaskError> {
    let session = run.session();
    let sender = run.conversation();
    let root = root_of_session(session, sender).await?;
    let mut immediate: Option<Result<ToolOutput, ToolError>> = None;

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

        let parent_allowed = effective_tool_names(host, Some(&registry), sender);
        let next_tools_override = match &args.tools {
            Patch::Keep => existing.tools_override.clone(),
            Patch::Reset => None,
            Patch::Set(requested) => {
                let mut deduped = Vec::new();
                for tool_name in requested {
                    if !parent_allowed.iter().any(|allowed| allowed == tool_name) {
                        immediate = Some(Err(ToolError::Arguments(format!(
                            "Tool {tool_name:?} is not available to grant (grantable: {}).",
                            parent_allowed.join(", ")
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
        immediate = Some(Ok(structured_output(
            serde_json::to_value(summary).expect("AgentSummary serializes"),
        )));
        Ok(Step::Stay)
    })
    .await?;

    Ok(AgentToolStep::immediate(
        immediate.expect("update always completes immediately"),
    ))
}

async fn handle_stop(
    host: &Rc<Host>,
    run: &Run<ToolTask>,
    args: StopArgs,
) -> Result<AgentToolStep, TaskError> {
    let session = run.session();
    let sender = run.conversation();
    let root = root_of_session(session, sender).await?;
    let mut immediate: Option<Result<ToolOutput, ToolError>> = None;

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
        // Signal Quiet to active run carriers BEFORE aborting so the stopping caller is not
        // echoed back (while an answer that already won the race still reports).
        quiet_run_carriers(tx, target_id).await?;
        record_stop(tx, target_id).await?;
        tx.abort_conversation(target_id, false);
        if args.archive {
            withdraw_all_queued(tx, target_id, "archived").await?;
            let reg = tx.doc(root, Registry::default).await?;
            if let Some(rec) = reg.agents.get_mut(&target_id) {
                rec.archived = true;
            }
        } else {
            // Withdraw queued non-report messages on stop.
            if let Some(inbox) = tx.existing_doc::<Inbox>(target_id).await? {
                let withdrawn: Vec<_> = inbox
                    .items
                    .extract_if(.., |item| {
                        !matches!(item.ask, Ask::Hear { .. } | Ask::Agent { report: true, .. })
                    })
                    .collect();
                for item in withdrawn {
                    tx.settle_submission(item.id, runs::unanswered("aborted", None))
                        .await?;
                }
            }
        }
        let reg = tx.doc(root, Registry::default).await?.clone();
        let rec = reg.agents[&target_id].clone();
        let summary = summarize_record_tx(tx, host, &reg, &rec).await?;
        immediate = Some(Ok(structured_output(
            serde_json::to_value(summary).expect("AgentSummary serializes"),
        )));
        Ok(Step::Stay)
    })
    .await?;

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
                    "No agent with id {id:?} exists."
                )));
            };
            if rec.parent != sender {
                return Err(ToolError::Failed(format!(
                    "Only the direct parent can manage agent {:?} ({id}).",
                    rec.name
                )));
            }
            Ok(target_id)
        }
        Target::Name(name) => {
            if let Some(rec) = registry.active_named(name) {
                if rec.parent != sender {
                    return Err(ToolError::Failed(format!(
                        "Only the direct parent can manage agent {name:?}."
                    )));
                }
                return Ok(rec.id);
            }
            let archived: Vec<_> = registry
                .agents
                .values()
                .filter(|r| r.name == *name && r.parent == sender)
                .collect();
            match archived.as_slice() {
                [only] => Ok(only.id),
                [] => Err(ToolError::Arguments(format!(
                    "No direct child agent is named {name:?}."
                ))),
                _ => Err(ToolError::Arguments(format!(
                    "Multiple archived child agents share the name {name:?}; specify {{\"id\": ...}}."
                ))),
            }
        }
    }
}
