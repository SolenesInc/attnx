//! How runs begin and end, as parts of the commits that make it so.

use attnx_kernel::{
    ConversationId, EntryId, InputProgress, NewEntry, NewSubmission, Session, SessionError,
    Settlement, SubmissionId, SubmissionNotify, SubmissionProgress, TaskId, TaskOwner, Tx,
    Unanswered,
};
use attnx_models::{AssistantMessage, Message, Part, StopReason, Usage, UserMessage};
use attnx_telemetry::{RunEnd, ToolCallEnd};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::compaction::{self, Compaction, CompactionInput};
use crate::documents::{
    Ask, Attempt, AttemptUsage, BackgroundCall, CompactionReason, Inbox, Live, LiveCompaction,
    LiveRun, Mode, ModelFailure, ModelRef, Note, Queued, RunFailure, RunReport, Settings, Totals,
    TurnModel,
};
use crate::generation::{Generation, GenerationInput};

pub(crate) enum Outcome {
    Answered(EntryId),
    /// With the summary.
    Compacted(EntryId),
    Failed(Cause, Option<String>),
}

/// The cause also travels from a failed summary to the run that asked for it. Earlier releases
/// stored just the RunEnd in TaskError.detail.
#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum Cause {
    Run(RunEnd),
    Model(ModelFailure),
}

impl Cause {
    fn split(self) -> (RunEnd, Option<ModelFailure>) {
        match self {
            Self::Run(end) => (end, None),
            Self::Model(ModelFailure::KeyRefused) => {
                (RunEnd::SignedOut, Some(ModelFailure::KeyRefused))
            }
            Self::Model(failure) => (RunEnd::ModelError, Some(failure)),
        }
    }
}

/// Effective settings for the current turn, applying the frozen model and effort of a subagent's
/// active run when present so mid-turn `agent(action: "update")` applies at the next turn boundary.
pub(crate) async fn settings_for_turn(
    session: &Session,
    conversation: ConversationId,
) -> Result<Settings, SessionError> {
    let mut settings = session
        .snapshot::<Settings>(conversation)
        .await?
        .unwrap_or_default();
    if let Some(frozen) = session
        .snapshot::<Live>(conversation)
        .await?
        .and_then(|live| live.run)
        .and_then(|run| run.frozen)
    {
        settings.model = frozen.model;
        settings.effort = frozen.effort;
    }
    Ok(settings)
}

/// Whether a queued inbox item is a passive notice (background completion, agent report, or
/// one-way steering message with no waiting `Carrier`) rather than a request that a person or
/// `Carrier` waits on.
pub(crate) async fn is_notice(tx: &Tx<'_>, item: &Queued) -> Result<bool, SessionError> {
    match &item.ask {
        Ask::Hear { .. } => Ok(true),
        Ask::Agent { report: true, .. } => Ok(true),
        Ask::Agent { report: false, .. } => Ok(tx
            .submission(item.id)
            .await?
            .is_none_or(|sub| sub.notify.is_none())),
        Ask::Answer { .. } | Ask::Compact { .. } => Ok(false),
    }
}

/// Removes and returns all non-notice items from `conversation`'s `Inbox`, keeping notices
/// (background completions, agent reports, and one-way steering messages) queued so `runs::end`
/// can place them into the log without starting a run.
pub(crate) async fn extract_non_notices(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<Vec<Queued>, SessionError> {
    let items = match tx.existing_doc::<Inbox>(conversation).await? {
        Some(inbox) => std::mem::take(&mut inbox.items),
        None => return Ok(Vec::new()),
    };
    let mut kept = Vec::new();
    let mut extracted = Vec::new();
    for item in items {
        if is_notice(tx, &item).await? {
            kept.push(item);
        } else {
            extracted.push(item);
        }
    }
    if !kept.is_empty() {
        tx.doc(conversation, Inbox::default).await?.items = kept;
    }
    Ok(extracted)
}

pub(crate) async fn is_busy(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<bool, SessionError> {
    let live = tx.existing_doc::<Live>(conversation).await?;
    Ok(live.is_some_and(|live| live.run.is_some()))
}

/// Puts something behind all that waits, and starts a run when none goes on. Returns whether it did.
pub(crate) async fn queue(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    request_id: Option<String>,
    ask: Ask,
) -> Result<(SubmissionId, bool), SessionError> {
    queue_with_notify(tx, conversation, request_id, ask, None).await
}

/// Like `queue`, attaching an optional `SubmissionNotify` that wakes a task upon settlement.
pub(crate) async fn queue_with_notify(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    request_id: Option<String>,
    ask: Ask,
    notify: Option<SubmissionNotify>,
) -> Result<(SubmissionId, bool), SessionError> {
    let submission = NewSubmission {
        conversation,
        request_id: request_id.clone(),
        notify,
        progress: SubmissionProgress::Input(InputProgress::Queued),
    };
    let id = tx.create_submission(submission).await?;
    let inbox = tx.doc(conversation, Inbox::default).await?;
    inbox.items.push(Queued {
        id,
        request_id,
        ask,
    });
    let started = !is_busy(tx, conversation).await? && start_next(tx, conversation).await?;
    Ok((id, started))
}

/// Moves what joins a run at once into the conversation.
pub(crate) async fn place_steers(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<Vec<(SubmissionId, EntryId)>, SessionError> {
    let steers = |ask: &Ask| match ask {
        Ask::Answer { mode, .. } => *mode == Mode::Steer,
        Ask::Hear { .. } | Ask::Agent { .. } => true,
        Ask::Compact { .. } => false,
    };
    place_all(tx, conversation, steers).await
}

async fn place_all(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    which: impl Fn(&Ask) -> bool,
) -> Result<Vec<(SubmissionId, EntryId)>, SessionError> {
    let inbox = tx.doc(conversation, Inbox::default).await?;
    let items = inbox.items.extract_if(.., |item| which(&item.ask));
    let items: Vec<Queued> = items.collect();
    let mut inputs = Vec::new();
    for item in items {
        inputs.push(place(tx, conversation, item).await?);
    }
    Ok(inputs)
}

/// Moves the messages whose turn it is into the conversation. It takes no other thing that waits.
pub(crate) async fn place_messages(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<Vec<(SubmissionId, EntryId)>, SessionError> {
    let mut inputs = place_steers(tx, conversation).await?;
    if inputs.is_empty() {
        let inbox = tx.doc(conversation, Inbox::default).await?;
        let is_message = |item: &Queued| matches!(item.ask, Ask::Answer { .. });
        if inbox.items.first().is_some_and(is_message) {
            let item = inbox.items.remove(0);
            inputs.push(place(tx, conversation, item).await?);
        }
    }
    Ok(inputs)
}

pub(crate) async fn place(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    item: Queued,
) -> Result<(SubmissionId, EntryId), SessionError> {
    let Queued {
        id,
        request_id,
        ask,
    } = item;
    let timestamp = tx.now();
    let said = |content| {
        let message = Message::User(UserMessage { content, timestamp });
        Some(vec![json!(message)])
    };
    let input = Note::Input { request_id };
    let (kind, message, note) = match ask {
        Ask::Answer { content, .. } => ("user", said(content), input),
        Ask::Hear {
            background,
            end,
            content,
        } => {
            let note = Note::Background { background, end };
            ("background", said(content), note)
        }
        Ask::Agent {
            from,
            from_name,
            report,
            content,
        } => {
            let note = Note::AgentMessage {
                from,
                from_name,
                report,
            };
            let kind = if report {
                "agent-report"
            } else {
                "agent-message"
            };
            (kind, said(content), note)
        }
        Ask::Compact { .. } => ("compact", None, input),
    };
    let entry = NewEntry {
        kind: kind.into(),
        model: message,
        data: Some(note.json()),
        ..NewEntry::default()
    };
    let entry = tx.append_entry(conversation, entry).await?;
    tx.place_submission(id, entry).await?;
    Ok((id, entry))
}

/// Tells the model that a call in the background has ended without its hearing of it. No run starts
/// for that.
pub(crate) async fn tell_gone(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    background: BackgroundCall,
    end: ToolCallEnd,
) -> Result<(), SessionError> {
    let BackgroundCall { id, name, .. } = &background;
    let text = format!(
        "This message comes from attnx, not from the user. The call of {name} that ran in the \
         background as {id} does not run any more, and no other message comes about it. It may \
         have done its work, or a part of it."
    );
    let message = Message::User(UserMessage {
        content: vec![Part::text(text)],
        timestamp: tx.now(),
    });
    let note = Note::Background { background, end };
    append(tx, conversation, "background", &message, Some(note)).await?;
    Ok(())
}

/// Starts a run that answers the inputs.
pub(crate) async fn start(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    inputs: Vec<SubmissionId>,
    first: Option<EntryId>,
) -> Result<(), SessionError> {
    let owner = TaskOwner::Conversation(conversation);
    let task = tx.create_task::<Generation>(owner, GenerationInput {});
    let task = task.await?;
    begin(tx, conversation, task, inputs, first).await
}

async fn begin(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    task: TaskId,
    inputs: Vec<SubmissionId>,
    first: Option<EntryId>,
) -> Result<(), SessionError> {
    let is_subagent = tx
        .conversation(conversation)
        .await?
        .and_then(|c| c.owner)
        .is_some();
    let frozen = if is_subagent {
        let settings = tx
            .existing_doc::<Settings>(conversation)
            .await?
            .cloned()
            .unwrap_or_default();
        Some(TurnModel {
            model: settings.model,
            effort: settings.effort,
        })
    } else {
        None
    };
    let run = LiveRun {
        task,
        origin: Some(task),
        inputs,
        first,
        frozen,
        rounds: 0,
        started_at: tx.now(),
        usage: Usage::default(),
        context: Usage::default(),
    };
    let live = tx.doc(conversation, Live::default).await?;
    clear(live);
    live.run = Some(run);
    Ok(())
}

/// Takes away all that belongs to a run.
fn clear(live: &mut Live) -> Option<LiveRun> {
    let background = std::mem::take(&mut live.background);
    let programs = std::mem::take(&mut live.programs);
    let before = Live {
        background,
        programs,
        ..Live::default()
    };
    std::mem::replace(live, before).run
}

/// Starts a run for what is next in turn. Returns whether anything was.
pub(crate) async fn start_next(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<bool, SessionError> {
    let placed = place_messages(tx, conversation).await?;
    if !placed.is_empty() {
        let first = placed.iter().map(|(_, entry)| *entry).min();
        let inputs = placed.into_iter().map(|(id, _)| id).collect();
        start(tx, conversation, inputs, first).await?;
        return Ok(true);
    }
    let inbox = tx.doc(conversation, Inbox::default).await?;
    let next = inbox.items.first().map(|item| item.ask.clone());
    let Some(Ask::Compact { instructions }) = next else {
        return Ok(false);
    };
    let item = inbox.items.remove(0);
    let (input, entry) = place(tx, conversation, item).await?;
    let reason = CompactionReason::Manual;
    let wanted = CompactionInput {
        reason,
        instructions,
    };
    let owner = TaskOwner::Conversation(conversation);
    let task = tx.create_task::<Compaction>(owner, wanted).await?;
    begin(tx, conversation, task, vec![input], Some(entry)).await?;
    show_compaction(tx, conversation, task, reason).await?;
    Ok(true)
}

/// Shows that the run waits for a summary.
pub(crate) async fn show_compaction(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    task: TaskId,
    reason: CompactionReason,
) -> Result<(), SessionError> {
    let live = tx.doc(conversation, Live::default).await?;
    live.compaction = Some(LiveCompaction { task, reason });
    live.attempt = Some(Attempt::first());
    Ok(())
}

/// Ends the run that goes on, and settles its inputs.
pub(crate) async fn end(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    outcome: Outcome,
) -> Result<Option<RunReport>, SessionError> {
    let now = tx.now();
    compaction::end_shown(tx, conversation).await?;
    let live = tx.doc(conversation, Live::default).await?;
    let Some(run) = clear(live) else {
        return Ok(None);
    };
    let (end, failure, detail, settlement) = match outcome {
        Outcome::Answered(entry) => (RunEnd::Answered, None, None, Settlement::Answered(entry)),
        Outcome::Compacted(entry) => (RunEnd::Compacted, None, None, Settlement::Answered(entry)),
        Outcome::Failed(cause, detail) => {
            let (reason, failure) = cause.split();
            let settlement = unanswered(&name(reason), detail.as_deref());
            live.failure = Some(RunFailure {
                reason,
                model_failure: failure,
                detail: detail.clone(),
            });
            (reason, failure, detail, settlement)
        }
    };
    for &input in &run.inputs {
        tx.settle_submission(input, settlement.clone()).await?;
    }
    crate::agents::on_run_end(tx, conversation, &run.inputs, &settlement).await?;
    let report = RunReport {
        end,
        failure,
        detail,
        rounds: run.rounds,
        milliseconds: now.saturating_sub(run.started_at),
        usage: run.usage,
        context: run.context,
    };
    let note = Note::RunEnd {
        generation: run.task,
        report: report.clone(),
    };
    let entry = NewEntry {
        kind: "run-end".into(),
        data: Some(note.json()),
        ..NewEntry::default()
    };
    tx.append_entry(conversation, entry).await?;
    let can_go_on = matches!(
        end,
        RunEnd::Answered | RunEnd::Compacted | RunEnd::NothingToCompact
    );
    if !can_go_on {
        // Someone wants quiet, or the model does not answer. Notices (background completions,
        // agent reports, and one-way steering messages with no waiting Carrier) join the log
        // without starting a run so the model hears of them on its next turn. Queued Carrier
        // requests (`Ask::Agent` with a waiting `notify`) settle unanswered so their Carriers
        // and callers do not hang indefinitely. User messages and manual compactions stay queued.
        let items = match tx.existing_doc::<Inbox>(conversation).await? {
            Some(inbox) => std::mem::take(&mut inbox.items),
            None => Vec::new(),
        };
        let mut kept = Vec::new();
        let mut notices = Vec::new();
        let mut carrier_requests = Vec::new();
        for item in items {
            if is_notice(tx, &item).await? {
                notices.push(item);
            } else if end != RunEnd::Aborted && matches!(item.ask, Ask::Agent { .. }) {
                carrier_requests.push(item);
            } else {
                kept.push(item);
            }
        }
        if !kept.is_empty() {
            tx.doc(conversation, Inbox::default).await?.items = kept;
        }
        for item in notices {
            let (input, _) = place(tx, conversation, item).await?;
            tx.settle_submission(input, unanswered(&name(end), None))
                .await?;
        }
        for item in carrier_requests {
            tx.settle_submission(item.id, unanswered(&name(end), report.detail.as_deref()))
                .await?;
        }
    }
    Ok(Some(report))
}

fn name(end: RunEnd) -> String {
    let name = json!(end);
    name.as_str().expect("its name is a string").into()
}

pub(crate) fn unanswered(reason: &str, detail: Option<&str>) -> Settlement {
    Settlement::Unanswered(Unanswered {
        reason: reason.into(),
        detail: detail.map(|detail| json!(detail)),
    })
}

/// Adds an entry that the model sees.
pub(crate) async fn append(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    kind: &str,
    message: &Message,
    note: Option<Note>,
) -> Result<EntryId, SessionError> {
    let entry = NewEntry {
        kind: kind.into(),
        model: Some(vec![json!(message)]),
        data: note.map(|note| note.json()),
        ..NewEntry::default()
    };
    tx.append_entry(conversation, entry).await
}

/// What asking a model used.
pub(crate) struct Spent {
    pub model: ModelRef,
    pub usage: Usage,
    pub calls: Vec<AttemptUsage>,
}

/// Records durable usage and billing for one settled model call attempt. Invisible to the model.
pub(crate) async fn append_usage(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    usage: AttemptUsage,
) -> Result<EntryId, SessionError> {
    let entry = NewEntry {
        kind: "usage".into(),
        data: Some(Note::Usage(usage).json()),
        ..NewEntry::default()
    };
    tx.append_entry(conversation, entry).await
}

/// Adds what the model answered, and counts what it cost.
pub(crate) async fn append_answer(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    message: AssistantMessage,
) -> Result<EntryId, SessionError> {
    let spent = Spent {
        model: ModelRef {
            provider: message.provider.clone(),
            model: message.model.clone(),
        },
        usage: message.usage,
        calls: Vec::new(),
    };
    count(tx, conversation, &spent).await?;
    let live = tx.doc(conversation, Live::default).await?;
    let note = live.run.as_mut().map(|run| {
        run.context = message.usage;
        let generation = run.task;
        Note::Answer { generation }
    });
    append(
        tx,
        conversation,
        "assistant",
        &Message::Assistant(message),
        note,
    )
    .await
}

/// Counts what was spent, for the conversation and the run that goes on, and persists each
/// attempt's billing entry atomically in the same transaction.
pub(crate) async fn count(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    spent: &Spent,
) -> Result<(), SessionError> {
    let totals = tx.doc(conversation, Totals::default).await?;
    *totals.models.entry(spent.model.to_string()).or_default() += spent.usage;
    let live = tx.doc(conversation, Live::default).await?;
    if let Some(run) = &mut live.run {
        run.usage += spent.usage;
    }
    for call in &spent.calls {
        append_usage(tx, conversation, call.clone()).await?;
    }
    Ok(())
}

/// Keeps what the model had said when it was cut off. The model does not see it again.
pub(crate) async fn keep_partial(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<(), SessionError> {
    let live = tx.doc(conversation, Live::default).await?;
    let attempt = live
        .attempt
        .as_ref()
        .map(|attempt| attempt.number)
        .unwrap_or(1);
    let partial = live
        .attempt
        .as_mut()
        .and_then(|attempt| attempt.message.take());
    if let Some(message) = partial {
        let usage = message.usage;
        let provider = message.provider.clone();
        let model = message.model.clone();
        let milliseconds = tx.now().saturating_sub(message.timestamp);
        let stop_reason = StopReason::Aborted;
        let message = AssistantMessage {
            stop_reason,
            ..message
        };
        append_answer(tx, conversation, message).await?;
        if usage != Usage::default() {
            append_usage(
                tx,
                conversation,
                AttemptUsage {
                    provider,
                    model,
                    kind: crate::documents::UsageKind::Generation,
                    attempt,
                    end: attnx_telemetry::ModelCallEnd::Aborted,
                    milliseconds,
                    usage,
                    billing: attnx_models::Billing::default(),
                },
            )
            .await?;
        }
    }
    Ok(())
}
