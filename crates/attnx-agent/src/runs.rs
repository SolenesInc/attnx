//! How runs begin and end, as parts of the commits that make it so.

use attnx_kernel::{
    ConversationId, EntryId, NewEntry, SessionError, Settlement, SubmissionId, TaskId, TaskOwner,
    Tx, Unanswered,
};
use attnx_models::{AssistantMessage, Message, StopReason, Usage, UserMessage};
use attnx_telemetry::RunEnd;
use serde_json::json;

use crate::compaction::{Compaction, CompactionInput};
use crate::documents::{
    Ask, Attempt, CompactionReason, Inbox, Live, LiveCompaction, LiveRun, Mode, Note, Queued,
    RunFailure, RunReport, Totals,
};
use crate::generation::{Generation, GenerationInput};

pub(crate) enum Outcome {
    Answered(EntryId),
    /// With the summary.
    Compacted(EntryId),
    Failed(RunEnd, Option<String>),
}

/// Moves the messages that steer into the conversation.
pub(crate) async fn place_steers(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<Vec<SubmissionId>, SessionError> {
    let inbox = tx.doc(conversation, Inbox::default).await?;
    let steers = |item: &mut Queued| {
        let mode = Mode::Steer;
        matches!(item.ask, Ask::Answer { mode: known, .. } if known == mode)
    };
    let steers: Vec<Queued> = inbox.items.extract_if(.., steers).collect();
    let mut inputs = Vec::new();
    for item in steers {
        inputs.push(place(tx, conversation, item).await?);
    }
    Ok(inputs)
}

/// Moves the messages whose turn it is into the conversation. It takes no other thing that waits.
pub(crate) async fn place_messages(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<Vec<SubmissionId>, SessionError> {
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

async fn place(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    item: Queued,
) -> Result<SubmissionId, SessionError> {
    let Queued {
        id,
        request_id,
        ask,
    } = item;
    let timestamp = tx.now();
    let (kind, message) = match ask {
        Ask::Answer { content, .. } => {
            let message = Message::User(UserMessage { content, timestamp });
            ("user", Some(vec![json!(message)]))
        }
        Ask::Compact { .. } => ("compact", None),
    };
    let entry = NewEntry {
        kind: kind.into(),
        model: message,
        data: Some(Note::Input { request_id }.json()),
        ..NewEntry::default()
    };
    let entry = tx.append_entry(conversation, entry).await?;
    tx.place_submission(id, entry).await?;
    Ok(id)
}

/// Starts a run that answers the inputs.
pub(crate) async fn start(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    inputs: Vec<SubmissionId>,
) -> Result<(), SessionError> {
    let owner = TaskOwner::Conversation(conversation);
    let task = tx.create_task::<Generation>(owner, GenerationInput {});
    let task = task.await?;
    begin(tx, conversation, task, inputs).await
}

async fn begin(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    task: TaskId,
    inputs: Vec<SubmissionId>,
) -> Result<(), SessionError> {
    let run = LiveRun {
        task,
        inputs,
        rounds: 0,
        started_at: tx.now(),
        usage: Usage::default(),
        context: Usage::default(),
    };
    let live = Live {
        run: Some(run),
        ..Live::default()
    };
    *tx.doc(conversation, Live::default).await? = live;
    Ok(())
}

/// Starts a run for what is next in turn. Returns whether anything was.
pub(crate) async fn start_next(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<bool, SessionError> {
    let inputs = place_messages(tx, conversation).await?;
    if !inputs.is_empty() {
        start(tx, conversation, inputs).await?;
        return Ok(true);
    }
    let inbox = tx.doc(conversation, Inbox::default).await?;
    let next = inbox.items.first().map(|item| item.ask.clone());
    let Some(Ask::Compact { instructions }) = next else {
        return Ok(false);
    };
    let item = inbox.items.remove(0);
    let input = place(tx, conversation, item).await?;
    let reason = CompactionReason::Manual;
    let wanted = CompactionInput {
        reason,
        instructions,
    };
    let owner = TaskOwner::Conversation(conversation);
    let task = tx.create_task::<Compaction>(owner, wanted).await?;
    begin(tx, conversation, task, vec![input]).await?;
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
    let live = tx.doc(conversation, Live::default).await?;
    let Some(run) = std::mem::take(live).run else {
        return Ok(None);
    };
    let (end, detail, settlement) = match outcome {
        Outcome::Answered(entry) => (RunEnd::Answered, None, Settlement::Answered(entry)),
        Outcome::Compacted(entry) => (RunEnd::Compacted, None, Settlement::Answered(entry)),
        Outcome::Failed(reason, detail) => {
            let settlement = unanswered(&name(reason), detail.as_deref());
            live.failure = Some(RunFailure {
                reason,
                detail: detail.clone(),
            });
            (reason, detail, settlement)
        }
    };
    for input in run.inputs {
        tx.settle_submission(input, settlement.clone()).await?;
    }
    let report = RunReport {
        end,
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

/// Adds what the model answered, and counts what it cost.
pub(crate) async fn append_answer(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    message: AssistantMessage,
) -> Result<EntryId, SessionError> {
    count(tx, conversation, &message).await?;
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

/// Counts what an answer cost.
pub(crate) async fn count(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    answer: &AssistantMessage,
) -> Result<(), SessionError> {
    let model = format!("{}/{}", answer.provider, answer.model);
    let totals = tx.doc(conversation, Totals::default).await?;
    *totals.models.entry(model).or_default() += answer.usage;
    let live = tx.doc(conversation, Live::default).await?;
    if let Some(run) = &mut live.run {
        run.usage += answer.usage;
    }
    Ok(())
}

/// Keeps what the model had said when it was cut off. The model does not see it again.
pub(crate) async fn keep_partial(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<(), SessionError> {
    let live = tx.doc(conversation, Live::default).await?;
    let partial = live
        .attempt
        .as_mut()
        .and_then(|attempt| attempt.message.take());
    if let Some(message) = partial {
        let stop_reason = StopReason::Aborted;
        let message = AssistantMessage {
            stop_reason,
            ..message
        };
        append_answer(tx, conversation, message).await?;
    }
    Ok(())
}
