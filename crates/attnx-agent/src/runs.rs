//! How runs begin and end, as parts of the commits that make it so.

use attnx_kernel::{
    ConversationId, EntryId, NewEntry, SessionError, Settlement, SubmissionId, TaskOwner, Tx,
    Unanswered,
};
use attnx_models::{AssistantMessage, Message, StopReason, Usage, UserMessage};
use attnx_telemetry::RunEnd;
use serde_json::json;

use crate::documents::{Inbox, Live, LiveRun, Mode, Note, Queued, RunFailure, RunReport, Totals};
use crate::generation::{Generation, GenerationInput};

/// When a run takes in messages that wait.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Boundary {
    /// The model is about to see the results of its tool calls.
    AfterTools,
    /// The run is over, or none goes on.
    AfterRun,
}

pub(crate) enum Outcome {
    Answered(EntryId),
    Failed(RunEnd, Option<String>),
}

/// Moves the messages whose turn it is into the conversation.
pub(crate) async fn place(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    at: Boundary,
) -> Result<Vec<SubmissionId>, SessionError> {
    let timestamp = tx.now();
    let inbox = tx.doc(conversation, Inbox::default).await?;
    let steers = |item: &mut Queued| item.mode == Mode::Steer;
    let mut placed: Vec<Queued> = inbox.items.extract_if(.., steers).collect();
    if placed.is_empty() && at == Boundary::AfterRun && !inbox.items.is_empty() {
        placed.push(inbox.items.remove(0));
    }
    let mut inputs = Vec::new();
    for Queued {
        id,
        request_id,
        content,
        ..
    } in placed
    {
        let message = Message::User(UserMessage { content, timestamp });
        let note = Note::Input { request_id };
        let entry = append(tx, conversation, "user", &message, Some(note)).await?;
        tx.place_submission(id, entry).await?;
        inputs.push(id);
    }
    Ok(inputs)
}

/// Starts a run that answers the inputs.
pub(crate) async fn start(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    inputs: Vec<SubmissionId>,
) -> Result<(), SessionError> {
    let owner = TaskOwner::Conversation(conversation);
    let task = tx.create_task::<Generation>(owner, GenerationInput {});
    let run = LiveRun {
        task: task.await?,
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

/// Starts a run for the messages whose turn it is. Returns whether there were any.
pub(crate) async fn start_next(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<bool, SessionError> {
    let inputs = place(tx, conversation, Boundary::AfterRun).await?;
    let any = !inputs.is_empty();
    if any {
        start(tx, conversation, inputs).await?;
    }
    Ok(any)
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
    let model = format!("{}/{}", message.provider, message.model);
    let totals = tx.doc(conversation, Totals::default).await?;
    *totals.models.entry(model).or_default() += message.usage;
    let live = tx.doc(conversation, Live::default).await?;
    let note = live.run.as_mut().map(|run| {
        run.usage += message.usage;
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
