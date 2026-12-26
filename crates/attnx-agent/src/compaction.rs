use std::rc::Rc;

use attnx_kernel::{
    ConversationId, EntryId, Head, NewEntry, Run, SessionError, Step, Task, TaskError, TaskRecord,
    Tx,
};
use attnx_models::{
    Answer, AssistantMessage, CallError, Message, Part, Remedy, Request, StopReason, SystemMessage,
    ToolCall, Usage, UserMessage,
};
use attnx_telemetry::{Event, Resumed, RunEnd};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::context::{self, Context, Cut};
use crate::documents::{
    Attempt, CompactionEnd, CompactionReason, CompactionReport, Live, ModelRef, Note, Retry,
    RunReport, Settings,
};
use crate::generation;
use crate::host::{Host, ModelCall};
use crate::runs::{self, Cause, Outcome};

/// How many characters of a tool's result the summary is made from. pi-durable takes as many.
const RESULT: usize = 2000;

const ROLE: &str = "\
You are a context summarization assistant. Your task is to read a conversation between a user and an \
AI assistant, then produce a structured summary following the exact format specified.

Do NOT continue the conversation. Do NOT respond to any questions in the conversation. ONLY output \
the structured summary.";

/// pi-durable's words.
const TASK: &str = "\
The messages above are a conversation to summarize. Create a structured context checkpoint summary \
that another LLM will use to continue the work. If the conversation starts with an earlier summary, \
preserve its information and fold the newer messages into it.

Use this EXACT format:

## Goal
[What is the user trying to accomplish? Can be multiple items if the session covers different tasks.]

## Constraints & Preferences
- [Any constraints, preferences, or requirements mentioned by user]
- [Or \"(none)\" if none were mentioned]

## Progress
### Done
- [x] [Completed tasks/changes]

### In Progress
- [ ] [Current work]

### Blocked
- [Issues preventing progress, if any]

## Key Decisions
- **[Decision]**: [Brief rationale]

## Next Steps
1. [Ordered list of what should happen next]

## Critical Context
- [Any data, examples, or references needed to continue]
- [Or \"(none)\" if not applicable]

Keep each section concise. Preserve exact file paths, function names, and error messages.";

/// Puts a summary in the place of the older part of a conversation. It works inside a run, so nothing
/// joins the conversation meanwhile.
pub(crate) struct Compaction(pub Rc<Host>);

#[derive(Serialize, Deserialize)]
pub(crate) struct CompactionInput {
    pub reason: CompactionReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct At {
    /// Counts from 1.
    attempt: u32,
}

type Ran = Result<(), TaskError>;

impl Task for Compaction {
    const KIND: &'static str = "compaction";
    const VERSION: u32 = 1;
    type Input = CompactionInput;
    type Checkpoint = At;
    type Output = ();

    fn start(_: &CompactionInput) -> At {
        At { attempt: 1 }
    }

    async fn run(&self, run: &Run<Self>, At { attempt }: At) -> Ran {
        let (session, conversation) = (run.session(), run.conversation());
        if run.record().restarts.is_some() {
            self.0.telemetry.emit(|| Event::Resumed {
                conversation,
                what: Resumed::ModelCall,
            });
        }
        let settings = session.snapshot::<Settings>(conversation).await?;
        let settings = settings.unwrap_or_default();
        let (service, ModelRef { provider, model }) = match self.0.model(&settings) {
            Ok(found) => found,
            Err(why) => return self.fail(run, Cause::Run(RunEnd::NoModel), why, None).await,
        };
        let context = Context::of(session, conversation).await?;
        let Some(cut) = context.cut() else {
            let why = "The conversation is too short to be compacted.";
            return self
                .fail(run, Cause::Run(RunEnd::NothingToCompact), why.into(), None)
                .await;
        };
        run.commit(async |tx| {
            tx.doc(conversation, Live::default).await?.attempt = Some(Attempt::number(attempt));
            Ok::<_, SessionError>(Step::Go(At { attempt }))
        })
        .await?;
        let began = session.now();
        let answer = Answer::new(AssistantMessage::pending(provider, model, began));
        let instructions = run.input().instructions.as_deref();
        let request = Request {
            model: model.clone(),
            effort: settings.effort.clone(),
            messages: question(&cut.before, instructions, began),
            session: settings.cache_key,
            cache: false,
        };
        let called = service.answer(request, &answer).await;
        let mut message = answer.message.into_inner();
        let summary = called.and_then(|()| summary(&message));
        let remedy = match &summary {
            Ok(_) => Remedy::None,
            Err(error) => {
                message.stop_reason = StopReason::Error;
                message.error_message = Some(error.message.clone());
                error.remedy
            }
        };
        let call = ModelCall {
            attempt,
            answer: &message,
            billing: answer.billing.get(),
            first_piece: None,
            now: session.now(),
        };
        self.0.report_call(conversation, call);
        match (summary, generation::wait(attempt, remedy)) {
            (Ok(summary), _) => {
                let before = context.tokens();
                self.place(run, &summary, &cut, before, &message).await
            }
            (Err(error), Some(wait)) => {
                self.retry(run, attempt, wait, error.message, &message)
                    .await
            }
            (Err(error), None) => {
                let end = generation::end(remedy, session.now());
                self.fail(run, end, error.message, Some(message)).await
            }
        }
    }

    async fn abort(&self, run: &Run<Self>, _: At) -> Ran {
        let reason = run.input().reason;
        let mut ended = Ended::default();
        run.commit(async |tx| {
            let outcome = |_| Outcome::Failed(Cause::Run(RunEnd::Aborted), None);
            let entry = NewEntry::default();
            let end = CompactionEnd::Aborted;
            ended = finish(tx, run.record(), reason, entry, end, outcome).await?;
            Ok::<_, SessionError>(Step::Aborted {
                reason: None,
                result: None,
            })
        })
        .await?;
        self.report(run.conversation(), ended);
        Ok(())
    }

    async fn faulted(
        &self,
        tx: &mut Tx<'_>,
        task: &TaskRecord,
        error: &TaskError,
    ) -> Result<(), SessionError> {
        let input = serde_json::from_value(task.input.clone());
        let input: CompactionInput =
            input.map_err(|error| SessionError::Rejected(error.to_string()))?;
        let why = error.message.clone();
        let end = CompactionEnd::Failed { why: why.clone() };
        let outcome = |_| Outcome::Failed(Cause::Run(RunEnd::Faulted), Some(why));
        let ended = finish(tx, task, input.reason, NewEntry::default(), end, outcome).await?;
        self.report(task.conversation_id, ended);
        Ok(())
    }
}

impl Compaction {
    async fn place(
        &self,
        run: &Run<Self>,
        summary: &str,
        cut: &Cut,
        before: u64,
        answer: &AssistantMessage,
    ) -> Ran {
        let (conversation, reason) = (run.conversation(), run.input().reason);
        let mut ended = Ended::default();
        run.commit(async |tx| {
            runs::count(tx, conversation, answer).await?;
            let text = format!(
                "The conversation history before this point was compacted into the following \
                 summary:\n\n<summary>\n{summary}\n</summary>"
            );
            let message = Message::User(UserMessage {
                content: vec![Part::text(text)],
                timestamp: tx.now(),
            });
            // The provider's count has the tools in it, which no count of the messages has.
            let after = before.saturating_sub(cut.replaced_tokens) + context::tokens([&message]);
            let live = tx.doc(conversation, Live::default).await?;
            if let Some(run) = &mut live.run {
                run.context = Usage {
                    input: after,
                    ..Usage::default()
                };
            }
            let entry = NewEntry {
                model: Some(vec![json!(message)]),
                head: Some(Head::At(cut.kept)),
                ..NewEntry::default()
            };
            let end = CompactionEnd::Compacted { before, after };
            ended = finish(tx, run.record(), reason, entry, end, Outcome::Compacted).await?;
            Ok::<_, SessionError>(Step::Done(()))
        })
        .await?;
        self.report(conversation, ended);
        Ok(())
    }

    /// Sleeps, and then makes the next attempt.
    async fn retry(
        &self,
        run: &Run<Self>,
        attempt: u32,
        wait: u64,
        error: String,
        answer: &AssistantMessage,
    ) -> Ran {
        let conversation = run.conversation();
        run.commit(async |tx| {
            runs::count(tx, conversation, answer).await?;
            let from = tx.now();
            let at = from + wait;
            tx.doc(conversation, Live::default).await?.attempt = Some(Attempt {
                retry: Some(Retry { from, at, error }),
                ..Attempt::number(attempt)
            });
            Ok::<_, SessionError>(Step::Sleep {
                then: At {
                    attempt: attempt + 1,
                },
                until: Some(at),
                signals: Vec::new(),
            })
        })
        .await?;
        Ok(())
    }

    /// Leaves the conversation as it is.
    async fn fail(
        &self,
        run: &Run<Self>,
        end: Cause,
        why: String,
        answer: Option<AssistantMessage>,
    ) -> Ran {
        let (conversation, reason) = (run.conversation(), run.input().reason);
        let mut ended = Ended::default();
        run.commit(async |tx| {
            if let Some(answer) = &answer {
                runs::count(tx, conversation, answer).await?;
            }
            let outcome = |_| Outcome::Failed(end, Some(why.clone()));
            let failed = CompactionEnd::Failed { why: why.clone() };
            let entry = NewEntry::default();
            ended = finish(tx, run.record(), reason, entry, failed, outcome).await?;
            Ok::<_, SessionError>(Step::Failed {
                error: TaskError {
                    message: why,
                    // A run that waits for the summary ends as this one does.
                    detail: Some(json!(end)),
                },
                result: None,
            })
        })
        .await?;
        self.report(conversation, ended);
        Ok(())
    }

    fn report(&self, conversation: ConversationId, ended: Ended) {
        let Ended { run, started } = ended;
        self.0.report_run(conversation, run, started);
    }
}

/// What a commit did beside ending a compaction.
#[derive(Default)]
struct Ended {
    run: Option<RunReport>,
    started: bool,
}

/// Leaves an entry that says how the compaction ended. One that someone asked for is all that its
/// run does, so the run ends too.
async fn finish(
    tx: &mut Tx<'_>,
    task: &TaskRecord,
    reason: CompactionReason,
    entry: NewEntry,
    end: CompactionEnd,
    outcome: impl FnOnce(EntryId) -> Outcome,
) -> Result<Ended, SessionError> {
    let conversation = task.conversation_id;
    let note = Note::Compaction {
        task: task.id,
        report: CompactionReport { reason, end },
    };
    let entry = NewEntry {
        kind: "compaction".into(),
        data: Some(note.json()),
        ..entry
    };
    let entry = tx.append_entry(conversation, entry).await?;
    let live = tx.doc(conversation, Live::default).await?;
    live.compaction = None;
    live.attempt = None;
    if reason != CompactionReason::Manual {
        return Ok(Ended::default());
    }
    Ok(Ended {
        run: runs::end(tx, conversation, outcome(entry)).await?,
        started: runs::start_next(tx, conversation).await?,
    })
}

fn question(before: &[Message], instructions: Option<&str>, timestamp: u64) -> Vec<Message> {
    let role = SystemMessage {
        sections: IndexMap::from([("role".into(), Some(ROLE.into()))]),
        timestamp,
        ..SystemMessage::default()
    };
    let transcript = transcript(before);
    let mut text = format!("<conversation>\n{transcript}\n</conversation>\n\n{TASK}");
    if let Some(instructions) = instructions {
        text += &format!("\n\nAdditional focus: {instructions}");
    }
    let content = vec![Part::text(text)];
    vec![
        Message::System(role),
        Message::User(UserMessage { content, timestamp }),
    ]
}

/// The messages as a text, so that the model reads the conversation and does not go on with it. The
/// thinking is not in it, because the model cannot always see that of earlier answers.
fn transcript(messages: &[Message]) -> String {
    let mut lines = Vec::new();
    let mut add = |who: &str, what: String| {
        if !what.is_empty() {
            lines.push(format!("[{who}]: {what}"));
        }
    };
    for message in messages {
        match message {
            Message::System(_) => {}
            Message::User(user) => add("User", texts(&user.content)),
            Message::Assistant(answer) => {
                add("Assistant", answer.text());
                let calls: Vec<String> = answer.tool_calls().map(written).collect();
                add("Assistant tool calls", calls.join("; "));
            }
            Message::ToolResult(result) => add("Tool result", start_of(texts(&result.content))),
        }
    }
    lines.join("\n\n")
}

fn written(call: &ToolCall) -> String {
    let arguments = call.arguments.iter();
    let arguments: Vec<String> = arguments
        .map(|(name, value)| format!("{name}={value}"))
        .collect();
    format!("{}({})", call.name, arguments.join(", "))
}

fn texts(parts: &[Part]) -> String {
    let texts = parts.iter().filter_map(|part| match part {
        Part::Text { text } => Some(text.as_str()),
        Part::Image { .. } => None,
    });
    texts.collect::<Vec<_>>().join("\n")
}

fn start_of(mut text: String) -> String {
    if let Some((end, _)) = text.char_indices().nth(RESULT) {
        let more = text[end..].chars().count();
        text.truncate(end);
        text += &format!("\n\n[... {more} more characters truncated]");
    }
    text
}

fn summary(answer: &AssistantMessage) -> Result<String, CallError> {
    let text = answer.text().trim().to_owned();
    match answer.stop_reason {
        StopReason::Stop if !text.is_empty() => Ok(text),
        StopReason::Length => Err(CallError::lasting("The summary was cut short.")),
        _ => Err(CallError::lasting("The model wrote no summary.")),
    }
}
