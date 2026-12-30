use std::rc::Rc;

use attnx_kernel::{
    ConversationId, EntryId, Head, NewEntry, Run, SessionError, Step, Task, TaskError, TaskId,
    TaskRecord, Tx,
};
use attnx_models::{
    Message, Part, Remedy, Request, Setup, SystemMessage, ToolCall, Usage, UserMessage,
};
use attnx_telemetry::{Event, Resumed, RunEnd};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::ahead;
use crate::beside::{self, Said};
use crate::context::Context;
use crate::documents::{
    Attempt, CompactionEnd, CompactionReason, CompactionReport, Live, LiveCompaction, Note, Retry,
    RunReport, Settings,
};
use crate::generation;
use crate::host::Host;
use crate::runs::{self, Cause, Outcome, Spent};
use crate::tool;

/// How many characters of a tool's result the summary is made from. pi-durable takes as many.
const RESULT: usize = 2000;

const ROLE: &str = "\
You are a context summarization assistant. Your task is to read a conversation between a user and an \
AI assistant, then produce a structured summary following the exact format specified.

Do NOT continue the conversation. Do NOT respond to any questions in the conversation. ONLY output \
the structured summary.";

/// OpenCode's words. The second text differs from its original in one line, which names only the tag
/// that a summary has here.
const FIRST: &str = include_str!("compaction/first.txt");
const UPDATE: &str = include_str!("compaction/update.txt");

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
    /// The model gets the older part as a text, because its provider finds the conversation too long.
    #[serde(default)]
    transcript: bool,
}

type Ran = Result<(), TaskError>;

impl Task for Compaction {
    const KIND: &'static str = "compaction";
    const VERSION: u32 = 1;
    type Input = CompactionInput;
    type Checkpoint = At;
    type Output = ();

    fn start(input: &CompactionInput) -> At {
        At {
            attempt: 1,
            transcript: input.reason == CompactionReason::Overflow,
        }
    }

    async fn run(&self, run: &Run<Self>, at: At) -> Ran {
        let (session, conversation) = (run.session(), run.conversation());
        if run.record().restarts.is_some() {
            self.0.telemetry.emit(|| Event::Resumed {
                conversation,
                what: Resumed::ModelCall,
            });
        }
        let settings = session.snapshot::<Settings>(conversation).await?;
        let settings = settings.unwrap_or_default();
        let model = match self.0.model(&settings) {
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
            let attempt = Attempt::number(at.attempt);
            tx.doc(conversation, Live::default).await?.attempt = Some(attempt);
            Ok::<_, SessionError>(Step::Go(at.clone()))
        })
        .await?;
        let task = task(&context);
        let focus = run.input().instructions.as_deref();
        let focus = focus.map(|focus| format!("Additional focus: {focus}"));
        let mut request = if at.transcript {
            Request {
                model: model.1.model.clone(),
                effort: settings.effort.clone(),
                messages: question(&cut.before, task, focus, session.now()),
                session: settings.cache_key.clone(),
                cache: false,
            }
        } else {
            let question = [Some(task.into()), Some(beside::NO_TOOLS.into()), focus];
            let question = question.into_iter().flatten().map(Part::text).collect();
            let messages = context.messages();
            beside::request(
                &self.0,
                session,
                conversation,
                &settings,
                model.1,
                messages,
                question,
            )
            .await?
        };
        let said = beside::answer(
            &self.0,
            session,
            conversation,
            model,
            &mut request,
            at.attempt,
        );
        let Said { answer, spent } = said.await;
        let error = match answer {
            Ok(summary) => {
                let setup = self.0.setup_for(session, conversation, &settings).await?;
                let reason = run.input().reason;
                let summary = Written {
                    context: &context,
                    text: &summary,
                    kept: cut.kept,
                };
                let mut ended = Ended::default();
                run.commit(async |tx| {
                    runs::count(tx, conversation, &spent).await?;
                    let entry = place(tx, &self.0, conversation, run.id(), reason, summary, &setup);
                    let entry = entry.await?;
                    ended = finish(tx, conversation, reason, Outcome::Compacted(entry)).await?;
                    Ok::<_, SessionError>(Step::Done(()))
                })
                .await?;
                self.report(conversation, ended);
                return Ok(());
            }
            Err(error) => error,
        };
        if error.remedy == Remedy::Shorten && !at.transcript {
            run.commit(async |tx| {
                runs::count(tx, conversation, &spent).await?;
                Ok::<_, SessionError>(Step::Go(At {
                    attempt: 1,
                    transcript: true,
                }))
            })
            .await?;
            return Ok(());
        }
        match generation::wait(at.attempt, error.remedy) {
            Some(wait) => self.retry(run, at, wait, error.message, &spent).await,
            None => {
                let end = generation::end(error.remedy, session.now());
                self.fail(run, end, error.message, Some(spent)).await
            }
        }
    }

    async fn abort(&self, run: &Run<Self>, _: At) -> Ran {
        let reason = run.input().reason;
        let mut ended = Ended::default();
        run.commit(async |tx| {
            let outcome = Outcome::Failed(Cause::Run(RunEnd::Aborted), None);
            let end = CompactionEnd::Aborted;
            ended = give_up(tx, run.record(), reason, end, outcome).await?;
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
        let outcome = Outcome::Failed(Cause::Run(RunEnd::Faulted), Some(why));
        let ended = give_up(tx, task, input.reason, end, outcome).await?;
        self.report(task.conversation_id, ended);
        Ok(())
    }
}

impl Compaction {
    /// Sleeps, and then makes the next attempt.
    async fn retry(&self, run: &Run<Self>, at: At, wait: u64, error: String, spent: &Spent) -> Ran {
        let conversation = run.conversation();
        run.commit(async |tx| {
            runs::count(tx, conversation, spent).await?;
            let from = tx.now();
            let until = from + wait;
            let retry = Retry {
                from,
                at: until,
                error,
            };
            tx.doc(conversation, Live::default).await?.attempt = Some(Attempt {
                retry: Some(retry),
                ..Attempt::number(at.attempt)
            });
            Ok::<_, SessionError>(Step::Sleep {
                then: At {
                    attempt: at.attempt + 1,
                    ..at
                },
                until: Some(until),
                signals: Vec::new(),
            })
        })
        .await?;
        Ok(())
    }

    /// Leaves the conversation as it is.
    async fn fail(&self, run: &Run<Self>, end: Cause, why: String, spent: Option<Spent>) -> Ran {
        let (conversation, reason) = (run.conversation(), run.input().reason);
        let mut ended = Ended::default();
        run.commit(async |tx| {
            if let Some(spent) = &spent {
                runs::count(tx, conversation, spent).await?;
            }
            let outcome = Outcome::Failed(end, Some(why.clone()));
            let failed = CompactionEnd::Failed { why: why.clone() };
            ended = give_up(tx, run.record(), reason, failed, outcome).await?;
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

/// A summary of a conversation, and the first entry that stays after it.
#[derive(Clone, Copy)]
pub(crate) struct Written<'a> {
    pub context: &'a Context,
    pub text: &'a str,
    pub kept: EntryId,
}

/// Puts a summary in the place of all before the entry that it names. This is the one place where
/// that happens, whoever had it written.
///
/// The calls that go on in the background follow the summary as they are now, whatever it says of
/// them: it can be older, and a model that has only its words does not find them again.
pub(crate) async fn place(
    tx: &mut Tx<'_>,
    host: &Host,
    conversation: ConversationId,
    task: TaskId,
    reason: CompactionReason,
    summary: Written<'_>,
    setup: &Setup,
) -> Result<EntryId, SessionError> {
    let Written {
        context,
        text,
        kept,
    } = summary;
    let mut text = format!(
        "The conversation history before this point was compacted into the following \
         summary:\n\n<summary>\n{text}\n</summary>"
    );
    if let Some(running) = tool::recall(tx, host, conversation).await? {
        text += &format!("\n\n{running}");
    }
    if let Some(kept) = tool::recall_store(tx, conversation).await? {
        text += &format!("\n\n{kept}");
    }
    let message = Message::User(UserMessage {
        content: vec![Part::text(text)],
        timestamp: tx.now(),
    });
    let before = context.tokens();
    let after = context.tokens_after(&message, kept, setup);
    let live = tx.doc(conversation, Live::default).await?;
    if let Some(run) = &mut live.run {
        run.context = Usage {
            input: after,
            ..Usage::default()
        };
    }
    ahead::forget(tx, conversation).await?;
    let entry = NewEntry {
        model: Some(vec![json!(message)]),
        head: Some(Head::At(kept)),
        ..NewEntry::default()
    };
    let end = CompactionEnd::Compacted { before, after };
    leave(tx, conversation, task, reason, entry, end).await
}

/// Leaves an entry that says how the compaction ended.
pub(crate) async fn leave(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    task: TaskId,
    reason: CompactionReason,
    entry: NewEntry,
    end: CompactionEnd,
) -> Result<EntryId, SessionError> {
    let report = CompactionReport { reason, end };
    let note = Note::Compaction { task, report };
    let entry = NewEntry {
        kind: "compaction".into(),
        data: Some(note.json()),
        ..entry
    };
    let entry = tx.append_entry(conversation, entry).await?;
    let live = tx.doc(conversation, Live::default).await?;
    live.compaction = None;
    live.attempt = None;
    Ok(entry)
}

/// Ends a compaction that the run no longer waits for, if there is one, so that nobody sees it go on for
/// ever. The run was stopped, or its model has room again.
pub(crate) async fn end_shown(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<(), SessionError> {
    let shown = tx.doc(conversation, Live::default).await?.compaction;
    if let Some(LiveCompaction { task, reason }) = shown {
        let (entry, end) = (NewEntry::default(), CompactionEnd::Aborted);
        leave(tx, conversation, task, reason, entry, end).await?;
    }
    Ok(())
}

/// Leaves an entry for a compaction without a summary, and ends as `finish` does.
async fn give_up(
    tx: &mut Tx<'_>,
    task: &TaskRecord,
    reason: CompactionReason,
    end: CompactionEnd,
    outcome: Outcome,
) -> Result<Ended, SessionError> {
    let (id, conversation) = (task.id, task.conversation_id);
    leave(tx, conversation, id, reason, NewEntry::default(), end).await?;
    finish(tx, conversation, reason, outcome).await
}

/// A compaction that someone asked for is all that its run does, so the run ends with it.
async fn finish(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    reason: CompactionReason,
    outcome: Outcome,
) -> Result<Ended, SessionError> {
    if reason != CompactionReason::Manual {
        return Ok(Ended::default());
    }
    Ok(Ended {
        run: runs::end(tx, conversation, outcome).await?,
        started: runs::start_next(tx, conversation).await?,
    })
}

/// What the model is asked to write.
pub(crate) fn task(context: &Context) -> &'static str {
    let task = if context.summary.is_some() {
        UPDATE
    } else {
        FIRST
    };
    task.trim_end()
}

fn question(before: &[Message], task: &str, focus: Option<String>, timestamp: u64) -> Vec<Message> {
    let role = SystemMessage {
        sections: IndexMap::from([("role".into(), Some(ROLE.into()))]),
        timestamp,
        ..SystemMessage::default()
    };
    let transcript = format!("<conversation>\n{}\n</conversation>", transcript(before));
    let text = [Some(transcript), Some(task.into()), focus];
    let text: Vec<String> = text.into_iter().flatten().collect();
    let content = vec![Part::text(text.join("\n\n"))];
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
