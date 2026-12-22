use std::rc::Rc;

use attnx_kernel::{
    ConversationId, EntryId, Run, SessionError, Signal, Signalled, Step, Task, TaskError,
    TaskRecord, Tx,
};
use attnx_models::{Growing, Message, Part, ToolCall, ToolResultMessage, ToolSpec};
use attnx_telemetry::{Event, Resumed, ToolCallEnd};
use futures::future::LocalBoxFuture;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::documents::{Decision, Live, Note, Settings, SlotStatus};
use crate::host::Host;
use crate::progress::show_while;
use crate::runs;
use crate::tail::Tail;

/// Something that a model can do.
pub trait Tool {
    fn spec(&self) -> ToolSpec;

    /// Whether a call that a crash cut off can run again from its start. When not, the model hears
    /// that the call was interrupted, and decides itself.
    fn can_repeat(&self) -> bool {
        false
    }

    /// Dropping the future aborts the call. What the call started must end then, and also when the
    /// process of the host ends.
    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>>;
}

impl<T: Tool + ?Sized> Tool for Rc<T> {
    fn spec(&self) -> ToolSpec {
        (**self).spec()
    }

    fn can_repeat(&self) -> bool {
        (**self).can_repeat()
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        (**self).run(call)
    }
}

/// One call of a tool.
pub struct Call<'a> {
    run: &'a Run<ToolTask>,
    asked: &'a ToolCall,
    cwd: Option<String>,
    output: Growing<Tail>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ToolOutput {
    pub content: Vec<Part>,
    /// For people and programs. The model does not see it.
    pub details: Option<Value>,
    pub is_error: bool,
}

/// Why a tool has no result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolError {
    /// The arguments are not what the tool asks for.
    Arguments(String),
    Failed(String),
}

impl ToolOutput {
    pub fn text(text: impl Into<String>) -> Self {
        ToolOutput {
            content: vec![Part::text(text)],
            ..ToolOutput::default()
        }
    }
}

impl From<SessionError> for ToolError {
    fn from(error: SessionError) -> Self {
        ToolError::Failed(error.to_string())
    }
}

impl Call<'_> {
    pub fn arguments<T: DeserializeOwned>(&self) -> Result<T, ToolError> {
        let arguments = Value::Object(self.asked.arguments.clone());
        serde_json::from_value(arguments).map_err(|error| ToolError::Arguments(error.to_string()))
    }

    /// The folder that relative paths start from.
    pub fn cwd(&self) -> Option<&str> {
        self.cwd.as_deref()
    }

    pub async fn sleep(&self, milliseconds: u64) {
        let session = self.run.session();
        session.sleep_until(session.now() + milliseconds).await
    }

    /// Adds to the output that people see while the tool runs, and that the model sees when the
    /// call is cut off.
    pub fn put_out(&self, more: &str) {
        self.output.change(|output| output.push(more));
    }

    /// The end of all that was put out, within the limits.
    pub fn output(&self) -> Tail {
        let mut output = self.output.now().clone();
        output.cut();
        output
    }
}

pub(crate) struct ToolTask(pub Rc<Host>);

#[derive(Serialize, Deserialize)]
pub(crate) struct ToolInput {
    /// The entry of the answer that made the call.
    pub answer: EntryId,
    pub call: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub(crate) enum At {
    Call,
    /// A person decides whether the tool runs.
    Decide,
    /// The tool runs. A task that starts here was cut off.
    Execute,
}

impl Task for ToolTask {
    const KIND: &'static str = "tool";
    const VERSION: u32 = 1;
    type Input = ToolInput;
    type Checkpoint = At;
    type Output = ();

    fn start(_: &ToolInput) -> At {
        At::Call
    }

    async fn run(&self, run: &Run<Self>, at: At) -> Result<(), TaskError> {
        let asked = asked(run).await?;
        let tool = self.0.tool_named(&asked.name);
        match (at, tool) {
            (At::Call, None) => self.unavailable(run, &asked).await,
            (At::Call, Some(tool)) => {
                if let Some(why) = &asked.arguments_error {
                    let end = ToolCallEnd::InvalidArguments;
                    return self.settle(run, &asked, failure(why), end, 0).await;
                }
                let settings = run.session().snapshot::<Settings>(run.conversation());
                let free = settings.await?.and_then(|settings| settings.free_tools);
                if free.is_some_and(|free| !free.contains(&asked.name)) {
                    let ask = Step::Sleep {
                        then: At::Decide,
                        until: None,
                        signals: vec![Decision::key(Decision::KEY)],
                    };
                    return enter(run, SlotStatus::Asking, ask).await;
                }
                enter(run, SlotStatus::Running, Step::Go(At::Execute)).await?;
                self.execute(run, &asked, &**tool).await
            }
            (At::Decide, tool) => match (run.signal(Decision::KEY).await?, tool) {
                (Some(Signalled::Value(Decision::Allow)), Some(tool)) => {
                    enter(run, SlotStatus::Running, Step::Go(At::Execute)).await?;
                    self.execute(run, &asked, &**tool).await
                }
                (Some(Signalled::Value(Decision::Refuse { words })), _) => {
                    let end = ToolCallEnd::Refused;
                    self.settle(run, &asked, failure(words), end, 0).await
                }
                (_, None) => self.unavailable(run, &asked).await,
                (None | Some(Signalled::Expired), _) => {
                    Err(TaskError::new("nobody decided whether the call runs"))
                }
            },
            (At::Execute, tool) => {
                self.0.telemetry.emit(|| Event::Resumed {
                    conversation: run.conversation(),
                    what: Resumed::ToolCall,
                });
                match tool {
                    Some(tool) if tool.can_repeat() => self.execute(run, &asked, &**tool).await,
                    _ => self.cut_off(run, &asked, ToolCallEnd::Interrupted).await,
                }
            }
        }
    }

    async fn abort(&self, run: &Run<Self>, at: At) -> Result<(), TaskError> {
        let asked = asked(run).await?;
        let end = ToolCallEnd::Aborted;
        match at {
            At::Execute => self.cut_off(run, &asked, end).await,
            At::Call | At::Decide => {
                let output = failure(format!("{} was aborted before it began.", asked.name));
                self.settle(run, &asked, output, end, 0).await
            }
        }
    }

    async fn faulted(
        &self,
        tx: &mut Tx<'_>,
        task: &TaskRecord,
        error: &TaskError,
    ) -> Result<(), SessionError> {
        let unreadable = |error: serde_json::Error| SessionError::Rejected(error.to_string());
        let input: ToolInput = serde_json::from_value(task.input.clone()).map_err(unreadable)?;
        let Some(asked) = call_in(tx.entry(input.answer).await?, &input.call) else {
            return Ok(());
        };
        let output = failure(format!(
            "attnx failed to run {}: {}",
            asked.name, error.message
        ));
        self.report(
            task.conversation_id,
            &asked,
            &output,
            ToolCallEnd::Failed,
            0,
        );
        append(tx, task, &asked, output, ToolCallEnd::Failed).await?;
        Ok(())
    }
}

impl ToolTask {
    async fn unavailable(&self, run: &Run<Self>, asked: &ToolCall) -> Result<(), TaskError> {
        let output = failure(format!("There is no tool {}.", asked.name));
        self.settle(run, asked, output, ToolCallEnd::Unavailable, 0)
            .await
    }

    async fn execute(
        &self,
        run: &Run<Self>,
        asked: &ToolCall,
        tool: &dyn Tool,
    ) -> Result<(), TaskError> {
        let began = run.session().now();
        let call = call(run, asked).await?;
        let work = tool.run(&call);
        let show = |live: &mut Live| {
            if let Some(slot) = live.slot(run.id()) {
                slot.output = Some(call.output.now().clone());
            }
        };
        let ran = show_while(run, work, || call.output.changed(), show).await?;
        let (output, end) = match ran {
            Ok(output) if output.is_error => (output, ToolCallEnd::Failed),
            Ok(output) => (output, ToolCallEnd::Done),
            Err(ToolError::Failed(why)) => (failure(why), ToolCallEnd::Failed),
            Err(ToolError::Arguments(why)) => (
                failure(format!("The arguments of {} are wrong: {why}", asked.name)),
                ToolCallEnd::InvalidArguments,
            ),
        };
        let milliseconds = run.session().now().saturating_sub(began);
        self.settle(run, asked, output, end, milliseconds).await
    }

    /// Ends a call that did not come to its end itself, with what it had put out.
    async fn cut_off(
        &self,
        run: &Run<Self>,
        asked: &ToolCall,
        end: ToolCallEnd,
    ) -> Result<(), TaskError> {
        let live = run.session().snapshot::<Live>(run.conversation()).await?;
        let output = live.and_then(|mut live| live.slot(run.id())?.output.take());
        let mut output = output.unwrap_or_default();
        output.cut();
        let name = &asked.name;
        let note = match end {
            ToolCallEnd::Aborted => {
                format!("{name} was aborted. It may have done a part of its work.")
            }
            _ => format!(
                "{name} was interrupted, because the process that ran it ended. It may have done \
                 a part of its work, or all of it, and it does not run again by itself."
            ),
        };
        let mut result = failure(note);
        let parts = [Some(output.text().into()), output.missing()];
        let parts = parts
            .into_iter()
            .flatten()
            .filter(|part: &String| !part.is_empty());
        result.content.splice(0..0, parts.map(Part::text));
        self.settle(run, asked, result, end, 0).await
    }

    async fn settle(
        &self,
        run: &Run<Self>,
        asked: &ToolCall,
        output: ToolOutput,
        end: ToolCallEnd,
        milliseconds: u64,
    ) -> Result<(), TaskError> {
        let stored = output.clone();
        run.commit(async |tx| {
            append(tx, run.record(), asked, stored, end).await?;
            Ok::<_, SessionError>(match end {
                ToolCallEnd::Aborted => Step::Aborted {
                    reason: None,
                    result: None,
                },
                _ => Step::Done(()),
            })
        })
        .await?;
        self.report(run.conversation(), asked, &output, end, milliseconds);
        Ok(())
    }

    fn report(
        &self,
        conversation: ConversationId,
        asked: &ToolCall,
        output: &ToolOutput,
        end: ToolCallEnd,
        milliseconds: u64,
    ) {
        self.0.telemetry.emit(|| Event::ToolCalled {
            conversation,
            tool: (self.0.tool_named(&asked.name)).map(|_| asked.name.clone()),
            end,
            milliseconds,
            output_bytes: output.content.iter().map(size).sum(),
        });
    }
}

/// Takes the next step, and shows what the call does now.
async fn enter(
    run: &Run<ToolTask>,
    status: SlotStatus,
    step: Step<ToolTask>,
) -> Result<(), TaskError> {
    run.commit(async |tx| {
        let live: &mut Live = tx.doc(run.conversation(), Live::default).await?;
        if let Some(slot) = live.slot(run.id()) {
            slot.status = status;
        }
        Ok::<_, SessionError>(step)
    })
    .await?;
    Ok(())
}

fn failure(why: impl Into<String>) -> ToolOutput {
    ToolOutput {
        is_error: true,
        ..ToolOutput::text(why)
    }
}

fn size(part: &Part) -> usize {
    match part {
        Part::Text { text } => text.len(),
        Part::Image { data, .. } => data.len(),
    }
}

async fn call<'a>(run: &'a Run<ToolTask>, asked: &'a ToolCall) -> Result<Call<'a>, SessionError> {
    let settings = run.session().snapshot::<Settings>(run.conversation());
    Ok(Call {
        run,
        asked,
        cwd: settings.await?.and_then(|settings| settings.cwd),
        output: Growing::default(),
    })
}

/// What the model asked for.
async fn asked(run: &Run<ToolTask>) -> Result<ToolCall, SessionError> {
    let ToolInput { answer, call } = run.input();
    let id = *answer;
    let entry = run.session().read(move |records| records.entry(id)).await?;
    let missing = || SessionError::Rejected(format!("entry {id} has no tool call {call}"));
    call_in(entry.map(|stored| stored.entry), call).ok_or_else(missing)
}

fn call_in(entry: Option<attnx_kernel::EntryRecord>, id: &str) -> Option<ToolCall> {
    let message = entry?.model?.into_iter().next()?;
    match serde_json::from_value(message).ok()? {
        Message::Assistant(answer) => answer.tool_calls().find(|call| call.id == id).cloned(),
        _ => None,
    }
}

async fn append(
    tx: &mut Tx<'_>,
    task: &TaskRecord,
    asked: &ToolCall,
    output: ToolOutput,
    end: ToolCallEnd,
) -> Result<EntryId, SessionError> {
    let message = Message::ToolResult(ToolResultMessage {
        tool_call_id: asked.id.clone(),
        tool_name: asked.name.clone(),
        content: output.content,
        details: output.details,
        is_error: output.is_error,
        timestamp: tx.now(),
    });
    let live = tx.existing_doc::<Live>(task.conversation_id).await?;
    let run = live.and_then(|live| live.run.as_ref());
    let note = run.map(|run| Note::Result {
        generation: run.task,
        end,
    });
    let conversation = task.conversation_id;
    let entry = runs::append(tx, conversation, "tool-result", &message, note).await?;
    let live = tx.doc(conversation, Live::default).await?;
    if let Some(slot) = live.slot(task.id) {
        slot.status = SlotStatus::Done;
        slot.output = None;
        slot.entry = Some(entry);
    }
    Ok(entry)
}
