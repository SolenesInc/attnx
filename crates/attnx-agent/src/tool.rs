use std::pin::pin;
use std::rc::Rc;

use attnx_kernel::{
    ConversationId, EntryId, NewEntry, Run, Session, SessionError, Signal, Signalled, Step, Task,
    TaskError, TaskId, TaskOutcome, TaskRecord, TaskState, Tx,
};
use attnx_models::{Growing, Message, Part, ToolCall, ToolResultMessage, ToolSpec};
use attnx_telemetry::{Event, Resumed, ToolCallEnd};
use futures::future::{Either, LocalBoxFuture, select};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::calls::{Calls, stop_calls_of};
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
    pub(crate) run: &'a Run<ToolTask>,
    pub(crate) asked: &'a ToolCall,
    host: &'a Host,
    cwd: Option<String>,
    output: Growing<Tail>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolOutput {
    /// What the tool found. A program that calls the tool works with it, so it holds nothing else.
    pub content: Vec<Part>,
    /// What the model must know about the content, such as that a part of it is missing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
    /// For people and programs. The model does not see it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
    #[serde(default)]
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

    pub fn note(mut self, note: impl Into<String>) -> Self {
        self.notes.push(note.into());
        self
    }

    /// The result of a call as the model sees it.
    pub fn into_parts(self) -> Vec<Part> {
        let mut parts = self.content;
        if !self.notes.is_empty() {
            parts.push(Part::text(self.notes.join("\n")));
        }
        if parts.is_empty() {
            parts.push(Part::text("The call put nothing out."));
        }
        parts
    }
}

impl From<SessionError> for ToolError {
    fn from(error: SessionError) -> Self {
        ToolError::Failed(error.to_string())
    }
}

impl<'a> Call<'a> {
    /// The other tools of the agent.
    pub fn tools(&self) -> impl Iterator<Item = &ToolSpec> {
        let specs = self.host.tools.values().map(|(spec, _)| spec);
        specs.filter(|spec| spec.name != self.asked.name)
    }

    /// The calls that the tool makes itself, which it can do in one place only.
    pub async fn calls(&'a self) -> Result<Calls<'a>, ToolError> {
        let tool = self.host.tool_named(&self.asked.name);
        if !tool.is_some_and(|tool| tool.can_repeat()) {
            let why = "a tool that cannot repeat makes no calls";
            return Err(ToolError::Failed(why.into()));
        }
        Ok(Calls::of(self).await?)
    }

    /// Tells the call from every other one of the session.
    pub fn number(&self) -> u64 {
        self.run.id().0
    }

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
        let mut output = self.output_now();
        output.cut();
        output
    }

    pub(crate) fn output_now(&self) -> Tail {
        self.output.now().clone()
    }
}

pub(crate) struct ToolTask(pub Rc<Host>);

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum ToolInput {
    /// The model made the call, in the answer that this entry holds.
    Answered { answer: EntryId, call: String },
    /// Another call made it.
    Nested {
        /// The ID of that call.
        by: String,
        call: ToolCall,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub(crate) enum At {
    Call,
    /// A person decides whether the tool runs.
    Decide,
    /// The tool runs. A task that starts here was cut off.
    Execute {
        /// How many calls it has made itself. A tool that gets further each time is not given up,
        /// however often it is cut off.
        #[serde(default)]
        calls: usize,
    },
    /// All calls that the tool made sleep, and so does it.
    Rest {
        calls: usize,
    },
}

/// A call that another call made.
#[derive(Clone, Debug, PartialEq)]
pub struct NestedCall {
    /// The ID of the call that made it.
    pub by: String,
    pub call: ToolCall,
    /// What it found. None until it has ended.
    pub found: Option<Found>,
}

/// The end of a call, and what it found.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Found {
    pub end: ToolCallEnd,
    #[serde(flatten)]
    pub output: ToolOutput,
}

impl NestedCall {
    pub(crate) async fn read(session: &Session, task: TaskId) -> Result<Self, SessionError> {
        let record = session.read(move |records| records.task(task)).await?;
        let missing = || SessionError::Rejected(format!("task {task} is no nested call"));
        let record = record.ok_or_else(missing)?;
        let Ok(ToolInput::Nested { by, call }) = serde_json::from_value(record.input) else {
            return Err(missing());
        };
        let (TaskState::Completing { outcome } | TaskState::Terminal { outcome }) = record.state
        else {
            let found = None;
            return Ok(NestedCall { by, call, found });
        };
        let found = match outcome {
            TaskOutcome::Completed { result } => Ok(result),
            TaskOutcome::Failed { error, result } => result.ok_or(error.message),
            TaskOutcome::Aborted { result, .. } => result.ok_or_else(|| "it was aborted".into()),
            TaskOutcome::Faulted { error } => Err(error.message),
            TaskOutcome::Orphaned { reason } => Err(reason),
        };
        let found = found
            .and_then(|found| serde_json::from_value(found).map_err(|error| error.to_string()));
        let found = found.unwrap_or_else(|why| Found {
            end: ToolCallEnd::Failed,
            output: faulted(&call, &why),
        });
        let found = Some(found);
        Ok(NestedCall { by, call, found })
    }
}

impl Task for ToolTask {
    const KIND: &'static str = "tool";
    const VERSION: u32 = 1;
    type Input = ToolInput;
    type Checkpoint = At;
    /// What a nested call found. The result of any other one is an entry.
    type Output = Option<Found>;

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
                enter(run, SlotStatus::Running, Step::Go(At::Execute { calls: 0 })).await?;
                self.execute(run, &asked, &**tool).await
            }
            (At::Decide, tool) => match (run.signal(Decision::KEY).await?, tool) {
                (Some(Signalled::Value(Decision::Allow)), Some(tool)) => {
                    enter(run, SlotStatus::Running, Step::Go(At::Execute { calls: 0 })).await?;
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
            (At::Execute { .. }, _) => {
                self.0.telemetry.emit(|| Event::Resumed {
                    conversation: run.conversation(),
                    what: Resumed::ToolCall,
                });
                self.go_on(run, &asked).await
            }
            (At::Rest { calls }, _) => {
                enter(run, SlotStatus::Running, Step::Go(At::Execute { calls })).await?;
                self.go_on(run, &asked).await
            }
        }
    }

    async fn abort(&self, run: &Run<Self>, at: At) -> Result<(), TaskError> {
        let asked = asked(run).await?;
        let end = ToolCallEnd::Aborted;
        match at {
            At::Execute { .. } | At::Rest { .. } => self.cut_off(run, &asked, end).await,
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
        let asked = match &input {
            ToolInput::Answered { answer, call } => call_in(tx.entry(*answer).await?, call),
            ToolInput::Nested { call, .. } => Some(call.clone()),
        };
        let Some(asked) = asked else {
            return Ok(());
        };
        let output = faulted(&asked, &error.message);
        self.report(
            task.conversation_id,
            &asked,
            &output,
            ToolCallEnd::Failed,
            0,
        );
        store(tx, task, &input, &asked, output, ToolCallEnd::Failed).await?;
        Ok(())
    }
}

impl ToolTask {
    async fn unavailable(&self, run: &Run<Self>, asked: &ToolCall) -> Result<(), TaskError> {
        let output = failure(format!("There is no tool {}.", asked.name));
        self.settle(run, asked, output, ToolCallEnd::Unavailable, 0)
            .await
    }

    /// Runs a tool again that had begun, when it can repeat.
    async fn go_on(&self, run: &Run<Self>, asked: &ToolCall) -> Result<(), TaskError> {
        match self.0.tool_named(&asked.name) {
            Some(tool) if tool.can_repeat() => self.execute(run, asked, &**tool).await,
            _ => {
                stop_calls_of(run).await?;
                self.cut_off(run, asked, ToolCallEnd::Interrupted).await
            }
        }
    }

    async fn execute(
        &self,
        run: &Run<Self>,
        asked: &ToolCall,
        tool: &dyn Tool,
    ) -> Result<(), TaskError> {
        let began = run.session().now();
        let settings = run.session().snapshot::<Settings>(run.conversation());
        let call = Call {
            run,
            asked,
            host: &self.0,
            cwd: settings.await?.and_then(|settings| settings.cwd),
            output: Growing::default(),
        };
        let work = tool.run(&call);
        let show = |live: &mut Live| {
            if let Some(slot) = live.slot(run.id()) {
                slot.output = Some(call.output.now().clone());
            }
        };
        let work = show_while(run, work, || call.output.changed(), show);
        let task = [run.id()];
        let sleeps = run.session().wait_until_at_rest(&task);
        let ran = match select(pin!(work), pin!(sleeps)).await {
            Either::Left((ran, _)) => ran?,
            Either::Right((slept, _)) => return Ok(slept?),
        };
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
        let text = Some(output.text()).filter(|text| !text.is_empty());
        let result = ToolOutput {
            content: text.map(Part::text).into_iter().collect(),
            notes: output.missing().into_iter().chain([note]).collect(),
            details: None,
            is_error: true,
        };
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
            let result = store(tx, run.record(), run.input(), asked, stored, end).await?;
            Ok::<_, SessionError>(match end {
                ToolCallEnd::Aborted => Step::Aborted {
                    reason: None,
                    result: Some(result),
                },
                _ => Step::Done(result),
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
            output_bytes: output.clone().into_parts().iter().map(size).sum(),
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
        ..ToolOutput::default().note(why)
    }
}

fn faulted(asked: &ToolCall, why: &str) -> ToolOutput {
    failure(format!("attnx failed to run {}: {why}", asked.name))
}

fn size(part: &Part) -> usize {
    match part {
        Part::Text { text } => text.len(),
        Part::Image { data, .. } => data.len(),
    }
}

/// What the model or another call asked for.
async fn asked(run: &Run<ToolTask>) -> Result<ToolCall, SessionError> {
    let (id, call) = match run.input() {
        ToolInput::Answered { answer, call } => (*answer, call),
        ToolInput::Nested { call, .. } => return Ok(call.clone()),
    };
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

/// Stores what the call found, and returns it when it must stay with the task.
async fn store(
    tx: &mut Tx<'_>,
    task: &TaskRecord,
    input: &ToolInput,
    asked: &ToolCall,
    output: ToolOutput,
    end: ToolCallEnd,
) -> Result<Option<Found>, SessionError> {
    let conversation = task.conversation_id;
    let live = tx.existing_doc::<Live>(conversation).await?;
    let generation = live.and_then(|live| live.run.as_ref()).map(|run| run.task);
    if let ToolInput::Nested { .. } = input {
        let task = task.id;
        let note = generation.map(|generation| Note::Nested { generation, task });
        let entry = NewEntry {
            kind: "nested-call".into(),
            data: note.map(|note| note.json()),
            ..NewEntry::default()
        };
        tx.append_entry(conversation, entry).await?;
        let live = tx.doc(conversation, Live::default).await?;
        live.tools.retain(|slot| slot.task != task);
        return Ok(Some(Found { end, output }));
    }
    let message = Message::ToolResult(ToolResultMessage {
        tool_call_id: asked.id.clone(),
        tool_name: asked.name.clone(),
        details: output.details.clone(),
        is_error: output.is_error,
        content: output.into_parts(),
        timestamp: tx.now(),
    });
    let note = generation.map(|generation| Note::Result { generation, end });
    let entry = runs::append(tx, conversation, "tool-result", &message, note).await?;
    let live = tx.doc(conversation, Live::default).await?;
    if let Some(slot) = live.slot(task.id) {
        slot.status = SlotStatus::Done;
        slot.output = None;
        slot.entry = Some(entry);
    }
    Ok(None)
}
