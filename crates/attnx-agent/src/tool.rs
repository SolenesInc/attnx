use std::collections::BTreeMap;
use std::pin::pin;
use std::rc::Rc;

use attnx_kernel::{
    ConversationId, EntryId, NewEntry, Run, Session, SessionError, Signal, Signalled, Step, Task,
    TaskError, TaskId, TaskOutcome, TaskOwner, TaskRecord, TaskState, Tx,
};
use attnx_models::{Growing, Message, Part, ToolCall, ToolResultMessage, ToolSpec};
use attnx_telemetry::{Event, Resumed, ToolCallEnd};
use futures::FutureExt;
use futures::future::{Either, LocalBoxFuture, ready, select};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

use crate::agents::{self, AGENT_TOOL, AgentToolStep, CallActor};
use crate::calls::{Calls, stop_calls_of};
use crate::documents::{
    Ask, BackgroundCall, Decision, Live, LiveProgram, Note, ProgramState, Settings, SlotStatus,
    Store,
};
use crate::host::Host;
use crate::program::{self, ProgramLaunch, ProgramSignal};
use crate::progress::show_while;
use crate::reply::{self, REPLY_TOOL, ReplyDoc};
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

    /// Whether only the conversations whose `Settings::extra_tools` name the tool have it. For every
    /// other one there is no such tool.
    fn is_withheld(&self) -> bool {
        false
    }

    /// Dropping the future aborts the call. What the call started must end then, and also when the
    /// process of the host ends.
    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>>;

    /// Goes on in the background after a result of `run` with `ToolOutput::goes_on`, which is
    /// `with`. The conversation goes on meanwhile, and gets what this returns as a message. All that
    /// `run` promises holds here too.
    fn go_on<'a>(
        &'a self,
        _call: &'a Call<'a>,
        _with: &'a Value,
    ) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        let why = ToolError::Failed("this tool does nothing in the background".into());
        ready(Err(why)).boxed_local()
    }

    /// What the model has to know of a call that goes on in the background, when a summary takes the
    /// place of the call and its result. `with` is what `go_on` got.
    fn recall(&self, call: &ToolCall, _with: &Value) -> String {
        call.name.clone()
    }

    /// Extended tool specification used when `Host::with_movable_programs` is enabled.
    fn program_spec(&self) -> Option<ToolSpec> {
        None
    }

    /// Parses program launch options (`background`, `description`) when `Host::with_movable_programs`
    /// is enabled. Return `Ok(None)` for ordinary non-program tools.
    fn program_launch(&self, _call: &ToolCall) -> Result<Option<ProgramLaunch>, ToolError> {
        Ok(None)
    }
}

impl<T: Tool + ?Sized> Tool for Rc<T> {
    fn spec(&self) -> ToolSpec {
        (**self).spec()
    }

    fn can_repeat(&self) -> bool {
        (**self).can_repeat()
    }

    fn is_withheld(&self) -> bool {
        (**self).is_withheld()
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        (**self).run(call)
    }

    fn go_on<'a>(
        &'a self,
        call: &'a Call<'a>,
        with: &'a Value,
    ) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        (**self).go_on(call, with)
    }

    fn recall(&self, call: &ToolCall, with: &Value) -> String {
        (**self).recall(call, with)
    }

    fn program_spec(&self) -> Option<ToolSpec> {
        (**self).program_spec()
    }

    fn program_launch(&self, call: &ToolCall) -> Result<Option<ProgramLaunch>, ToolError> {
        (**self).program_launch(call)
    }
}

/// One call of a tool.
pub struct Call<'a> {
    pub(crate) run: &'a Run<ToolTask>,
    pub(crate) asked: &'a ToolCall,
    host: &'a Host,
    allowed_tools: Vec<ToolSpec>,
    cwd: Option<String>,
    actor: Option<CallActor>,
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
    /// Structured result returned to a calling program instead of plain text. When present, a
    /// structured program resolves with this value even if `is_error` is true (such as a command
    /// that ended with a non-zero exit code).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "some_value"
    )]
    pub program_value: Option<Value>,
    #[serde(default)]
    pub is_error: bool,
    /// The call has more to do in the background, where `Tool::go_on` gets this.
    #[serde(skip)]
    pub goes_on: Option<Value>,
    /// Per-key updates (`Some(value)` to set, `None` to delete) applied atomically to the
    /// conversation's kept-value store when the call finishes with `ToolCallEnd::Done`.
    #[serde(skip)]
    pub store_updates: BTreeMap<String, Option<Value>>,
    /// Frozen start baseline for each key in `store_updates` (`Some(value)` or `None` for absent),
    /// checked atomically against the live store before applying `store_updates`.
    #[serde(skip)]
    pub store_expected: Option<BTreeMap<String, Option<Value>>>,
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
    /// The other tools allowed in this conversation.
    pub fn tools(&self) -> impl Iterator<Item = &ToolSpec> {
        self.allowed_tools
            .iter()
            .filter(|spec| spec.name != self.asked.name && spec.name != REPLY_TOOL)
    }

    /// The calls that the tool makes itself, which it can do in one place only.
    pub async fn calls(&'a self) -> Result<Calls<'a>, ToolError> {
        let tool = self.host.tool_named(&self.asked.name);
        if !tool.is_some_and(|tool| tool.can_repeat()) {
            let why = "a tool that cannot repeat makes no calls";
            return Err(ToolError::Failed(why.into()));
        }
        if let ToolInput::Background { .. } = self.run.input() {
            let why = "a tool makes no calls in the background";
            return Err(ToolError::Failed(why.into()));
        }
        Ok(Calls::of(self).await?)
    }

    /// Stops the call with this number, which goes on in the background, and waits for its end. The
    /// model gets no message about it. False when it had ended, or there is no such call.
    pub async fn stop(&self, number: u64) -> Result<bool, ToolError> {
        let session = self.run.session();
        let live = session.snapshot::<Live>(self.run.conversation()).await?;
        let mut background = live.into_iter().flat_map(|live| live.background);
        let Some(call) = background.find(|call| call.id.0 == number) else {
            return Ok(false);
        };
        let stop = self.run.commit(async |tx| {
            let live = tx.doc(self.run.conversation(), Live::default).await?;
            if live.programs.iter().any(|p| p.task == call.task) {
                live.background.retain(|bg| bg.task != call.task);
            }
            tx.abort_task(call.task).await?;
            Ok::<_, SessionError>(Step::Stay)
        });
        stop.await?;
        let ended = session.wait_for_task(call.task).await?;
        Ok(matches!(ended, TaskOutcome::Aborted { .. }))
    }

    /// Tells the call from every other one of the session, also in the background.
    pub fn number(&self) -> u64 {
        self.run.id().0
    }

    /// Whether another call (such as code mode) made this one, rather than the model directly.
    pub fn is_nested(&self) -> bool {
        matches!(self.run.input(), ToolInput::Nested { .. })
    }

    /// Whether this call is running inside a movable whole-program host (`ToolInput::Program`).
    pub fn is_program(&self) -> bool {
        matches!(self.run.input(), ToolInput::Program { .. })
    }

    pub fn arguments<T: DeserializeOwned>(&self) -> Result<T, ToolError> {
        let arguments = Value::Object(self.asked.arguments.clone());
        serde_json::from_value(arguments).map_err(|error| ToolError::Arguments(error.to_string()))
    }

    /// The folder that relative paths start from.
    pub fn cwd(&self) -> Option<&str> {
        self.cwd.as_deref()
    }

    /// The bound attn actor identity of the calling conversation, when present.
    pub fn actor(&self) -> Option<&CallActor> {
        self.actor.as_ref()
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
    /// A whole program running under `TaskOwner::Background(conversation)`, either attached to its
    /// foreground launcher or detached in the background.
    Program {
        launcher: TaskId,
        generation: TaskId,
        call: ToolCall,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        settings: Settings,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        start_values: BTreeMap<String, Value>,
        #[serde(default)]
        structured: bool,
        #[serde(default)]
        background: bool,
    },
    /// The model made the call, in the answer that this entry holds.
    Answered {
        answer: EntryId,
        call: String,
        /// Whether this call was created by a release that delivers structured tool values to
        /// programs. Pre-existing tasks waiting in `At::Decide` omit it and stay in legacy mode.
        #[serde(default, skip_serializing_if = "is_false")]
        structured: bool,
    },
    /// Another call made it.
    Nested {
        /// The ID of that call.
        by: String,
        call: ToolCall,
        /// Frozen generation task ID when spawned by a `ToolInput::Program` host.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        generation: Option<TaskId>,
        /// Owning `ToolInput::Program` host task ID when spawned inside a movable program.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        program: Option<TaskId>,
        /// Zero-based journal index inside the owning program host.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        index: Option<usize>,
    },
    /// The call has its result, and goes on.
    Background { call: ToolCall, with: Value },
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Preserves an explicit `"programValue": null` as `Some(Value::Null)` instead of `None`.
fn some_value<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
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
    /// A waited `agent` call parked on its `Carrier` task.
    AwaitAgent {
        carrier: TaskId,
        #[serde(default)]
        has_schema: bool,
    },
    /// A detached `agent` spawn parked until external home identity binding settles.
    AwaitBind {
        root: ConversationId,
        agent: ConversationId,
        request: String,
        started: Value,
    },
    /// A foreground launcher parked on its `ToolInput::Program` host until completion or Move.
    AwaitProgram {
        host: TaskId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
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

/// Durable metadata of a `ToolInput::Program` task, readable even after the program finishes.
#[derive(Clone, Debug, PartialEq)]
pub struct ProgramTaskInfo {
    pub task: TaskId,
    pub conversation: ConversationId,
    pub generation: TaskId,
    pub call: ToolCall,
    pub description: Option<String>,
    pub background: bool,
    pub terminal: bool,
}

impl ProgramTaskInfo {
    pub(crate) async fn read(
        session: &Session,
        task: TaskId,
    ) -> Result<Option<Self>, SessionError> {
        let Some(record) = session.read(move |records| records.task(task)).await? else {
            return Ok(None);
        };
        let Ok(ToolInput::Program {
            generation,
            call,
            description,
            background,
            ..
        }) = serde_json::from_value::<ToolInput>(record.input)
        else {
            return Ok(None);
        };
        Ok(Some(ProgramTaskInfo {
            task: record.id,
            conversation: record.conversation_id,
            generation,
            call,
            description,
            background,
            terminal: matches!(record.state, TaskState::Terminal { .. }),
        }))
    }
}

impl NestedCall {
    pub(crate) async fn read(session: &Session, task: TaskId) -> Result<Self, SessionError> {
        let record = session.read(move |records| records.task(task)).await?;
        let missing = || SessionError::Rejected(format!("task {task} is no nested call"));
        let record = record.ok_or_else(missing)?;
        let Ok(ToolInput::Nested { by, call, .. }) = serde_json::from_value(record.input) else {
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
        match at {
            At::AwaitAgent {
                carrier,
                has_schema,
            } => {
                let output = agents::finish_await_agent(run, carrier, has_schema).await?;
                self.settle(run, &asked, output, ToolCallEnd::Done, 0).await
            }
            At::AwaitBind { started, .. } => match agents::finish_await_bind(run, started).await? {
                Ok(output) => self.settle(run, &asked, output, ToolCallEnd::Done, 0).await,
                Err(ToolError::Failed(why)) => {
                    self.settle(run, &asked, failure(why), ToolCallEnd::Failed, 0)
                        .await
                }
                Err(ToolError::Arguments(why)) => {
                    self.settle(run, &asked, failure(why), ToolCallEnd::InvalidArguments, 0)
                        .await
                }
            },
            At::AwaitProgram { host, description } => {
                match run.signal::<ProgramSignal>(ProgramSignal::KEY).await? {
                    Some(Signalled::Value(ProgramSignal::Moved { host })) => {
                        let receipt =
                            program::background_receipt(host, description.as_deref(), true);
                        self.settle(run, &asked, receipt, ToolCallEnd::Done, 0)
                            .await
                    }
                    Some(Signalled::Value(ProgramSignal::Finished { end, output })) => {
                        self.settle(run, &asked, *output, end, 0).await
                    }
                    None | Some(Signalled::Expired) => {
                        self.abort_foreground_host(run, host, &asked, ToolCallEnd::Failed)
                            .await
                    }
                }
            }
            At::Call => {
                if let Some(why) = &asked.arguments_error {
                    let end = ToolCallEnd::InvalidArguments;
                    return self.settle(run, &asked, failure(why), end, 0).await;
                }
                if asked.name == REPLY_TOOL {
                    return self.run_reply(run, &asked).await;
                }
                let allowed = agents::is_tool_allowed(
                    run.session(),
                    &self.0,
                    run.conversation(),
                    &asked.name,
                )
                .await?;
                let Some(tool) = self.0.tool_named(&asked.name).filter(|_| allowed) else {
                    return self.unavailable(run, &asked).await;
                };
                if self.0.movable_programs
                    && let ToolInput::Answered { structured, .. } = run.input()
                {
                    match tool.program_launch(&asked) {
                        Ok(Some(launch)) => {
                            return self.launch_program(run, &asked, launch, *structured).await;
                        }
                        Ok(None) => {}
                        Err(ToolError::Arguments(why)) => {
                            return self
                                .settle(
                                    run,
                                    &asked,
                                    failure(format!(
                                        "The arguments of {} are wrong: {why}",
                                        asked.name
                                    )),
                                    ToolCallEnd::InvalidArguments,
                                    0,
                                )
                                .await;
                        }
                        Err(ToolError::Failed(why)) => {
                            return self
                                .settle(run, &asked, failure(why), ToolCallEnd::Failed, 0)
                                .await;
                        }
                    }
                }
                let free = match run.input() {
                    ToolInput::Program { settings, .. } => settings.free_tools.clone(),
                    _ => run
                        .session()
                        .snapshot::<Settings>(run.conversation())
                        .await?
                        .and_then(|settings| settings.free_tools),
                };
                let is_decided = matches!(run.input(), ToolInput::Background { .. });
                if !is_decided && free.is_some_and(|free| !free.contains(&asked.name)) {
                    let ask = Step::Sleep {
                        then: At::Decide,
                        until: None,
                        signals: vec![Decision::key(Decision::KEY)],
                    };
                    return enter(run, SlotStatus::Asking, ask).await;
                }
                if asked.name == AGENT_TOOL {
                    return self.run_agent(run, &asked).await;
                }
                enter(run, SlotStatus::Running, Step::Go(At::Execute { calls: 0 })).await?;
                self.execute(run, &asked, &*tool).await
            }
            At::Decide => match run.signal(Decision::KEY).await? {
                Some(Signalled::Value(Decision::Allow)) => {
                    let allowed = agents::is_tool_allowed(
                        run.session(),
                        &self.0,
                        run.conversation(),
                        &asked.name,
                    )
                    .await?;
                    let Some(tool) = self.0.tool_named(&asked.name).filter(|_| allowed) else {
                        return self.unavailable(run, &asked).await;
                    };
                    if asked.name == AGENT_TOOL {
                        return self.run_agent(run, &asked).await;
                    }
                    enter(run, SlotStatus::Running, Step::Go(At::Execute { calls: 0 })).await?;
                    self.execute(run, &asked, &*tool).await
                }
                Some(Signalled::Value(Decision::Refuse { words })) => {
                    let end = ToolCallEnd::Refused;
                    self.settle(run, &asked, failure(words), end, 0).await
                }
                None | Some(Signalled::Expired) => {
                    Err(TaskError::new("nobody decided whether the call runs"))
                }
            },
            At::Execute { .. } => {
                self.0.telemetry.emit(|| Event::Resumed {
                    conversation: run.conversation(),
                    what: Resumed::ToolCall,
                });
                self.go_on(run, &asked).await
            }
            At::Rest { calls } => {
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
            At::AwaitProgram { host, description } => {
                match run.signal::<ProgramSignal>(ProgramSignal::KEY).await? {
                    Some(Signalled::Value(ProgramSignal::Moved { host })) => {
                        let receipt =
                            program::background_receipt(host, description.as_deref(), true);
                        self.settle(run, &asked, receipt, ToolCallEnd::Done, 0)
                            .await
                    }
                    Some(Signalled::Value(ProgramSignal::Finished { end, output })) => {
                        self.settle(run, &asked, *output, end, 0).await
                    }
                    _ => self.abort_foreground_host(run, host, &asked, end).await,
                }
            }
            At::AwaitAgent { .. } | At::AwaitBind { .. } => {
                let output = failure(format!("{} was aborted while waiting.", asked.name));
                self.settle(run, &asked, output, end, 0).await
            }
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
        // If a foreground launcher faults while attached to its program host, abort the foreground
        // host and its nested calls in the same commit.
        if matches!(input, ToolInput::Answered { .. })
            && let Some(live) = tx.existing_doc::<Live>(task.conversation_id).await?
        {
            let host = live
                .programs
                .iter()
                .find(|p| p.launcher == task.id && p.state == ProgramState::Foreground)
                .map(|p| p.task);
            if let Some(host) = host {
                let _ = tx.abort_task(host).await?;
            }
        }
        let asked = match &input {
            ToolInput::Answered { answer, call, .. } => call_in(tx.entry(*answer).await?, call),
            ToolInput::Program { call, .. }
            | ToolInput::Nested { call, .. }
            | ToolInput::Background { call, .. } => Some(call.clone()),
        };
        let Some(asked) = asked else {
            return Ok(());
        };
        let output = faulted(&asked, &error.message);
        let end = ToolCallEnd::Failed;
        let bytes = output_bytes(&input, &output);
        let stored = store(tx, task, &input, &asked, output, end).await?;
        self.report(task.conversation_id, &input, &asked, bytes, end, 0);
        let started = stored.started;
        self.0.report_run(task.conversation_id, None, started);
        Ok(())
    }
}

impl ToolTask {
    /// Launches a whole program as a `ToolInput::Program` task under `TaskOwner::Background`
    /// even when starting in foreground. Background starts register and settle atomically;
    /// foreground starts park the launcher on `ProgramSignal`.
    async fn launch_program(
        &self,
        run: &Run<Self>,
        asked: &ToolCall,
        launch: ProgramLaunch,
        structured: bool,
    ) -> Result<(), TaskError> {
        let conversation = run.conversation();
        let settings = runs::settings_for_turn(run.session(), conversation).await?;
        let description = program::normalize_description(launch.description.as_deref());
        let launcher = run.id();
        let began = run.session().now();
        let mut settled: Option<SettledTelemetry> = None;

        run.commit(async |tx| {
            let live_snapshot = tx.existing_doc::<Live>(conversation).await?.cloned();
            let generation = run
                .record()
                .owner
                .or_else(|| {
                    live_snapshot
                        .as_ref()
                        .and_then(|l| l.run.as_ref())
                        .map(|r| r.task)
                })
                .unwrap_or(launcher);
            let start_values = tx
                .existing_doc::<Store>(conversation)
                .await?
                .map(|s| s.values.clone())
                .unwrap_or_default();
            let input = ToolInput::Program {
                launcher,
                generation,
                call: asked.clone(),
                description: description.clone(),
                settings: settings.clone(),
                start_values,
                structured,
                background: launch.background,
            };
            let host = tx
                .create_task::<ToolTask>(TaskOwner::Background(conversation), input)
                .await?;
            let state = if launch.background {
                ProgramState::Background
            } else {
                ProgramState::Foreground
            };
            let start_entry = NewEntry {
                kind: "program-start".into(),
                data: Some(
                    Note::ProgramStart {
                        program: host,
                        generation,
                        call: asked.id.clone(),
                        name: asked.name.clone(),
                        description: description.clone(),
                        background: launch.background,
                    }
                    .json(),
                ),
                ..NewEntry::default()
            };
            tx.append_entry(conversation, start_entry).await?;
            let live = tx.doc(conversation, Live::default).await?;
            live.programs.push(LiveProgram {
                task: host,
                launcher,
                generation,
                call: asked.id.clone(),
                name: asked.name.clone(),
                description: description.clone(),
                state,
                status: SlotStatus::Pending,
                output: None,
                slots: Vec::new(),
            });
            if launch.background {
                live.background.push(BackgroundCall {
                    id: host,
                    generation,
                    call: asked.id.clone(),
                    name: asked.name.clone(),
                    task: host,
                });
                let receipt = program::background_receipt(host, description.as_deref(), false);
                let (step, tel) = settle_in_tx(tx, run, asked, Ok(receipt)).await?;
                settled = Some(tel);
                return Ok::<_, SessionError>(step);
            }
            if let Some(slot) = live.slot(launcher) {
                slot.status = SlotStatus::Running;
                slot.program = Some(host);
            }
            Ok(Step::Sleep {
                then: At::AwaitProgram { host, description },
                until: None,
                signals: vec![ProgramSignal::key(ProgramSignal::KEY)],
            })
        })
        .await?;

        if let Some(tel) = settled {
            let milliseconds = run.session().now().saturating_sub(began);
            self.report(
                conversation,
                run.input(),
                asked,
                tel.bytes,
                tel.end,
                milliseconds,
            );
            self.0.report_run(conversation, None, tel.started);
        }
        Ok(())
    }

    /// Aborts a still-foreground program host in the same commit as its launcher's abort/failure,
    /// settling the launcher with any partial output tail captured so far.
    async fn abort_foreground_host(
        &self,
        run: &Run<Self>,
        host: TaskId,
        asked: &ToolCall,
        end: ToolCallEnd,
    ) -> Result<(), TaskError> {
        let conversation = run.conversation();
        let mut bytes = 0usize;
        let mut started = false;
        run.commit(async |tx| {
            let mut tail: Option<Tail> = None;
            let mut should_abort_host = false;
            if let Some(live) = tx.existing_doc::<Live>(conversation).await? {
                if let Some(program) = live.programs.iter().find(|p| p.task == host)
                    && program.state == ProgramState::Foreground
                {
                    tail = program.output.clone();
                    should_abort_host = true;
                }
                if tail.is_none()
                    && let Some(slot) = live.tools.iter().find(|s| s.task == run.id())
                {
                    tail = slot.output.clone();
                }
            }
            if should_abort_host {
                let _ = tx.abort_task(host).await?;
            }
            let mut output = tail.unwrap_or_default();
            output.cut();
            let note = match end {
                ToolCallEnd::Aborted => {
                    format!(
                        "{} was aborted. It may have done a part of its work.",
                        asked.name
                    )
                }
                _ => format!("{} failed while waiting on its program host.", asked.name),
            };
            let text = Some(output.text()).filter(|text| !text.is_empty());
            let result_output = ToolOutput {
                content: text.map(Part::text).into_iter().collect(),
                notes: output.missing().into_iter().chain([note]).collect(),
                is_error: true,
                ..ToolOutput::default()
            };
            bytes = output_bytes(run.input(), &result_output);
            let stored = store(tx, run.record(), run.input(), asked, result_output, end).await?;
            started = stored.started;
            Ok::<_, SessionError>(match end {
                ToolCallEnd::Aborted => Step::Aborted {
                    reason: None,
                    result: Some(stored.result),
                },
                _ => Step::Done(stored.result),
            })
        })
        .await?;
        self.report(conversation, run.input(), asked, bytes, end, 0);
        self.0.report_run(conversation, None, started);
        Ok(())
    }

    async fn unavailable(&self, run: &Run<Self>, asked: &ToolCall) -> Result<(), TaskError> {
        let output = failure(format!("There is no tool {}.", asked.name));
        self.settle(run, asked, output, ToolCallEnd::Unavailable, 0)
            .await
    }

    async fn run_reply(&self, run: &Run<Self>, asked: &ToolCall) -> Result<(), TaskError> {
        let Some(reply_doc) = run
            .session()
            .snapshot::<ReplyDoc>(run.conversation())
            .await?
        else {
            return self.unavailable(run, asked).await;
        };
        match reply::validate_reply(&reply_doc.schema, &asked.arguments) {
            Ok(validated) => {
                let output = ToolOutput {
                    content: vec![Part::text("Replied.")],
                    details: Some(json!({ "reply": validated })),
                    ..ToolOutput::default()
                };
                self.settle(run, asked, output, ToolCallEnd::Done, 0).await
            }
            Err(why) => {
                self.settle(run, asked, failure(why), ToolCallEnd::InvalidArguments, 0)
                    .await
            }
        }
    }

    async fn run_agent(&self, run: &Run<Self>, asked: &ToolCall) -> Result<(), TaskError> {
        let began = run.session().now();
        match agents::run_tool(&self.0, run, asked).await? {
            AgentToolStep::Parked => Ok(()),
            AgentToolStep::Settled(settled) => {
                let milliseconds = run.session().now().saturating_sub(began);
                let (conversation, input) = (run.conversation(), run.input());
                self.report(
                    conversation,
                    input,
                    asked,
                    settled.bytes,
                    settled.end,
                    milliseconds,
                );
                self.0.report_run(conversation, None, settled.started);
                Ok(())
            }
            AgentToolStep::Immediate(ran) => {
                let (output, end) = tool_result_parts(asked, *ran);
                let milliseconds = run.session().now().saturating_sub(began);
                self.settle(run, asked, output, end, milliseconds).await
            }
        }
    }

    /// Runs a tool again that had begun, when it can repeat.
    async fn go_on(&self, run: &Run<Self>, asked: &ToolCall) -> Result<(), TaskError> {
        let allowed =
            agents::is_tool_allowed(run.session(), &self.0, run.conversation(), &asked.name)
                .await?;
        match self.0.tool_named(&asked.name).filter(|_| allowed) {
            Some(tool) if tool.can_repeat() => self.execute(run, asked, &*tool).await,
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
        let cwd = match run.input() {
            ToolInput::Program { settings, .. } => settings.cwd.clone(),
            _ => run
                .session()
                .snapshot::<Settings>(run.conversation())
                .await?
                .and_then(|settings| settings.cwd),
        };
        let allowed_tools =
            agents::effective_tools_for_session(run.session(), &self.0, run.conversation()).await?;
        let actor = agents::actor_for_session(run.session(), run.conversation()).await?;
        let call = Call {
            run,
            asked,
            host: &self.0,
            allowed_tools,
            cwd,
            actor,
            output: Growing::default(),
        };
        let work = match run.input() {
            ToolInput::Background { with, .. } => tool.go_on(&call, with),
            _ => tool.run(&call),
        };
        let is_program = matches!(run.input(), ToolInput::Program { .. });
        let show = |live: &mut Live| {
            let tail = call.output.now().clone();
            if is_program {
                if let Some(program) = live.program(run.id()) {
                    program.output = Some(tail.clone());
                    let launcher =
                        (program.state == ProgramState::Foreground).then_some(program.launcher);
                    if let Some(launcher) = launcher
                        && let Some(slot) = live.slot(launcher)
                    {
                        slot.output = Some(tail);
                    }
                }
            } else if let Some(slot) = live.slot(run.id()) {
                slot.output = Some(tail);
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
        let output = live.and_then(|mut live| match run.input() {
            ToolInput::Program { .. } => live.program(run.id())?.output.take(),
            _ => live.slot(run.id())?.output.take(),
        });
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
            is_error: true,
            ..ToolOutput::default()
        };
        self.settle(run, asked, result, end, 0).await
    }

    async fn settle(
        &self,
        run: &Run<Self>,
        asked: &ToolCall,
        mut output: ToolOutput,
        mut end: ToolCallEnd,
        milliseconds: u64,
    ) -> Result<(), TaskError> {
        let updates = std::mem::take(&mut output.store_updates);
        let expected = output.store_expected.take();
        let mut has_started = false;
        let mut bytes = 0;
        run.commit(async |tx| {
            let aborted = matches!(run.input(), ToolInput::Program { .. })
                && tx
                    .task(run.id())
                    .await?
                    .is_some_and(|task| task.abort_requested);
            if aborted {
                end = ToolCallEnd::Aborted;
            } else {
                program::apply_store_updates(
                    tx,
                    run.conversation(),
                    &mut output,
                    &mut end,
                    updates,
                    expected,
                )
                .await?;
            }
            bytes = output_bytes(run.input(), &output);
            let stored = store(tx, run.record(), run.input(), asked, output, end).await?;
            let Stored { result, started } = stored;
            has_started = started;
            Ok::<_, SessionError>(match end {
                ToolCallEnd::Aborted => Step::Aborted {
                    reason: None,
                    result: Some(result),
                },
                _ => Step::Done(result),
            })
        })
        .await?;
        let (conversation, input) = (run.conversation(), run.input());
        self.report(conversation, input, asked, bytes, end, milliseconds);
        self.0.report_run(conversation, None, has_started);
        Ok(())
    }

    fn report(
        &self,
        conversation: ConversationId,
        input: &ToolInput,
        asked: &ToolCall,
        output_bytes: usize,
        end: ToolCallEnd,
        milliseconds: u64,
    ) {
        // The call counted when its launcher gave its result.
        if matches!(
            input,
            ToolInput::Background { .. } | ToolInput::Program { .. }
        ) {
            return;
        }
        self.0.telemetry.emit(|| Event::ToolCalled {
            conversation,
            tool: (self.0.tool_named(&asked.name).is_some() || asked.name == REPLY_TOOL)
                .then(|| asked.name.clone()),
            end,
            milliseconds,
            output_bytes,
        });
    }
}

/// Telemetry and wakeup info returned when an `agent` action settles its `ToolTask` inside the
/// same atomic commit as its state changes.
pub(crate) struct SettledTelemetry {
    pub bytes: usize,
    pub end: ToolCallEnd,
    pub started: bool,
}

fn tool_result_parts(
    asked: &ToolCall,
    ran: Result<ToolOutput, ToolError>,
) -> (ToolOutput, ToolCallEnd) {
    match ran {
        Ok(output) if output.is_error => (output, ToolCallEnd::Failed),
        Ok(output) => (output, ToolCallEnd::Done),
        Err(ToolError::Failed(why)) => (failure(why), ToolCallEnd::Failed),
        Err(ToolError::Arguments(why)) => (
            failure(format!("The arguments of {} are wrong: {why}", asked.name)),
            ToolCallEnd::InvalidArguments,
        ),
    }
}

/// Settles `ToolTask` inside an in-progress commit so side-effecting immediate `agent` actions
/// complete atomically with their mutations (never replaying on crash/abort).
pub(crate) async fn settle_in_tx(
    tx: &mut Tx<'_>,
    run: &Run<ToolTask>,
    asked: &ToolCall,
    ran: Result<ToolOutput, ToolError>,
) -> Result<(Step<ToolTask>, SettledTelemetry), SessionError> {
    let (output, end) = tool_result_parts(asked, ran);
    let bytes = output_bytes(run.input(), &output);
    let Stored { result, started } =
        store(tx, run.record(), run.input(), asked, output, end).await?;
    let step = match end {
        ToolCallEnd::Aborted => Step::Aborted {
            reason: None,
            result: Some(result),
        },
        _ => Step::Done(result),
    };
    Ok((
        step,
        SettledTelemetry {
            bytes,
            end,
            started,
        },
    ))
}

/// Takes the next step, and shows what the call does now.
async fn enter(
    run: &Run<ToolTask>,
    status: SlotStatus,
    step: Step<ToolTask>,
) -> Result<(), TaskError> {
    let is_program = matches!(run.input(), ToolInput::Program { .. });
    run.commit(async |tx| {
        let live: &mut Live = tx.doc(run.conversation(), Live::default).await?;
        if is_program {
            if let Some(program) = live.program(run.id()) {
                program.status = status;
            }
        } else if let Some(slot) = live.slot(run.id()) {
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

fn output_bytes(input: &ToolInput, output: &ToolOutput) -> usize {
    if matches!(input, ToolInput::Nested { .. })
        && let Some(value) = &output.program_value
    {
        return match value {
            Value::String(text) => text.len(),
            other => Store::value_bytes(other),
        };
    }
    let content: usize = output.content.iter().map(size).sum();
    let notes: usize = match output.notes.is_empty() {
        true => 0,
        false => output.notes.iter().map(String::len).sum::<usize>() + output.notes.len() - 1,
    };
    if output.content.is_empty() && output.notes.is_empty() {
        "The call put nothing out.".len()
    } else {
        content + notes
    }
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
        ToolInput::Answered { answer, call, .. } => (*answer, call),
        ToolInput::Program { call, .. }
        | ToolInput::Nested { call, .. }
        | ToolInput::Background { call, .. } => {
            return Ok(call.clone());
        }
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

struct Stored {
    /// What must stay with the task.
    result: Option<Found>,
    /// Whether a run has started for it.
    started: bool,
}

/// Stores what the call found.
async fn store(
    tx: &mut Tx<'_>,
    task: &TaskRecord,
    input: &ToolInput,
    asked: &ToolCall,
    mut output: ToolOutput,
    end: ToolCallEnd,
) -> Result<Stored, SessionError> {
    let conversation = task.conversation_id;
    if let ToolInput::Program {
        launcher,
        generation,
        description,
        background: started_bg,
        ..
    } = input
    {
        let live = tx.doc(conversation, Live::default).await?;
        let removed_program = live.programs.extract_if(.., |p| p.task == task.id).next();
        let removed_bg = live
            .background
            .extract_if(.., |bg| bg.task == task.id)
            .next();
        let is_background = removed_bg.is_some()
            || removed_program
                .as_ref()
                .map_or(*started_bg, |p| p.state == ProgramState::Background);
        let fallback = program::fallback_description(asked);
        let desc = description.as_deref().unwrap_or(fallback.as_str());
        let (end_text, end_images) = {
            let parts = output.clone().into_parts();
            let texts: Vec<&str> = parts
                .iter()
                .filter_map(|part| match part {
                    Part::Text { text } => Some(text.as_str()),
                    Part::Image { .. } => None,
                })
                .collect();
            let images = parts.len() - texts.len();
            (texts.join("\n"), images)
        };
        let end_entry = NewEntry {
            kind: "program-end".into(),
            data: Some(
                Note::ProgramEnd {
                    program: task.id,
                    generation: *generation,
                    call: asked.id.clone(),
                    name: asked.name.clone(),
                    end,
                    text: end_text,
                    images: end_images,
                    details: output.details.clone(),
                }
                .json(),
            ),
            ..NewEntry::default()
        };
        tx.append_entry(conversation, end_entry).await?;
        if is_background {
            if end == ToolCallEnd::Aborted {
                if let Some(bg) = removed_bg {
                    let tail = removed_program.and_then(|p| p.output);
                    program::tell_program_stopped(tx, conversation, bg, Some(desc), tail).await?;
                }
                return Ok(Stored {
                    result: None,
                    started: false,
                });
            }
            let bg = removed_bg.unwrap_or(BackgroundCall {
                id: task.id,
                generation: *generation,
                call: asked.id.clone(),
                name: asked.name.clone(),
                task: task.id,
            });
            let started =
                program::tell_program_end(tx, conversation, task.id, bg, Some(desc), output, end)
                    .await?;
            return Ok(Stored {
                result: None,
                started,
            });
        }
        let _ = tx
            .signal(
                *launcher,
                ProgramSignal::KEY,
                &ProgramSignal::Finished {
                    end,
                    output: Box::new(output),
                },
            )
            .await?;
        return Ok(Stored {
            result: None,
            started: false,
        });
    }
    if let ToolInput::Background { .. } = input {
        let started = tell_end(tx, task, output, end).await?;
        let result = None;
        return Ok(Stored { result, started });
    }
    let started = false;
    let live = tx.existing_doc::<Live>(conversation).await?;
    let live_generation = live.and_then(|live| live.run.as_ref()).map(|run| run.task);
    let nested_gen = match input {
        ToolInput::Nested { generation, .. } => *generation,
        _ => None,
    };
    let generation = nested_gen.or(live_generation);
    if let (Some(with), Some(generation)) = (output.goes_on.take(), generation) {
        let call = asked.clone();
        let input = ToolInput::Background { call, with };
        let owner = TaskOwner::Background(conversation);
        let background = BackgroundCall {
            id: task.id,
            generation,
            call: asked.id.clone(),
            name: asked.name.clone(),
            task: tx.create_task::<ToolTask>(owner, input).await?,
        };
        let live = tx.doc(conversation, Live::default).await?;
        live.background.push(background);
    }
    if let ToolInput::Nested { program, index, .. } = input {
        let task = task.id;
        let note = generation.map(|generation| Note::Nested {
            generation,
            task,
            program: *program,
            index: *index,
        });
        let entry = NewEntry {
            kind: "nested-call".into(),
            data: note.map(|note| note.json()),
            ..NewEntry::default()
        };
        tx.append_entry(conversation, entry).await?;
        let live = tx.doc(conversation, Live::default).await?;
        live.remove_slot(task);
        let result = Some(Found { end, output });
        return Ok(Stored { result, started });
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
        slot.waiting_for = None;
    }
    let result = None;
    Ok(Stored { result, started })
}

/// What the model reads after a summary of the calls that go on in the background. None when no call
/// does.
pub(crate) async fn recall(
    tx: &mut Tx<'_>,
    host: &Host,
    conversation: ConversationId,
) -> Result<Option<String>, SessionError> {
    let live = tx.existing_doc::<Live>(conversation).await?;
    let background = live.map(|live| live.background.clone()).unwrap_or_default();
    if background.is_empty() {
        return Ok(None);
    }
    let mut text =
        "These commands still run in the background. A message comes when one ends.".to_owned();
    for BackgroundCall { id, name, task, .. } in background {
        let input = tx.task(task).await?.map(|task| task.input.clone());
        let input = input.and_then(|input| serde_json::from_value(input).ok());
        let what = match (input, host.tool_named(&name)) {
            (Some(ToolInput::Background { call, with }), Some(tool)) => tool.recall(&call, &with),
            (
                Some(ToolInput::Program {
                    description, call, ..
                }),
                _,
            ) => description.unwrap_or_else(|| program::fallback_description(&call)),
            _ => name,
        };
        text += &format!("\n- {id}: {what}");
    }
    Ok(Some(text))
}

/// How many kept keys and bytes per key name are listed after a summary, so a store with many
/// small keys or a huge key name cannot overflow the compacted context.
const RECALLED_KEYS: usize = 50;
const RECALLED_KEY_BYTES: usize = 200;

/// What the model reads after a summary about values kept in the store. None when it is empty.
pub(crate) async fn recall_store(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<Option<String>, SessionError> {
    let store = tx.existing_doc::<Store>(conversation).await?;
    let Some(store) = store.filter(|store| !store.values.is_empty()) else {
        return Ok(None);
    };
    let mut text = "Values kept in the codemode store (read with `load(key)`):".to_owned();
    for (key, value) in store.values.iter().take(RECALLED_KEYS) {
        let shown = match key.len() > RECALLED_KEY_BYTES {
            true => format!("{}…", &key[..key.floor_char_boundary(RECALLED_KEY_BYTES)]),
            false => key.clone(),
        };
        text += &format!("\n- {shown} ({} bytes)", Store::value_bytes(value));
    }
    if store.values.len() > RECALLED_KEYS {
        text += &format!("\n- … and {} more keys", store.values.len() - RECALLED_KEYS);
    }
    Ok(Some(text))
}

/// Tells the model how a call ended in the background, unless someone stopped it. Returns whether a
/// run has started for that.
async fn tell_end(
    tx: &mut Tx<'_>,
    task: &TaskRecord,
    output: ToolOutput,
    end: ToolCallEnd,
) -> Result<bool, SessionError> {
    let conversation = task.conversation_id;
    let live = tx.doc(conversation, Live::default).await?;
    let mut ended = live.background.extract_if(.., |call| call.task == task.id);
    let Some(background) = ended.next().filter(|_| end != ToolCallEnd::Aborted) else {
        return Ok(false);
    };
    drop(ended);
    let root = agents::root_of_tx(tx, conversation).await?;
    let registry = tx.existing_doc::<agents::Registry>(root).await?.cloned();
    if registry.as_ref().is_some_and(|reg| reg.retired) {
        return Ok(false);
    }
    let BackgroundCall { id, name, .. } = &background;
    let who = format!(
        "This message comes from attnx, not from the user. The call of {name} that ran in the \
         background as {id} has ended.\n"
    );
    let content: Vec<Part> = [Part::text(who)]
        .into_iter()
        .chain(output.into_parts())
        .collect();
    if registry
        .as_ref()
        .is_some_and(|reg| reg.is_archived(conversation))
    {
        let message = Message::User(attnx_models::UserMessage {
            content,
            timestamp: tx.now(),
        });
        let note = Note::Background { background, end };
        runs::append(tx, conversation, "background", &message, Some(note)).await?;
        return Ok(false);
    }
    let hear = Ask::Hear {
        content,
        background,
        end,
    };
    let (_, started) = runs::queue(tx, conversation, None, hear).await?;
    Ok(started)
}
