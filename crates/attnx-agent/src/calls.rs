use std::collections::{BTreeMap, HashSet, VecDeque};
use std::future::pending;
use std::pin::pin;

use attnx_kernel::delta::Op;
use attnx_kernel::{
    Document, JoinPolicy, Place, Run, Session, SessionError, Step, TaskId, TaskOwner, TaskState,
};
use attnx_models::ToolCall;
use futures::FutureExt;
use futures::future::{Either, select, select_all};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::documents::{Live, ProgramState, Slot, Store};
use crate::tool::{At, Call, Found, NestedCall, ToolError, ToolInput, ToolTask};

/// How many calls of one tool run at once. On 24 cores, 1,000 reads took 5.4 s one by one, 0.9 s with
/// 16 at once and 1.1 s with 64. For 200 commands that compute it was 24.7 s, 2.5 s and 2.0 s.
const AT_ONCE: usize = 16;
/// How many calls one tool can make, so that a loop without an end does not fill the disk. 10,000
/// reads of 2 KB took 10 to 20 s and 47 MB of the session, and a program was back 0.3 s after a
/// kill.
const CALLS: usize = 10_000;
/// For how many milliseconds all calls sleep before the tool sleeps too. It then starts again, which
/// took 0.3 s after 10,000 calls. So a wait costs at most a third more than it must, and a program
/// that decides for the person at once costs no start.
const REST: u64 = 1000;

/// The calls that a tool makes itself. Each is a call like those of the model: it can wait for a
/// person's word, people see it, and it never runs again by itself after a crash.
///
/// Only a tool whose `can_repeat` says so makes calls. It goes on with them after a crash, and after
/// all of them waited for a person: it runs again from its start, makes the same calls in the same
/// order, and hears the results that it had heard in the order in which it heard them. So what it
/// does may depend on nothing but its arguments, the time at which it began, and what it hears.
pub struct Calls<'a> {
    call: &'a Call<'a>,
    journal: Journal,
    /// How many calls the tool has made, and how many results it has heard, since it started.
    made: usize,
    heard: usize,
    /// The last of the calls that it made: those which have not begun, or are not yet compared with
    /// the ones that began before a crash.
    asked: VecDeque<(String, Map<String, Value>)>,
    /// The calls that have begun and whose results the tool has never heard, by their numbers.
    open: Vec<(usize, TaskId)>,
    is_heard_stored: bool,
}

/// A call that a tool made, once it has ended.
#[derive(Clone, Debug, PartialEq)]
pub struct Heard {
    /// Counts the calls of the tool from 0.
    pub number: usize,
    /// When the tool heard of it, in milliseconds since 1970. A crash does not change it.
    pub at: u64,
    pub call: ToolCall,
    pub found: Found,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Journal {
    began_at: u64,
    /// The calls that have begun, in the order in which the tool made them.
    calls: Vec<TaskId>,
    /// The number of each call that the tool has heard of, and when it did. This is stored before
    /// anything that can follow from it: before a call begins or is stopped, and before the tool
    /// waits.
    heard: Vec<(usize, u64)>,
    /// The conversation's kept values when this call began, read again on every replay.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    start_values: BTreeMap<String, Value>,
    /// Whether this call expects structured tool values. Journals from releases before structured
    /// values omit this field and keep legacy string replay.
    #[serde(default)]
    structured: bool,
}

impl Journal {
    /// The calls whose results the tool has not heard, by their numbers.
    fn open(&self) -> Vec<(usize, TaskId)> {
        let heard: HashSet<usize> = self.heard.iter().map(|(call, _)| *call).collect();
        let calls = self.calls.iter().copied().enumerate();
        calls.filter(|(call, _)| !heard.contains(call)).collect()
    }
}

impl Document for Journal {
    const KIND: &'static str = "calls";
    const VERSION: u32 = 1;
    type Of = TaskId;

    fn place(of: TaskId) -> Place {
        Place::task(of)
    }

    fn checkpoint(&self, _: &[Op], changes_since_whole: usize) -> bool {
        changes_since_whole > self.calls.len()
    }
}

impl<'a> Calls<'a> {
    pub(crate) async fn of(call: &'a Call<'a>) -> Result<Self, SessionError> {
        let session = call.run.session();
        let journal = session.snapshot::<Journal>(call.run.id()).await?;
        let journal = match journal {
            Some(journal) => journal,
            None => {
                let (start_values, structured) = match call.run.input() {
                    ToolInput::Program {
                        start_values,
                        structured,
                        ..
                    } => (start_values.clone(), *structured),
                    ToolInput::Answered { structured, .. } => {
                        let store = session.snapshot::<Store>(call.run.conversation()).await?;
                        (
                            store.map(|store| store.values).unwrap_or_default(),
                            *structured,
                        )
                    }
                    _ => {
                        let store = session.snapshot::<Store>(call.run.conversation()).await?;
                        (store.map(|store| store.values).unwrap_or_default(), false)
                    }
                };
                Journal {
                    began_at: session.now(),
                    calls: Vec::new(),
                    heard: Vec::new(),
                    start_values,
                    structured,
                }
            }
        };
        Ok(Calls {
            call,
            made: 0,
            heard: 0,
            asked: VecDeque::new(),
            open: journal.open(),
            is_heard_stored: true,
            journal,
        })
    }

    /// When the tool began, in milliseconds since 1970. A crash does not change it.
    pub fn began_at(&self) -> u64 {
        self.journal.began_at
    }

    /// The conversation's kept values when this call began. A crash or sleep does not change them.
    pub fn start_values(&self) -> &BTreeMap<String, Value> {
        &self.journal.start_values
    }

    /// Whether nested calls deliver structured `ToolOutput::program_value` results to this tool.
    pub fn structured(&self) -> bool {
        self.journal.structured
    }

    /// Makes a call, which begins with the next `hear`, or later when many others run.
    pub fn make(&mut self, tool: impl Into<String>, arguments: Map<String, Value>) {
        self.asked.push_back((tool.into(), arguments));
        self.made += 1;
    }

    /// Waits for the next result. None when no call is left to wait for.
    pub async fn hear(&mut self) -> Result<Option<Heard>, ToolError> {
        self.compare().await?;
        let (number, at) = match self.journal.heard.get(self.heard) {
            Some(before) => *before,
            None if self.made < self.journal.calls.len() => return Err(other_calls()),
            None => {
                // What has ended already comes first, so that one commit begins many calls.
                let ended = self.next_end().now_or_never().transpose()?.flatten();
                let ended = match ended {
                    Some(number) => Some(number),
                    None => {
                        self.begin().await?;
                        self.wait().await?
                    }
                };
                let Some(number) = ended else {
                    return Ok(None);
                };
                let heard = (number, self.session().now());
                self.journal.heard.push(heard);
                self.is_heard_stored = false;
                heard
            }
        };
        if number >= self.made {
            return Err(other_calls());
        }
        self.heard += 1;
        let ended = NestedCall::read(self.session(), self.journal.calls[number]).await?;
        let NestedCall { call, found, .. } = ended;
        let not_ended = || ToolError::Failed(format!("call {} has not ended", call.id));
        let found = found.ok_or_else(not_ended)?;
        Ok(Some(Heard {
            number,
            at,
            call,
            found,
        }))
    }

    /// Stops the calls that go on, and waits until they have ended.
    pub async fn stop(&mut self) -> Result<(), SessionError> {
        stop(self.call.run, &self.journal).await?;
        self.is_heard_stored = true;
        Ok(())
    }

    /// How many calls have begun.
    pub fn begun(&self) -> usize {
        self.journal.calls.len()
    }

    /// The last calls that have begun, at most so many.
    pub async fn last(&self, count: usize) -> Result<Vec<NestedCall>, SessionError> {
        let calls = &self.journal.calls;
        self.read(&calls[calls.len().saturating_sub(count)..]).await
    }

    /// The calls whose results the tool has not heard. Those that never began come last.
    pub async fn unheard(&self) -> Result<Vec<NestedCall>, SessionError> {
        let mut unheard = self.read(&self.open_tasks()).await?;
        let by = &self.call.asked.id;
        let first = self.made - self.asked.len();
        let asked = self.asked.iter().enumerate();
        unheard.extend(asked.map(|(at, (name, arguments))| NestedCall {
            by: by.clone(),
            call: call_of(by, first + at, name.clone(), arguments.clone()),
            found: None,
        }));
        Ok(unheard)
    }

    fn open_tasks(&self) -> Vec<TaskId> {
        self.open.iter().map(|(_, task)| *task).collect()
    }

    async fn read(&self, tasks: &[TaskId]) -> Result<Vec<NestedCall>, SessionError> {
        let mut calls = Vec::new();
        for task in tasks {
            calls.push(NestedCall::read(self.session(), *task).await?);
        }
        Ok(calls)
    }

    /// Checks that the calls which began before a crash are made again as they were.
    async fn compare(&mut self) -> Result<(), ToolError> {
        while let Some((tool, arguments)) = self.asked.front() {
            let number = self.made - self.asked.len();
            let Some(task) = self.journal.calls.get(number) else {
                break;
            };
            let before = NestedCall::read(self.session(), *task).await?.call;
            if (&before.name, &before.arguments) != (tool, arguments) {
                return Err(other_calls());
            }
            self.asked.pop_front();
        }
        Ok(())
    }

    /// Begins as many of the calls that were made as there is room for, and stores what was heard.
    async fn begin(&mut self) -> Result<(), ToolError> {
        let room = AT_ONCE.saturating_sub(self.open.len());
        let (run, first) = (self.call.run, self.journal.calls.len());
        let new: Vec<_> = self.asked.drain(..room.min(self.asked.len())).collect();
        if new.is_empty() && self.is_heard_stored {
            return Ok(());
        }
        if first + new.len() > CALLS {
            let why = format!("It made more than {CALLS} calls, and that is the limit.");
            return Err(ToolError::Failed(why));
        }
        let journal = &mut self.journal;
        let (is_program, program_generation) = match run.input() {
            ToolInput::Program { generation, .. } => (true, Some(*generation)),
            _ => (false, None),
        };
        let begin = run.commit(async |tx| {
            let by = &self.call.asked.id;
            let mut slots = Vec::new();
            for (name, arguments) in new {
                let index = journal.calls.len();
                let call = call_of(by, index, name.clone(), arguments);
                let id = call.id.clone();
                let input = ToolInput::Nested {
                    by: by.clone(),
                    call,
                    generation: program_generation,
                    program: is_program.then(|| run.id()),
                    index: is_program.then_some(index),
                };
                let owner = TaskOwner::Task(run.id());
                let task = tx.create_task::<ToolTask>(owner, input).await?;
                journal.calls.push(task);
                slots.push(Slot::pending(task, id, name, Some(by.clone())));
            }
            *tx.doc(run.id(), || journal.clone()).await? = journal.clone();
            let live = tx.doc(run.conversation(), Live::default).await?;
            if is_program {
                if let Some(program) = live.program(run.id()) {
                    program.slots.extend(slots);
                }
            } else {
                live.tools.extend(slots);
            }
            let calls = journal.calls.len();
            Ok::<_, SessionError>(Step::Go(At::Execute { calls }))
        });
        begin.await?;
        self.is_heard_stored = true;
        let begun = self.journal.calls.iter().copied().enumerate();
        self.open.extend(begun.skip(first));
        Ok(())
    }

    /// Waits for the next end. When every open call is parked (`Sleeping` or `Waiting`), parks
    /// this tool task too (`Step::Wait` on `open`, policy `Any`) so its JS VM is dropped and
    /// crashes/waits do not consume restarts.
    async fn wait(&mut self) -> Result<Option<usize>, SessionError> {
        let is_program = matches!(self.call.run.input(), ToolInput::Program { .. });
        loop {
            let (session, open) = (self.session(), self.open_tasks());
            let park_wait = async {
                if is_program {
                    if open.is_empty() {
                        pending::<Result<(), SessionError>>().await
                    } else {
                        session.wait_until_at_rest(&open).await
                    }
                } else {
                    rest(session, &open).await
                }
            };
            match select(pin!(self.next_end()), pin!(park_wait)).await {
                Either::Left((ended, _)) => return ended,
                Either::Right((rested, _)) => rested?,
            }
            let (run, calls) = (self.call.run, self.journal.calls.len());
            let output = self.call.output_now();
            let mut parked = false;
            let mut any_ended = false;
            let sleep = run.commit(async |tx| {
                for task_id in &open {
                    let Some(task) = tx.task(*task_id).await? else {
                        any_ended = true;
                        return Ok::<_, SessionError>(Step::Stay);
                    };
                    if matches!(task.state, TaskState::Terminal { .. }) {
                        any_ended = true;
                        return Ok(Step::Stay);
                    }
                    if task.abort_requested
                        || !matches!(
                            task.state,
                            TaskState::Sleeping { .. } | TaskState::Waiting { .. }
                        )
                    {
                        return Ok(Step::Stay);
                    }
                }
                let live = tx.doc(run.conversation(), Live::default).await?;
                if is_program {
                    if let Some(program) = live.program(run.id()) {
                        program.output = Some(output.clone());
                        let launcher =
                            (program.state == ProgramState::Foreground).then_some(program.launcher);
                        if let Some(launcher) = launcher
                            && let Some(slot) = live.slot(launcher)
                        {
                            slot.output = Some(output);
                        }
                    }
                } else if let Some(slot) = live.slot(run.id()) {
                    slot.output = Some(output);
                }
                parked = true;
                Ok(Step::Wait {
                    then: At::Rest { calls },
                    on: open.clone(),
                    policy: JoinPolicy::Any,
                })
            });
            sleep.await?;
            if parked {
                // The task drops the tool (and its PsychoScript VM) now.
                pending().await
            }
            if any_ended {
                return self.next_end().await;
            }
        }
    }

    /// Waits until one of the calls has ended.
    async fn next_end(&mut self) -> Result<Option<usize>, SessionError> {
        if self.open.is_empty() {
            return Ok(None);
        }
        let ends = self.open.iter();
        let ends = ends.map(|(_, task)| self.session().wait_for_task(*task).boxed_local());
        let (ended, at, _) = select_all(ends).await;
        ended?;
        Ok(Some(self.open.remove(at).0))
    }

    fn session(&self) -> &'a Session {
        self.call.run.session()
    }
}

/// Stops the calls of a task that go on, and waits until they have ended.
pub(crate) async fn stop_calls_of(run: &Run<ToolTask>) -> Result<(), SessionError> {
    match run.session().snapshot::<Journal>(run.id()).await? {
        Some(journal) => stop(run, &journal).await,
        None => Ok(()),
    }
}

async fn stop(run: &Run<ToolTask>, journal: &Journal) -> Result<(), SessionError> {
    let open = journal.open();
    if open.is_empty() {
        return Ok(());
    }
    let stop = run.commit(async |tx| {
        *tx.doc(run.id(), || journal.clone()).await? = journal.clone();
        for (_, task) in &open {
            tx.abort_task(*task).await?;
        }
        Ok::<_, SessionError>(Step::Stay)
    });
    stop.await?;
    for (_, task) in &open {
        run.session().wait_for_task(*task).await?;
    }
    Ok(())
}

/// Waits until all calls have slept for a while.
async fn rest(session: &Session, calls: &[TaskId]) -> Result<(), SessionError> {
    if calls.is_empty() {
        return pending().await;
    }
    loop {
        session.wait_until_at_rest(calls).await?;
        session.sleep_until(session.now() + REST).await;
        if let Some(rested) = session.wait_until_at_rest(calls).now_or_never() {
            return rested;
        }
    }
}

fn call_of(by: &str, number: usize, name: String, arguments: Map<String, Value>) -> ToolCall {
    ToolCall {
        id: format!("{by}/{number}"),
        name,
        arguments,
        arguments_error: None,
    }
}

fn other_calls() -> ToolError {
    let why = "The process ended while this ran, and it did not make the same calls again.";
    ToolError::Failed(why.into())
}
