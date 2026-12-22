use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::rc::Rc;

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ids::{ConversationId, TaskId};
use crate::records::{
    JoinPolicy, SignalKey, TaskError, TaskOutcome, TaskRecord, TaskState, WakeReason,
};
use crate::runner::Blocked;
use crate::session::{Session, SessionError};
use crate::signal::{self, Signal, Signalled};
use crate::transaction::Tx;

/// Work that goes on after a crash from the last step it committed.
///
/// A task runs one phase at a time. A phase does its work, commits the next step, and returns.
/// After a crash the phase runs again from its start, so commit what an outside effect needs, such
/// as its idempotency key, in the phase before.
pub trait Task: 'static + Sized {
    /// Names the task in storage, so it can never change.
    const KIND: &'static str;
    /// Goes up when the stored input or checkpoint changes shape. `migrate` then reads older ones.
    const VERSION: u32;
    type Input: Serialize + DeserializeOwned;
    /// Where the task is, with all that it needs to go on from there.
    type Checkpoint: Serialize + DeserializeOwned;
    type Output: Serialize + DeserializeOwned;

    fn start(input: &Self::Input) -> Self::Checkpoint;

    /// Runs the phase that `at` names. It is dropped where it waits when the task is aborted.
    ///
    /// A phase that returns an error, or returns without a new checkpoint, a wait or an end, ends
    /// the task as faulted.
    fn run(
        &self,
        run: &Run<Self>,
        at: Self::Checkpoint,
    ) -> impl Future<Output = Result<(), TaskError>>;

    /// Undoes or settles what the task began, and commits how it ended. It runs after everything
    /// below the task has ended.
    fn abort(
        &self,
        run: &Run<Self>,
        at: Self::Checkpoint,
    ) -> impl Future<Output = Result<(), TaskError>>;

    /// Settles what the task leaves behind, in the commit that ends it as faulted. That happens
    /// after an error, and after a crash cut it off too often. An older definition may have written
    /// `task`. When this fails, the task ends without it.
    fn faulted(
        &self,
        tx: &mut Tx<'_>,
        task: &TaskRecord,
        error: &TaskError,
    ) -> impl Future<Output = Result<(), SessionError>> {
        let _ = (tx, task, error);
        async { Ok(()) }
    }

    fn migrate(
        input: Value,
        checkpoint: Value,
        version: u32,
    ) -> Result<(Self::Input, Self::Checkpoint), String> {
        let _ = (input, checkpoint);
        Err(format!("version {version} cannot be read any more"))
    }
}

/// What a commit does to the task that makes it.
#[derive(Debug)]
pub enum Step<T: Task> {
    /// The task stays where it is.
    Stay,
    /// The next phase runs, with this checkpoint.
    Go(T::Checkpoint),
    /// The task runs again once the clock reaches `until` or one of the signals holds a value.
    Sleep {
        then: T::Checkpoint,
        until: Option<u64>,
        signals: Vec<SignalKey>,
    },
    /// The task runs again once the tasks have ended.
    Wait {
        then: T::Checkpoint,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    Done(T::Output),
    Failed {
        error: TaskError,
        result: Option<T::Output>,
    },
    Aborted {
        reason: Option<String>,
        result: Option<T::Output>,
    },
}

impl<T: Task> Step<T> {
    pub(crate) fn state(self) -> Result<Option<TaskState>, SessionError> {
        let end = |outcome| TaskState::Terminal { outcome };
        Ok(Some(match self {
            Step::Stay => return Ok(None),
            Step::Go(checkpoint) => TaskState::Running {
                checkpoint: json::<T, _>(checkpoint)?,
                wake: None,
            },
            Step::Sleep {
                then,
                until,
                signals,
            } => TaskState::Sleeping {
                checkpoint: json::<T, _>(then)?,
                until,
                signals: (!signals.is_empty()).then_some(signals),
            },
            Step::Wait { then, on, policy } => TaskState::Waiting {
                checkpoint: json::<T, _>(then)?,
                on,
                policy,
            },
            Step::Done(output) => end(TaskOutcome::Completed {
                result: json::<T, _>(output)?,
            }),
            Step::Failed { error, result } => end(TaskOutcome::Failed {
                error,
                result: result.map(json::<T, _>).transpose()?,
            }),
            Step::Aborted { reason, result } => end(TaskOutcome::Aborted {
                reason,
                result: result.map(json::<T, _>).transpose()?,
            }),
        }))
    }
}

pub(crate) fn json<T: Task, V: Serialize + DeserializeOwned>(
    value: V,
) -> Result<Value, SessionError> {
    strict_json(&value, &format!("task {}", T::KIND))
}

/// Refuses a value that its own type could not read again, such as one with a NaN. A task that
/// holds one could never go on.
pub(crate) fn strict_json<V: Serialize + DeserializeOwned>(
    value: &V,
    of: &str,
) -> Result<Value, SessionError> {
    let refused = |why: String| SessionError::Rejected(format!("{of}: {why}"));
    let value = serde_json::to_value(value).map_err(|error| refused(error.to_string()))?;
    match V::deserialize(&value) {
        Ok(_) => Ok(value),
        Err(error) => Err(refused(format!("a value cannot be read again: {error}"))),
    }
}

/// Who a new task belongs to. Its owner ends after it, and an abort of the owner aborts it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskOwner {
    Conversation(ConversationId),
    /// Nothing waits for the task, and only an abort of the task itself or one that asks for
    /// background work aborts it.
    Background(ConversationId),
    /// The new task lives in the conversation of this one.
    Task(TaskId),
}

/// One phase of a task that runs.
pub struct Run<T: Task> {
    session: Session,
    record: Rc<TaskRecord>,
    input: T::Input,
}

impl<T: Task> Run<T> {
    pub fn id(&self) -> TaskId {
        self.record.id
    }

    pub fn conversation(&self) -> ConversationId {
        self.record.conversation_id
    }

    pub fn input(&self) -> &T::Input {
        &self.input
    }

    /// The session that the task is part of. Commit with `Run::commit` instead, which stops once
    /// the task is aborted.
    pub fn session(&self) -> &Session {
        &self.session
    }

    /// Why the task runs after a wait or a sleep.
    pub fn wake(&self) -> Option<&WakeReason> {
        match &self.record.state {
            TaskState::Running { wake, .. } => wake.as_ref(),
            _ => None,
        }
    }

    /// The task as it was when the phase started.
    pub fn record(&self) -> &TaskRecord {
        &self.record
    }

    /// Runs `change` as one atomic commit together with the step that it returns. It is refused
    /// once the task has ended, waits, or is aborted.
    pub async fn commit<E: From<SessionError>>(
        &self,
        change: impl AsyncFnOnce(&mut Tx<'_>) -> Result<Step<T>, E>,
    ) -> Result<(), E> {
        self.session
            .commit(async |tx| {
                tx.act_for(&self.record)?;
                let step = change(tx).await?;
                Ok(tx.take_step(self.record.id, step).await?)
            })
            .await
    }

    /// Stores `candidate` under the name, unless a value is there already, and returns the value
    /// that is. The task keeps it until it ends. This is a commit of its own, so it waits for ever
    /// inside `commit`.
    pub async fn memo<V: Serialize + DeserializeOwned>(
        &self,
        name: &str,
        candidate: V,
    ) -> Result<V, SessionError> {
        if name.starts_with(signal::MEMO_PREFIX) {
            let reserved = format!(
                "memo {name}: names with {} are signals",
                signal::MEMO_PREFIX
            );
            return Err(SessionError::Rejected(reserved));
        }
        let candidate = json::<T, _>(candidate)?;
        let value = self.session.commit(async |tx| {
            tx.act_for(&self.record)?;
            tx.memo(self.record.id, name, candidate)
        });
        read_memo(name, value.await?)
    }

    /// What reached the task under the key, or none while nothing did.
    pub async fn signal<S: Signal>(&self, key: &str) -> Result<Option<Signalled<S>>, SessionError> {
        let record = self.now().await?;
        let held = signal::held(&record, &S::key(key));
        held.map(signal::read).transpose()
    }

    async fn now(&self) -> Result<Rc<TaskRecord>, SessionError> {
        let ended = || SessionError::Rejected(format!("task {} has ended", self.record.id));
        self.session
            .stored_task(self.record.id)
            .await?
            .ok_or_else(ended)
    }
}

fn read_memo<V: DeserializeOwned>(name: &str, value: Value) -> Result<V, SessionError> {
    serde_json::from_value(value)
        .map_err(|error| SessionError::Rejected(format!("memo {name}: {error}")))
}

/// Any error ends a phase, so `?` works on all of them.
impl<E: std::error::Error> From<E> for TaskError {
    fn from(error: E) -> Self {
        TaskError::new(error.to_string())
    }
}

impl TaskError {
    pub fn new(message: impl Into<String>) -> Self {
        TaskError {
            message: message.into(),
            detail: None,
        }
    }
}

/// The tasks that a session can run.
#[derive(Default)]
pub struct Tasks(HashMap<&'static str, Rc<dyn AnyTask>>);

impl Tasks {
    /// Adds a task. Of two with one kind, the later one counts.
    pub fn with<T: Task>(mut self, task: T) -> Self {
        self.0.insert(T::KIND, Rc::new(Defined(task, PhantomData)));
        self
    }

    pub(crate) fn get(&self, kind: &str) -> Option<&Rc<dyn AnyTask>> {
        self.0.get(kind)
    }
}

/// A task that an older definition wrote, as the present one reads it.
pub(crate) struct Migrated {
    pub version: u32,
    pub input: Value,
    pub checkpoint: Value,
}

/// A task without its types.
pub(crate) trait AnyTask {
    fn version(&self) -> u32;
    /// Checks that the definition can run the task, and migrates one that an older one wrote.
    fn read(&self, record: &TaskRecord) -> Result<Option<Migrated>, Blocked>;
    fn phase(
        self: Rc<Self>,
        session: Session,
        record: Rc<TaskRecord>,
    ) -> LocalBoxFuture<'static, Result<(), TaskError>>;
    fn faulted<'a>(
        &'a self,
        tx: &'a mut Tx<'_>,
        task: &'a TaskRecord,
        error: &'a TaskError,
    ) -> LocalBoxFuture<'a, Result<(), SessionError>>;
}

struct Defined<T: Task>(T, PhantomData<T>);

impl<T: Task> AnyTask for Defined<T> {
    fn version(&self) -> u32 {
        T::VERSION
    }

    fn read(&self, record: &TaskRecord) -> Result<Option<Migrated>, Blocked> {
        let (input, at) = (&record.input, checkpoint(record).cloned());
        let at = at.unwrap_or_default();
        if record.version == T::VERSION {
            let read = T::Input::deserialize(input).and_then(|_| T::Checkpoint::deserialize(at));
            let unreadable = |error: serde_json::Error| Blocked::Unreadable(error.to_string());
            return read.map(|_| None).map_err(unreadable);
        }
        let migrate = || {
            let (input, checkpoint) = T::migrate(input.clone(), at, record.version)?;
            let json = || {
                Ok(Migrated {
                    version: T::VERSION,
                    input: json::<T, _>(input)?,
                    checkpoint: json::<T, _>(checkpoint)?,
                })
            };
            json().map_err(|error: SessionError| error.to_string())
        };
        migrate().map(Some).map_err(Blocked::MigrationFailed)
    }

    fn phase(
        self: Rc<Self>,
        session: Session,
        record: Rc<TaskRecord>,
    ) -> LocalBoxFuture<'static, Result<(), TaskError>> {
        async move {
            let checkpoint = checkpoint(&record).cloned().unwrap_or_default();
            let at = serde_json::from_value(checkpoint)?;
            let run = Run {
                input: serde_json::from_value(record.input.clone())?,
                session,
                record,
            };
            match run.record.abort_requested {
                true => self.0.abort(&run, at).await,
                false => self.0.run(&run, at).await,
            }
        }
        .boxed_local()
    }

    fn faulted<'a>(
        &'a self,
        tx: &'a mut Tx<'_>,
        task: &'a TaskRecord,
        error: &'a TaskError,
    ) -> LocalBoxFuture<'a, Result<(), SessionError>> {
        self.0.faulted(tx, task, error).boxed_local()
    }
}

/// Where a task that has not ended goes on.
pub(crate) fn checkpoint(record: &TaskRecord) -> Option<&Value> {
    match &record.state {
        TaskState::Pending { checkpoint, .. }
        | TaskState::Running { checkpoint, .. }
        | TaskState::Waiting { checkpoint, .. }
        | TaskState::Sleeping { checkpoint, .. } => Some(checkpoint),
        TaskState::Completing { .. } | TaskState::Terminal { .. } => None,
    }
}
