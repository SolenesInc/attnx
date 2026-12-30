use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::future::{pending, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::task::Poll;

use futures::future::{Either, select};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use serde_json::json;

use crate::ids::TaskId;
use crate::records::{AbortReason, TaskError, TaskOutcome, TaskRecord, TaskState};
use crate::session::{Session, SessionError};
use crate::task::{AnyTask, Tasks, checkpoint};
use crate::transaction::Tx;
use crate::work::Work;

/// How often in a row a crash may cut a task off at one checkpoint. pi-durable allows as many.
const RESTART_LIMIT: u32 = 5;

/// Runs the tasks of a session. Only one drive of a session goes on at a time, and another waits
/// until it has ended or was dropped.
#[derive(Clone)]
pub struct Runner(Rc<Host>);

struct Host {
    session: Session,
    tasks: Tasks,
    blocked: RefCell<HashMap<TaskId, Blocked>>,
}

/// Why no definition can run a task. It waits for a process that has one, unless it is aborted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Blocked {
    /// Nothing defines the task's kind.
    MissingTask,
    /// The definition is older than the one that wrote the task.
    TaskTooOld,
    /// The definition cannot read what a definition of the same version stored.
    Unreadable(String),
    MigrationFailed(String),
}

impl Blocked {
    fn reason(&self) -> &'static str {
        match self {
            Blocked::MissingTask => "missing_task",
            Blocked::TaskTooOld => "task_too_old",
            Blocked::Unreadable(_) => "unreadable",
            Blocked::MigrationFailed(_) => "migration_failed",
        }
    }
}

/// What a host does once `drive` returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// Nothing can run before a commit gives a task something to do.
    Idle,
    /// The same, but a task also goes on at this time.
    WakeAt(u64),
}

impl Runner {
    pub fn new(session: Session, tasks: Tasks) -> Self {
        Runner(Rc::new(Host {
            session,
            tasks,
            blocked: RefCell::default(),
        }))
    }

    /// Runs tasks until the session ends, and returns why it did. For a host that lives on.
    pub async fn serve(&self) -> SessionError {
        let session = &self.0.session.0;
        loop {
            let next = match self.drive().await {
                Ok(next) => next,
                Err(ended) => return ended,
            };
            let time = match next {
                Next::Idle => pending().boxed_local(),
                Next::WakeAt(time) => session.sleep_until(time),
            };
            let seen = session.work().version;
            let change = session.work_until(|work| work.version != seen);
            if let Either::Left((Err(ended), _)) = select(change.boxed_local(), time).await {
                return ended;
            }
        }
    }

    /// Runs tasks until none can go on by itself. For a host that sleeps between requests: it
    /// calls this again after a commit, and when the time has come that this returned.
    ///
    /// Dropping this cuts the running tasks off as a crash does: the next drive runs them again
    /// from their checkpoints, and counts it. Poll it until it answers or drop it, because one that
    /// is kept and not polled can hold up every commit.
    pub async fn drive(&self) -> Result<Next, SessionError> {
        let host = &self.0;
        let session = &*host.session.0;
        let _turn = session.driving.turn().await;
        let take_over = host.session.commit(async |tx| {
            tx.take_over();
            Ok::<_, SessionError>(())
        });
        take_over.await?;
        let mut phases = FuturesUnordered::new();
        loop {
            session.check_open()?;
            let seen = session.work().version;
            let startable: Vec<TaskId> = host.startable(&session.work()).collect();
            session.work_mut().running.extend(&startable);
            phases.extend(startable.into_iter().map(|id| host.clone().invoke(id)));
            let wake = host.next_wake();
            if phases.is_empty() {
                return Ok(wake.map_or(Next::Idle, Next::WakeAt));
            }
            let change = session.work_until(|work| work.version != seen);
            let due = match wake {
                Some(time) => session.sleep_until(time),
                None => pending().boxed_local(),
            };
            select(phases.next(), select(change.boxed_local(), due)).await;
            give_way().await;
        }
    }

    /// The tasks that no definition can run.
    pub fn blocked(&self) -> Vec<(TaskId, Blocked)> {
        let (blocked, work) = (self.0.blocked.borrow(), self.0.session.0.work());
        let live = blocked
            .iter()
            .filter(|(id, _)| work.live().contains_key(id));
        live.map(|(id, why)| (*id, why.clone())).collect()
    }
}

/// Whether the task ends when nothing defines it. One that a restart abandoned waits instead, so
/// that its abort handler can still clean up.
fn orphans(task: &TaskRecord) -> bool {
    task.abort_requested && task.abort_reason != Some(AbortReason::Restart)
}

impl Host {
    /// The tasks that can run now and do not.
    fn startable(&self, work: &Work) -> impl Iterator<Item = TaskId> {
        let now = self.session.0.now();
        let blocked = self.blocked.borrow();
        work.live().iter().filter_map(move |(id, live)| {
            let waits_for_definition = blocked.contains_key(id) && !orphans(&live.record);
            let startable = !work.running.contains(id)
                && !waits_for_definition
                && work.ready(&live.record, now).is_some();
            startable.then_some(*id)
        })
    }

    fn next_wake(&self) -> Option<u64> {
        let work = self.session.0.work();
        let blocked = self.blocked.borrow();
        work.next_wake(|id| !work.running.contains(&id) && !blocked.contains_key(&id))
    }

    /// Runs one task until it ends, waits or is aborted.
    async fn invoke(self: Rc<Self>, id: TaskId) {
        let ran = match self.reserve(id).await {
            Ok(Some((definition, task))) => self.run_phases(&definition, task).await,
            reserved => reserved.map(drop),
        };
        // After an error the session is closing or over, and `close` stops the tasks still here.
        if ran.is_ok() {
            self.session.0.work_mut().running.remove(&id);
        }
    }

    /// Commits that the task runs, so that a crash from here on counts, and reads what it stored.
    async fn reserve(
        &self,
        id: TaskId,
    ) -> Result<Option<(Rc<dyn AnyTask>, Rc<TaskRecord>)>, SessionError> {
        let start = self.session.commit(async |tx| {
            let Some((task, ready)) = tx.ready(id) else {
                return Ok(None);
            };
            match self.definition(&task) {
                Ok(definition) => {
                    tx.start_task(id, ready);
                    Ok(tx.live(id).map(|task| (definition, task)))
                }
                Err(blocked) => {
                    self.block(tx, id, blocked);
                    Ok(None)
                }
            }
        });
        let Some((definition, task)) = start.await? else {
            return Ok(None);
        };
        if task.restarts.is_some_and(|times| times >= RESTART_LIMIT) {
            let error = TaskError {
                message: format!("it was cut off {RESTART_LIMIT} times in a row"),
                detail: Some(json!({"reason": "restart_limit"})),
            };
            self.end_faulted(&definition, &task, error).await?;
            return Ok(None);
        }
        let migrated = match catch_unwind(AssertUnwindSafe(|| definition.read(&task))) {
            Ok(Ok(None)) => return Ok(Some((definition, task))),
            Ok(Ok(Some(migrated))) => Ok(migrated),
            Ok(Err(blocked)) => Err(blocked),
            Err(payload) => {
                self.end_faulted(&definition, &task, panic_error(payload))
                    .await?;
                return Ok(None);
            }
        };
        self.session
            .commit(async |tx| match migrated {
                Ok(migrated) => {
                    tx.migrate_task(id, migrated);
                    let now = tx.live(id);
                    let now = now.filter(|now| now.abort_requested == task.abort_requested);
                    Ok(now.map(|now| (definition, now)))
                }
                Err(blocked) => {
                    self.block(tx, id, blocked);
                    Ok(None)
                }
            })
            .await
    }

    fn definition(&self, task: &TaskRecord) -> Result<Rc<dyn AnyTask>, Blocked> {
        let definition = self.tasks.get(&task.kind).ok_or(Blocked::MissingTask)?;
        match task.version > definition.version() {
            true => Err(Blocked::TaskTooOld),
            false => Ok(definition.clone()),
        }
    }

    fn block(&self, tx: &mut Tx<'_>, id: TaskId, why: Blocked) {
        let mut blocked = self.blocked.borrow_mut();
        if tx.live(id).is_some_and(|task| orphans(&task)) {
            let reason = why.reason().into();
            tx.end_task(id, TaskOutcome::Orphaned { reason });
            blocked.remove(&id);
        } else {
            tx.stop_task(id);
            blocked.insert(id, why);
        }
    }

    async fn run_phases(
        &self,
        definition: &Rc<dyn AnyTask>,
        mut task: Rc<TaskRecord>,
    ) -> Result<(), SessionError> {
        let id = task.id;
        loop {
            give_way().await;
            let phase =
                AssertUnwindSafe(definition.clone().phase(self.session.clone(), task.clone()))
                    .catch_unwind();
            let result = if task.abort_requested {
                match phase.await {
                    Ok(result) => result,
                    Err(payload) => Err(panic_error(payload)),
                }
            } else {
                let aborted = self.session.0.task_until(id, |live| {
                    live.is_some_and(|live| live.record.abort_requested)
                });
                match select(aborted.boxed_local(), phase.boxed_local()).await {
                    Either::Left((stopped, _)) => return stopped,
                    Either::Right((Ok(result), _)) => result,
                    Either::Right((Err(payload), _)) => Err(panic_error(payload)),
                }
            };
            let now = match self.session.stored_task(id).await? {
                Some(now) if matches!(now.state, TaskState::Running { .. }) => now,
                _ => return Ok(()),
            };
            let fault = match result {
                Err(error) => error,
                Ok(()) if task.abort_requested => {
                    TaskError::new("its abort handler returned without an outcome")
                }
                Ok(()) if checkpoint(&now) == checkpoint(&task) => {
                    TaskError::new("a phase returned without a new checkpoint, a wait or an end")
                }
                Ok(()) if now.abort_requested => return Ok(()),
                Ok(()) => {
                    task = now;
                    continue;
                }
            };
            return self.end_faulted(definition, &task, fault).await;
        }
    }

    async fn end_faulted(
        &self,
        definition: &Rc<dyn AnyTask>,
        task: &TaskRecord,
        error: TaskError,
    ) -> Result<(), SessionError> {
        let end = async |tx: &mut Tx<'_>, settle: bool| {
            if tx.act_for(task).is_err() {
                return Ok(());
            }
            if settle {
                definition.faulted(tx, task, &error).await?;
            }
            let error = error.clone();
            tx.end_task(task.id, TaskOutcome::Faulted { error });
            Ok(())
        };
        let first = AssertUnwindSafe(self.session.commit(async |tx| end(tx, true).await))
            .catch_unwind()
            .await;
        match first {
            Ok(Err(SessionError::Rejected(_))) | Err(_) => {
                self.session.commit(async |tx| end(tx, false).await).await
            }
            Ok(ended) => ended,
        }
    }
}

fn panic_error(payload: Box<dyn Any + Send>) -> TaskError {
    let detail = if let Some(message) = payload.downcast_ref::<&'static str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic".to_owned()
    };
    TaskError {
        message: format!("task panicked: {detail}"),
        detail: Some(json!({"reason": "panic"})),
    }
}

/// Lets everything else that runs on this thread go on first. A disk that answers at once would
/// otherwise keep a task running and everyone else waiting.
async fn give_way() {
    let mut gave_way = false;
    poll_fn(|context| {
        if std::mem::replace(&mut gave_way, true) {
            return Poll::Ready(());
        }
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}
