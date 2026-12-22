use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::{Rc, Weak};
use std::task::Waker;

use crate::ids::{ConversationId, DocumentId, TaskId};
use crate::records::{
    AbortReason, DocumentAddress, JoinPolicy, TaskOutcome, TaskRecord, TaskState, WakeReason,
};
use crate::signal;

/// The tasks that have not ended, as they are after every admitted commit.
#[derive(Default)]
pub(crate) struct Work {
    live: BTreeMap<TaskId, Live>,
    /// The tasks right below each owner.
    below: BTreeMap<TaskId, BTreeSet<TaskId>>,
    /// The tasks that are as the last process left them, until a drive takes them over.
    pub inherited: BTreeSet<TaskId>,
    /// The tasks that a drive runs, or ran when it was dropped.
    pub running: BTreeSet<TaskId>,
    /// Goes up with every commit that changes a task.
    pub version: u64,
    /// Goes up with every commit that changes a submission.
    pub submissions: u64,
    pub watchers: Watchers,
}

pub(crate) struct Live {
    pub record: Rc<TaskRecord>,
    pub place: Rc<Place>,
    /// The last commit that changed the record.
    pub commit: u64,
    /// The task's own documents, which are retired when it ends.
    pub documents: Vec<(DocumentAddress, DocumentId)>,
    pub watchers: Watchers,
}

/// Where a task is in the tree of tasks and conversations. It never changes while the task lives:
/// an owner ends only after all the work below it.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Place {
    /// The nearest owner that lives, through conversations and tasks that ended. It ends after
    /// this task, and an abort of it aborts this task. Background work has none.
    pub above: Option<TaskId>,
    /// Every conversation that this task is inside of.
    pub inside: Vec<Inside>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Inside {
    pub conversation: ConversationId,
    /// There is background work between the two, which the conversation does not wait for.
    pub background: bool,
}

impl Place {
    pub fn keeps_busy(&self, conversation: ConversationId) -> bool {
        self.inside
            .iter()
            .any(|inside| inside.conversation == conversation && !inside.background)
    }

    pub fn keeps_session_busy(&self) -> bool {
        self.inside.last().is_some_and(|root| !root.background)
    }

    pub fn is_inside(&self, conversation: ConversationId) -> bool {
        self.inside
            .iter()
            .any(|inside| inside.conversation == conversation)
    }
}

/// Those who wait for a change.
#[derive(Default)]
pub(crate) struct Watchers(RefCell<Vec<Weak<Watcher>>>);

/// One who waits, until this is dropped.
#[derive(Default)]
pub(crate) struct Watcher(RefCell<Option<Waker>>);

impl Watchers {
    pub fn add(&self, watcher: &Rc<Watcher>, waker: &Waker) {
        let known = watcher.0.replace(Some(waker.clone()));
        if known.is_none() {
            let mut watchers = self.0.borrow_mut();
            if watchers.len() == watchers.capacity() {
                watchers.retain(|watcher| watcher.strong_count() > 0);
            }
            watchers.push(Rc::downgrade(watcher));
        }
    }

    pub fn any(&self) -> bool {
        let watchers = self.0.borrow();
        watchers.iter().any(|watcher| watcher.strong_count() > 0)
    }

    pub fn wake(&self) {
        let watchers = self.0.take().into_iter();
        let present = watchers.filter_map(|watcher| watcher.upgrade());
        let wakers = present.filter_map(|watcher| watcher.0.take());
        wakers.for_each(Waker::wake);
    }
}

/// A task that can run now, and why if it waited or slept.
pub(crate) struct Ready {
    pub wake: Option<WakeReason>,
}

impl Work {
    pub fn live(&self) -> &BTreeMap<TaskId, Live> {
        &self.live
    }

    pub fn live_mut(&mut self, id: TaskId) -> Option<&mut Live> {
        self.live.get_mut(&id)
    }

    pub fn insert(&mut self, id: TaskId, live: Live) {
        if let Some(above) = live.place.above {
            self.below.entry(above).or_default().insert(id);
        }
        self.live.insert(id, live);
    }

    pub fn remove(&mut self, id: TaskId) -> Option<Live> {
        let live = self.live.remove(&id)?;
        if let Some(above) = live.place.above
            && let Some(below) = self.below.get_mut(&above)
        {
            below.remove(&id);
            if below.is_empty() {
                self.below.remove(&above);
            }
        }
        Some(live)
    }

    pub fn below(&self, id: TaskId) -> impl Iterator<Item = TaskId> {
        self.below.get(&id).into_iter().flatten().copied()
    }

    pub fn ready(&self, record: &TaskRecord, now: u64) -> Option<Ready> {
        let ended = |id: &TaskId| !self.live.contains_key(id);
        match &record.state {
            TaskState::Completing { .. } | TaskState::Terminal { .. } => None,
            _ if record.abort_requested => {
                let last = self.below(record.id).next().is_none();
                last.then_some(Ready { wake: None })
            }
            TaskState::Running { .. } => None,
            TaskState::Pending { wake, .. } => Some(Ready { wake: wake.clone() }),
            TaskState::Waiting { on, policy, .. } => {
                let ended: Vec<TaskId> = on.iter().copied().filter(ended).collect();
                let enough = match policy {
                    JoinPolicy::Any => !ended.is_empty() || on.is_empty(),
                    JoinPolicy::FailFast | JoinPolicy::AllSettled => ended.len() == on.len(),
                };
                let wake = Some(WakeReason::Tasks { ended });
                enough.then_some(Ready { wake })
            }
            TaskState::Sleeping { until, signals, .. } => {
                let signals = signals.as_deref().unwrap_or_default();
                let due = until.is_some_and(|until| until <= now);
                let wake = match signals.iter().find(|key| signal::unused(record, key)) {
                    Some(key) => WakeReason::Signal(key.clone()),
                    None if !due => return None,
                    None if signals.is_empty() => WakeReason::Time,
                    None => WakeReason::Expired,
                };
                Some(Ready { wake: Some(wake) })
            }
        }
    }

    /// When the next sleep ends, of the tasks that count.
    pub fn next_wake(&self, counts: impl Fn(TaskId) -> bool) -> Option<u64> {
        let until = |live: &Live| match live.record.state {
            TaskState::Sleeping { until, .. } if !live.record.abort_requested => until,
            _ => None,
        };
        let counted = self.live.iter().filter(|(id, _)| counts(**id));
        counted.filter_map(|(_, live)| until(live)).min()
    }

    pub fn wake_everyone(&self) {
        self.watchers.wake();
        self.live.values().for_each(|live| live.watchers.wake());
    }
}

/// Why the work below a task is aborted: the task is, or it ended without completing and only
/// waits for that work.
pub(crate) fn aborts_below(record: &TaskRecord) -> Option<Option<AbortReason>> {
    match &record.state {
        TaskState::Completing { outcome } if !completed(outcome) => Some(None),
        _ => record.abort_requested.then_some(record.abort_reason),
    }
}

pub(crate) fn completed(outcome: &TaskOutcome) -> bool {
    matches!(outcome, TaskOutcome::Completed { .. })
}

pub(crate) fn outcome(record: &TaskRecord) -> Option<&TaskOutcome> {
    match &record.state {
        TaskState::Completing { outcome } | TaskState::Terminal { outcome } => Some(outcome),
        _ => None,
    }
}

pub(crate) fn ended(record: &TaskRecord) -> bool {
    matches!(record.state, TaskState::Terminal { .. })
}
