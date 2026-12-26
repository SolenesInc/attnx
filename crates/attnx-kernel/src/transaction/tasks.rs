use std::collections::btree_map::Entry;
use std::collections::{BTreeSet, HashSet, VecDeque};
use std::rc::Rc;

use indexmap::IndexMap;
use serde_json::Value;

use super::{Open, PAGE, Tx, rejected};
use crate::batch::Write;
use crate::ids::{ConversationId, DocumentId, TaskId};
use crate::records::{
    AbortReason, DocumentAddress, JoinPolicy, Lifetime, Point, Scope, SignalKey, SubmissionRecord,
    TaskOutcome, TaskRecord, TaskState, TaskStatus, WakeReason,
};
use crate::session::SessionError;
use crate::signal::{self, Delivery, Held, Signal, SubmissionSettled};
use crate::storage::{DocumentQuery, TaskQuery};
use crate::task::{Migrated, Step, Task, TaskOwner, checkpoint as at, json, strict_json};
use crate::work::{Inside, Live, Place, Ready, Watchers, aborts_below, completed, ended, outcome};

const LIVE: [TaskStatus; 5] = [
    TaskStatus::Pending,
    TaskStatus::Running,
    TaskStatus::Waiting,
    TaskStatus::Sleeping,
    TaskStatus::Completing,
];

/// A task that this commit changes.
pub(crate) struct Staged {
    pub record: Rc<TaskRecord>,
    pub place: Rc<Place>,
}

impl Tx<'_> {
    pub async fn task(&self, id: TaskId) -> Result<Option<Rc<TaskRecord>>, SessionError> {
        if let Some(live) = self.live(id) {
            return Ok(Some(live));
        }
        let on_the_way = self.session.on_the_way(|write| match write {
            Write::Task(record) if record.id == id => Some(record.clone()),
            _ => None,
        });
        let found = match on_the_way {
            Some(record) => Some(*record),
            None => self.session.read(|records| records.task(id)).await?,
        };
        Ok(found.map(Rc::new))
    }

    pub async fn create_task<T: Task>(
        &mut self,
        owner: TaskOwner,
        input: T::Input,
    ) -> Result<TaskId, SessionError> {
        self.create::<T>(owner, input, false).await
    }

    /// Creates a task whose owner waits for it only while this process lives. After a restart the
    /// task is aborted, with `AbortReason::Restart`.
    pub async fn create_task_for_now<T: Task>(
        &mut self,
        owner: TaskOwner,
        input: T::Input,
    ) -> Result<TaskId, SessionError> {
        self.create::<T>(owner, input, true).await
    }

    async fn create<T: Task>(
        &mut self,
        owner: TaskOwner,
        input: T::Input,
        abandon_on_restart: bool,
    ) -> Result<TaskId, SessionError> {
        let (conversation_id, owner, background) = match owner {
            TaskOwner::Conversation(conversation) => (conversation, None, false),
            TaskOwner::Background(conversation) => (conversation, None, true),
            TaskOwner::Task(id) => (self.owner_conversation(id).await?, Some(id), false),
        };
        self.require_conversation(conversation_id).await?;
        let checkpoint = json::<T, _>(T::start(&input))?;
        let record = TaskRecord {
            id: self.session.mint().await?,
            conversation_id,
            kind: T::KIND.into(),
            version: T::VERSION,
            input: json::<T, _>(input)?,
            state: TaskState::Pending {
                checkpoint,
                wake: None,
            },
            owner,
            background,
            abort_requested: false,
            abort_reason: None,
            abandon_on_restart,
            started_at: None,
            ended_at: None,
            restarts: None,
            memos: None,
        };
        let id = record.id;
        let place = Rc::new(self.place(&record).await?);
        self.owners.extend(owner);
        let record = Rc::new(record);
        self.tasks.insert(id, Staged { record, place });
        Ok(id)
    }

    pub(super) async fn owner_conversation(
        &self,
        owner: TaskId,
    ) -> Result<ConversationId, SessionError> {
        let owner = self.task(owner).await?.ok_or_else(|| no_task(owner))?;
        Ok(owner.conversation_id)
    }

    /// Asks a task to end. Everything below it ends first, then its own abort handler runs.
    /// Returns whether the task still lives.
    pub async fn abort_task(&mut self, id: TaskId) -> Result<bool, SessionError> {
        let task = self.task(id).await?.ok_or_else(|| no_task(id))?;
        if ended(&task) {
            return Ok(false);
        }
        self.mark(id, None);
        Ok(true)
    }

    /// Asks every task inside the conversation to end, and returns them. Background work goes on
    /// unless `background` asks for it too.
    pub fn abort_conversation(&mut self, id: ConversationId, background: bool) -> Vec<TaskId> {
        let inside: Vec<TaskId> = self
            .all_live()
            .into_iter()
            .filter(|(_, place)| match background {
                true => place.is_inside(id),
                false => place.keeps_busy(id),
            })
            .map(|(task, _)| task)
            .collect();
        inside.iter().for_each(|task| {
            self.mark(*task, None);
        });
        inside
    }

    /// The conversations that have a task which has not ended, in the background too.
    pub fn conversations_at_work(&self) -> BTreeSet<ConversationId> {
        let live = self.all_live().into_iter();
        let tasks = live.filter_map(|(id, _)| self.live(id));
        tasks.map(|task| task.conversation_id).collect()
    }

    /// Hands a value to the task. It wakes the task when it sleeps on the key, and otherwise waits
    /// for a sleep on it. Deliver again after a failure: the first value counts.
    pub async fn signal<S: Signal>(
        &mut self,
        task: TaskId,
        key: &str,
        value: &S,
    ) -> Result<Delivery, SessionError> {
        if S::NAME.contains('/') {
            return Err(rejected(format!("signal {}: its name has a /", S::NAME)));
        }
        let value = strict_json(value, &format!("signal {}", S::NAME))?;
        self.deliver(task, &S::key(key), S::VERSION, value).await
    }

    async fn deliver(
        &mut self,
        id: TaskId,
        key: &SignalKey,
        version: u32,
        value: Value,
    ) -> Result<Delivery, SessionError> {
        let Some(task) = self.task(id).await? else {
            return Ok(Delivery::NotFound);
        };
        if outcome(&task).is_some() || task.abort_requested {
            return Ok(Delivery::Closed);
        }
        match signal::held(&task, key) {
            Some(Held::Value { .. }) => return Ok(Delivery::Duplicate),
            Some(Held::Expired { .. }) => return Ok(Delivery::Closed),
            None => {}
        }
        let too_late = match &task.state {
            TaskState::Sleeping { until, signals, .. } => {
                let listed = signals.as_ref().is_some_and(|keys| keys.contains(key));
                listed && until.is_some_and(|until| until <= self.session.now())
            }
            _ => false,
        };
        let (held, delivery) = match too_late {
            true => (signal::EXPIRED, Delivery::Closed),
            false => {
                let consumed = false;
                let held = Held::Value {
                    version,
                    value,
                    consumed,
                };
                (held, Delivery::Delivered)
            }
        };
        self.edit(id, |task| signal::hold(task, key, held));
        Ok(delivery)
    }

    /// Tells the task that asked for it how the submission settled.
    pub(super) async fn notify(
        &mut self,
        submission: &SubmissionRecord,
    ) -> Result<(), SessionError> {
        let Some(notify) = &submission.notify else {
            return Ok(());
        };
        let settled = SubmissionSettled(submission.clone());
        let (task, key) = (notify.task_id, notify.key.clone());
        self.signal(task, &key, &settled).await?;
        Ok(())
    }

    /// This commit is made by the task, which must be running as `phase` says.
    pub(crate) fn act_for(&mut self, phase: &TaskRecord) -> Result<(), SessionError> {
        let id = phase.id;
        let task = self.live(id);
        let task = task.ok_or_else(|| rejected(format!("task {id} has ended")))?;
        if !matches!(task.state, TaskState::Running { .. }) {
            return Err(rejected(format!("task {id} does not run any more")));
        }
        if task.abort_requested && !phase.abort_requested {
            return Err(rejected(format!("task {id} is aborted")));
        }
        self.by = Some(id);
        Ok(())
    }

    /// Reads the tasks that the last process left.
    pub(crate) async fn inherit(&self) -> Result<(), SessionError> {
        let mut found = Vec::new();
        for status in LIVE {
            let status = Some(status);
            let query = TaskQuery {
                status,
                ..TaskQuery::default()
            };
            let mut cursor = None;
            loop {
                let page = self.read(|records| records.scan_tasks(query.clone(), PAGE, cursor));
                let page = page.await?;
                found.extend(page.items);
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }
        }
        // An owner is older than what it owns, so its place is known first.
        found.sort_by_key(|task| task.id);
        for task in found {
            let id = task.id;
            let place = Rc::new(self.place(&task).await?);
            let documents = self.stored_documents_of(id).await?;
            let live = Live {
                record: Rc::new(task),
                place,
                commit: 0,
                documents,
                watchers: Watchers::default(),
            };
            let mut work = self.session.work_mut();
            work.insert(id, live);
            work.inherited.insert(id);
        }
        Ok(())
    }

    async fn stored_documents_of(
        &self,
        id: TaskId,
    ) -> Result<Vec<(DocumentAddress, DocumentId)>, SessionError> {
        let query = DocumentQuery {
            scope: Scope::Task { task_id: id },
            at: Point::Current,
            kind: None,
        };
        let mut documents = Vec::new();
        let mut cursor = None;
        loop {
            let page = self.read(|records| records.scan_documents(query.clone(), PAGE, cursor));
            let page = page.await?;
            let found = page.items.into_iter().map(|record| record.document);
            documents.extend(found.map(|document| (document.address(), document.id)));
            cursor = page.next;
            if cursor.is_none() {
                return Ok(documents);
            }
        }
    }

    /// Takes over the tasks that the last process or a dropped drive left. Those that ran were cut
    /// off and can run again. Those that only the last process waited for are aborted.
    pub(crate) fn take_over(&mut self) {
        let (inherited, running) = {
            let mut work = self.session.work_mut();
            let inherited = std::mem::take(&mut work.inherited);
            (inherited, std::mem::take(&mut work.running))
        };
        for id in inherited.iter().chain(&running) {
            if self.runs(*id) {
                self.edit(*id, |task| {
                    task.restarts = Some(task.restarts.unwrap_or(0) + 1);
                    stop_running(task);
                });
            }
        }
        for id in inherited {
            if self.live(id).is_some_and(|task| task.abandon_on_restart) {
                self.mark(id, Some(AbortReason::Restart));
            }
        }
    }

    /// The tasks that a drive runs stop, and go on from their checkpoints in the next process.
    pub(crate) fn stop_running_tasks(&mut self) {
        let running = self.session.work().running.clone();
        running.into_iter().for_each(|id| self.stop_task(id));
    }

    /// The task stops here, and nobody holds that against it.
    pub(crate) fn stop_task(&mut self, id: TaskId) {
        if self.runs(id) {
            self.edit(id, stop_running);
        }
    }

    fn runs(&self, id: TaskId) -> bool {
        let task = self.live(id);
        task.is_some_and(|task| matches!(task.state, TaskState::Running { .. }))
    }

    pub(crate) async fn take_step<T: Task>(
        &mut self,
        id: TaskId,
        step: Step<T>,
    ) -> Result<(), SessionError> {
        let (Some(next), Some(task)) = (step.state()?, self.live(id)) else {
            return Ok(());
        };
        let parks = matches!(next, TaskState::Sleeping { .. } | TaskState::Waiting { .. });
        if parks && task.abort_requested {
            return Err(rejected(format!("task {id} is aborted, so it cannot wait")));
        }
        let mut failed_wait = Vec::new();
        match &next {
            TaskState::Running { checkpoint, .. } if at(&task) == Some(checkpoint) => return Ok(()),
            TaskState::Sleeping { until, signals, .. } => {
                let signals = signals.as_deref().unwrap_or_default();
                if until.is_none() && signals.is_empty() {
                    return Err(rejected("a sleep needs a time or a signal"));
                }
                if let Some(key) = signals.iter().find(|key| signal::used(&task, key)) {
                    let (signal, key) = (&key.signal, &key.key);
                    let used = format!("key {key} of signal {signal} served a wait already");
                    return Err(rejected(used));
                }
            }
            TaskState::Waiting { on, policy, .. }
                if self.check_wait(&task, on, *policy).await? =>
            {
                failed_wait.clone_from(on);
            }
            _ => {}
        }
        self.edit(id, |task| {
            task.restarts = None;
            task.state = next;
        });
        self.abort_rest(failed_wait);
        Ok(())
    }

    /// Returns whether the wait has failed already, so that the rest of it is aborted.
    async fn check_wait(
        &self,
        task: &TaskRecord,
        on: &[TaskId],
        policy: JoinPolicy,
    ) -> Result<bool, SessionError> {
        let mut failed = false;
        for id in on {
            let other = self.task(*id).await?.ok_or_else(|| no_task(*id))?;
            if policy == JoinPolicy::FailFast && other.owner != Some(task.id) {
                return Err(rejected(format!(
                    "task {} does not own task {id}, so it cannot wait for it with failFast",
                    task.id
                )));
            }
            failed |= outcome(&other).is_some_and(|outcome| !completed(outcome));
        }
        match self.waits_for(task.id, on) {
            Some(through) => Err(rejected(format!(
                "task {} would wait for itself through task {through}",
                task.id
            ))),
            None => Ok(failed && policy == JoinPolicy::FailFast),
        }
    }

    /// The task in `on` that cannot end before `waiter` does.
    fn waits_for(&self, waiter: TaskId, on: &[TaskId]) -> Option<TaskId> {
        let mut seen = HashSet::new();
        on.iter().copied().find(|first| {
            let mut next = vec![*first];
            while let Some(id) = next.pop() {
                if id == waiter {
                    return true;
                }
                if !seen.insert(id) {
                    continue;
                }
                let Some(task) = self.live(id) else {
                    continue;
                };
                if let TaskState::Waiting { on, .. } = &task.state
                    && !task.abort_requested
                {
                    next.extend(on);
                }
                next.extend(self.below(id));
            }
            false
        })
    }

    pub(crate) fn memo(
        &mut self,
        id: TaskId,
        name: &str,
        candidate: Value,
    ) -> Result<Value, SessionError> {
        let task = self.live(id).ok_or_else(|| no_task(id))?;
        let known = task.memos.as_ref().and_then(|memos| memos.get(name));
        if let Some(known) = known {
            return Ok(known.clone());
        }
        self.edit(id, |task| {
            let memos = task.memos.get_or_insert_with(IndexMap::new);
            memos.insert(name.into(), candidate.clone());
        });
        Ok(candidate)
    }

    /// Writes an outcome that the task did not commit itself.
    pub(crate) fn end_task(&mut self, id: TaskId, outcome: TaskOutcome) {
        self.edit(id, |task| {
            task.restarts = None;
            task.state = TaskState::Terminal { outcome };
        });
    }

    pub(crate) fn ready(&self, id: TaskId) -> Option<(Rc<TaskRecord>, Ready)> {
        let task = self.live(id)?;
        let ready = self.session.work().ready(&task, self.session.now())?;
        Some((task, ready))
    }

    /// Lets a task that is ready run.
    pub(crate) fn start_task(&mut self, id: TaskId, Ready { wake }: Ready) {
        self.edit(id, |task| {
            match (&wake, &task.state) {
                (Some(WakeReason::Signal(key)), _) => signal::consume(task, key),
                (Some(WakeReason::Expired), TaskState::Sleeping { signals, .. }) => {
                    for key in signals.clone().unwrap_or_default() {
                        signal::hold(task, &key, signal::EXPIRED);
                    }
                }
                _ => {}
            }
            let checkpoint = at(task).cloned().unwrap_or_default();
            task.state = TaskState::Running { checkpoint, wake };
        });
    }

    /// Writes a task that runs as the present definition reads it.
    pub(crate) fn migrate_task(&mut self, id: TaskId, migrated: Migrated) {
        self.edit(id, |task| {
            task.version = migrated.version;
            task.input = migrated.input;
            if let TaskState::Running { checkpoint, .. } = &mut task.state {
                *checkpoint = migrated.checkpoint;
            }
        });
    }

    /// Marks the task as aborted. A request also replaces the mark of a restart.
    pub(crate) fn mark(&mut self, id: TaskId, reason: Option<AbortReason>) -> bool {
        let Some(task) = self.live(id) else {
            return false;
        };
        let known = task.abort_requested && (reason.is_some() || task.abort_reason.is_none());
        if !known {
            self.edit(id, |task| {
                task.abort_requested = true;
                task.abort_reason = reason;
                task.restarts = None;
            });
        }
        !known
    }

    /// The task as this commit leaves it so far, or none when it has ended.
    pub(crate) fn live(&self, id: TaskId) -> Option<Rc<TaskRecord>> {
        match self.tasks.get(&id) {
            Some(staged) => (!ended(&staged.record)).then(|| staged.record.clone()),
            None => {
                let work = self.session.work();
                work.live().get(&id).map(|live| live.record.clone())
            }
        }
    }

    pub(crate) fn edit(&mut self, id: TaskId, edit: impl FnOnce(&mut TaskRecord)) {
        let staged = match self.tasks.entry(id) {
            Entry::Occupied(staged) => staged.into_mut(),
            Entry::Vacant(new) => {
                let work = self.session.work();
                let Some(live) = work.live().get(&id) else {
                    return;
                };
                new.insert(Staged {
                    record: live.record.clone(),
                    place: live.place.clone(),
                })
            }
        };
        let now = self.session.now();
        let task = Rc::make_mut(&mut staged.record);
        edit(task);
        match &task.state {
            TaskState::Running { .. } => {
                task.started_at.get_or_insert(now);
            }
            TaskState::Completing { .. } => task.memos = None,
            TaskState::Terminal { .. } => {
                task.memos = None;
                task.ended_at = Some(now);
            }
            _ => {}
        }
    }

    fn all_live(&self) -> Vec<(TaskId, Rc<Place>)> {
        let work = self.session.work();
        let known = work.live().iter().map(|(id, live)| (*id, &live.place));
        let new = self.tasks.iter().map(|(id, staged)| (*id, &staged.place));
        let new = new.filter(|(id, _)| !work.live().contains_key(id));
        known
            .chain(new)
            .filter(|(id, _)| match self.tasks.get(id) {
                Some(staged) => !ended(&staged.record),
                None => true,
            })
            .map(|(id, place)| (id, place.clone()))
            .collect()
    }

    fn below(&self, id: TaskId) -> Vec<TaskId> {
        let work = self.session.work();
        let lives = |id: &TaskId| {
            self.tasks
                .get(id)
                .is_none_or(|staged| !ended(&staged.record))
        };
        let known = work.below(id).filter(lives);
        let staged = self.tasks.iter();
        let new = staged.filter(|(child, staged)| staged.place.above == Some(id) && lives(child));
        known.chain(new.map(|(child, _)| *child)).collect()
    }

    /// Finds the task's place by walking up through owners, those that ended included.
    pub(crate) async fn place(&self, task: &TaskRecord) -> Result<Place, SessionError> {
        let mut place = Place::default();
        let mut background = task.background;
        let mut owner = task.owner;
        let mut conversation = task.conversation_id;
        loop {
            let above = match owner {
                Some(owner) => owner,
                None => {
                    place.inside.push(Inside {
                        conversation,
                        background,
                    });
                    let record = self.conversation(conversation).await?;
                    match record.and_then(|record| record.owner) {
                        Some(owner) => owner.task_id,
                        None => return Ok(place),
                    }
                }
            };
            let above = self.task(above).await?.ok_or_else(|| no_task(above))?;
            if !background && place.above.is_none() && !ended(&above) {
                place.above = Some(above.id);
            }
            background |= above.background;
            owner = above.owner;
            conversation = above.conversation_id;
        }
    }

    /// New work needs an owner that can still wait for it.
    pub(super) fn check_owners(&self) -> Result<(), SessionError> {
        for owner in &self.owners {
            let refused = match self.live(*owner) {
                None => "has ended",
                Some(task) if outcome(&task).is_some() => "has ended",
                Some(task) if task.abort_requested => "is aborted",
                Some(_) => continue,
            };
            return Err(rejected(format!(
                "task {owner} {refused}, so it cannot own new work"
            )));
        }
        Ok(())
    }

    /// Adds what follows from the changes to tasks, so that one commit holds a change and its
    /// consequences: an owner ends after the work below it, and an abort reaches all of that work.
    pub(super) fn follow_through(&mut self) {
        let mut changed: VecDeque<TaskId> = self.tasks.keys().copied().collect();
        while let Some(id) = changed.pop_front() {
            let above = self.tasks[&id].place.above;
            let above = above.and_then(|above| self.live(above));
            if let Some(reason) = above.and_then(|above| aborts_below(&above)) {
                self.mark(id, reason);
            }
            let below = self.below(id);
            self.hold_or_end(id, !below.is_empty());
            let staged = &self.tasks[&id];
            let (task, above) = (staged.record.clone(), staged.place.above);
            if let Some(reason) = aborts_below(&task) {
                changed.extend(below.into_iter().filter(|child| self.mark(*child, reason)));
            }
            if outcome(&task).is_some_and(|outcome| !completed(outcome)) {
                changed.extend(self.fail_wait_on(&task));
            }
            if let (true, Some(above)) = (ended(&task), above) {
                let waits = self.live(above);
                let waits = waits.is_some_and(|above| outcome(&above).is_some());
                if waits && self.below(above).is_empty() {
                    self.hold_or_end(above, false);
                    changed.push_back(above);
                }
            }
        }
    }

    fn hold_or_end(&mut self, id: TaskId, has_work_below: bool) {
        let state = self
            .tasks
            .get(&id)
            .map(|staged| staged.record.state.clone());
        let state = state.or_else(|| self.live(id).map(|task| task.state.clone()));
        let next = match state {
            Some(TaskState::Terminal { outcome }) if has_work_below => {
                TaskState::Completing { outcome }
            }
            Some(TaskState::Completing { outcome }) if !has_work_below => {
                TaskState::Terminal { outcome }
            }
            _ => return,
        };
        self.edit(id, |task| {
            task.state = next;
            task.ended_at = None;
        });
    }

    /// Aborts the rest of a failFast wait on a task that did not complete. Only its owner can wait so.
    fn fail_wait_on(&mut self, task: &TaskRecord) -> Vec<TaskId> {
        let owner = task.owner.and_then(|owner| self.live(owner));
        match owner.as_deref().map(|owner| &owner.state) {
            Some(TaskState::Waiting {
                on,
                policy: JoinPolicy::FailFast,
                ..
            }) if on.contains(&task.id) => self.abort_rest(on.clone()),
            _ => Vec::new(),
        }
    }

    /// Aborts what is left of a wait after one of its tasks failed. One that failed needs no mark:
    /// its outcome already aborts the work below it.
    fn abort_rest(&mut self, wait: Vec<TaskId>) -> Vec<TaskId> {
        let mut marked = wait;
        marked.retain(|id| {
            let task = self.live(*id);
            task.is_some_and(|task| outcome(&task).is_none_or(completed)) && self.mark(*id, None)
        });
        marked
    }

    /// Documents of a task end with it.
    pub(super) fn retire_documents_of_ended_tasks(&mut self) {
        let done: Vec<TaskId> = self
            .tasks
            .iter()
            .filter(|(_, staged)| ended(&staged.record))
            .map(|(id, _)| *id)
            .collect();
        for id in done {
            for open in self.documents.values_mut() {
                let new = matches!(open, Open::Created(document, _)
                    if document.lifetime == Lifetime::Task(id));
                if new {
                    *open = Open::Absent;
                }
            }
            let work = self.session.work();
            let stored = work.live().get(&id).map(|live| live.documents.clone());
            drop(work);
            for (address, document) in stored.unwrap_or_default() {
                if !self.retired.contains(&document) {
                    self.retired.push(document);
                    self.documents.insert(address, Open::Absent);
                }
            }
        }
    }
}

fn no_task(id: TaskId) -> SessionError {
    rejected(format!("task {id} does not exist"))
}

fn stop_running(task: &mut TaskRecord) {
    if let TaskState::Running { checkpoint, wake } = &task.state {
        task.state = TaskState::Pending {
            checkpoint: checkpoint.clone(),
            wake: wake.clone(),
        };
    }
}
