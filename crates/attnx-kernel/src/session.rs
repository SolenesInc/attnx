use std::cell::{Ref, RefCell, RefMut};
use std::collections::{BTreeMap, HashMap};
use std::future::poll_fn;
use std::rc::Rc;
use std::task::Poll;

use futures::FutureExt;
use futures::future::{LocalBoxFuture, Shared};
use serde_json::Value;

use crate::batch::{Batch, Write};
use crate::document::{self, Document};
use crate::ids::{ConversationId, ROOT_CONVERSATION, RawId, SubmissionId, TaskId};
use crate::line::Line;
use crate::records::{
    ConversationRecord, DocumentAddress, NewDocument, Point, Scope, SubmissionRecord, TaskOutcome,
    TaskRecord, TaskState,
};
use crate::storage::{Call, Records, Storage, StorageError, Stored};
use crate::transaction::{Staged, Tx};
use crate::work::{Live, Watchers, Work};

/// How long a document that nobody uses stays in memory. pi-durable keeps them as long.
const DOCUMENT_IDLE_MS: u64 = 10 * 60 * 1000;
/// Commits that may wait for storage before the line does too. pi-durable lets as many wait.
const COMMITS_WAITING: usize = 256;

/// The time of the host.
pub trait Clock {
    /// Milliseconds since 1970.
    fn now(&self) -> u64;

    /// Resolves once `now` reaches the time, or later.
    fn sleep_until(&self, time: u64) -> LocalBoxFuture<'static, ()>;
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SessionError {
    /// The session has ended, because storage failed. Whether this commit is stored is unknown.
    /// Open the session again to go on from what is stored.
    #[error("the session has failed: {0}")]
    Failed(String),
    #[error("the session is closed")]
    Closed,
    /// Nothing was stored, and the session goes on.
    #[error("{0}")]
    Rejected(String),
}

/// One line of atomic commits over everything that an agent remembers. A clone is the same session.
/// Its calls need an executor that polls them after `wake` has returned, not inside it.
#[derive(Clone)]
pub struct Session(pub(crate) Rc<Inner>);

pub(crate) struct Inner {
    storage: Rc<dyn Storage>,
    clock: Box<dyn Clock>,
    line: Line,
    /// Lets one drive of the tasks at a time through.
    pub driving: Line,
    memory: RefCell<Memory>,
    work: RefCell<Work>,
    writer: RefCell<Writer>,
}

/// The documents that the session remembers, as they are after every admitted commit.
#[derive(Default)]
struct Memory {
    documents: HashMap<DocumentAddress, Remembered>,
    next_sweep: u64,
}

struct Remembered {
    /// None when the address has no current document.
    life: Option<Rc<Life>>,
    used_at: u64,
    /// Storage gives an older answer until it holds this commit.
    commit: u64,
}

/// The current life of a document.
pub(crate) struct Life {
    pub document: NewDocument,
    pub version: u32,
    pub value: Value,
    pub changes_since_whole: usize,
}

/// Admitted commits on their way to storage. They are numbered in line order from 1.
#[derive(Default)]
struct Writer {
    /// The last commit that a caller made.
    admitted: u64,
    /// The last commit that storage holds.
    stored: u64,
    flight: Option<Flight>,
    pending: Vec<Batch>,
    /// No new commit can join. Those that asked before still run.
    closing: bool,
    ended: Option<SessionError>,
    closed: Option<Result<(), SessionError>>,
}

/// The one call that storage works on.
#[derive(Clone)]
struct Flight {
    batches: Rc<Vec<Batch>>,
    call: Shared<LocalBoxFuture<'static, Rc<Result<Stored, StorageError>>>>,
}

impl Session {
    /// Opens the session that the storage holds, or starts a new one in it. It writes nothing to a
    /// session that is there already.
    pub async fn open(
        storage: impl Storage + 'static,
        clock: impl Clock + 'static,
    ) -> Result<Self, SessionError> {
        let session = Session(Rc::new(Inner {
            storage: Rc::new(storage),
            clock: Box::new(clock),
            line: Line::default(),
            driving: Line::default(),
            memory: RefCell::default(),
            work: RefCell::default(),
            writer: RefCell::default(),
        }));
        session
            .commit(async |tx| match tx.conversation(ROOT_CONVERSATION).await? {
                Some(_) => tx.inherit().await,
                None => {
                    tx.start_session();
                    Ok::<_, SessionError>(())
                }
            })
            .await?;
        Ok(session)
    }

    /// Runs `change` and stores all that it wrote as one atomic commit, or nothing when it fails.
    ///
    /// Commits run one at a time, in the order they were asked for. While storage works on one,
    /// the next ones run and see what it wrote, and all that gather are stored in the next call.
    /// Each returns once storage holds it and all before it. Never await a model, a tool or
    /// another commit of this session in `change`: it holds up every other commit.
    ///
    /// Dropping this before `change` has returned undoes it. Dropping it later does not: the
    /// commit is stored with the next one or on `close`.
    pub async fn commit<T, E: From<SessionError>>(
        &self,
        change: impl AsyncFnOnce(&mut Tx<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        let session = &*self.0;
        session.check_open()?;
        let (outcome, admitted) = {
            let _turn = session.line.turn().await;
            session.wait_for_room().await?;
            let mut tx = Tx::new(session);
            let outcome = match change(&mut tx).await {
                Ok(value) => tx.finish().map(|()| value).map_err(E::from),
                Err(error) => Err(error),
            };
            session.forget_idle_documents();
            (outcome, session.writer.borrow().admitted)
        };
        session.stored(admitted).await?;
        outcome
    }

    /// The document as it is stored now, or none when nothing has created it.
    pub async fn snapshot<T: Document>(&self, of: T::Of) -> Result<Option<T>, SessionError> {
        let session = &*self.0;
        let place = T::place(of);
        session.check_open()?;
        let (life, admitted) = {
            let _turn = session.line.turn().await;
            session.check()?;
            let life = session.life(&place.address(T::KIND)).await?;
            (life, session.writer.borrow().admitted)
        };
        session.stored(admitted).await?;
        life.map(|life| document::read(life.document.lifetime, &place, life.version, &life.value))
            .transpose()
    }

    /// Reads what is stored. Commits that are not stored yet do not show, and hold up the answer
    /// only when storage works on them, because a crash could still take them back.
    pub async fn read<T>(
        &self,
        read: impl for<'a> FnOnce(&'a dyn Records) -> Call<'a, T>,
    ) -> Result<T, SessionError> {
        let session = &*self.0;
        session.check_open()?;
        let found = session.read(read).await?;
        let in_flight = session.writer.borrow().last_in_flight();
        session.stored(in_flight).await?;
        Ok(found)
    }

    /// Waits until the task has ended, and returns how.
    pub async fn wait_for_task(&self, id: TaskId) -> Result<TaskOutcome, SessionError> {
        self.0.task_until(id, |live| live.is_none()).await?;
        self.0.all_stored().await?;
        let task = self.0.read(|records| records.task(id)).await?;
        match task.map(|task| task.state) {
            Some(TaskState::Terminal { outcome }) => Ok(outcome),
            _ => Err(SessionError::Rejected(format!("task {id} does not exist"))),
        }
    }

    /// Waits until no work is left inside the conversation, or in the whole session. Background
    /// work does not count.
    pub async fn wait_until_idle(
        &self,
        conversation: Option<ConversationId>,
    ) -> Result<(), SessionError> {
        let busy = |live: &Live| match conversation {
            Some(conversation) => live.place.keeps_busy(conversation),
            None => live.place.keeps_session_busy(),
        };
        let idle = |work: &Work| !work.live().values().any(busy);
        self.0.work_until(idle).await?;
        self.0.all_stored().await
    }

    /// The task as storage holds it now, or none when it has ended.
    pub(crate) async fn stored_task(
        &self,
        id: TaskId,
    ) -> Result<Option<Rc<TaskRecord>>, SessionError> {
        let session = &*self.0;
        session.check()?;
        let live = session
            .work()
            .live()
            .get(&id)
            .map(|live| (live.record.clone(), live.commit));
        let Some((record, commit)) = live else {
            session.all_stored().await?;
            return Ok(None);
        };
        session.stored(commit).await?;
        Ok(Some(record))
    }

    /// Stores every commit asked for before, ends the session, and frees its storage, also after a
    /// failure. From the call on, the session takes no new commit. Tasks that run stop, and go on
    /// from their checkpoints in the next process. Close again when this was dropped before it
    /// returned.
    pub async fn close(&self) -> Result<(), SessionError> {
        let session = &*self.0;
        session.writer.borrow_mut().closing = true;
        let _turn = session.line.turn().await;
        if let Some(closed) = session.writer.borrow().closed.clone() {
            return closed;
        }
        let mut tx = Tx::new(session);
        tx.stop_running_tasks();
        let stopped = tx.finish();
        let stored = stopped.and(session.all_stored().await);
        session.end(SessionError::Closed);
        let freed = session.storage.close();
        let freed = freed.map_err(|error| SessionError::Failed(error.to_string()));
        let closed = stored.and(freed);
        session.writer.borrow_mut().closed = Some(closed.clone());
        closed
    }
}

impl Inner {
    pub fn check_open(&self) -> Result<(), SessionError> {
        self.check()?;
        match self.writer.borrow().closing {
            true => Err(SessionError::Closed),
            false => Ok(()),
        }
    }

    pub fn check(&self) -> Result<(), SessionError> {
        self.writer.borrow().ended.clone().map_or(Ok(()), Err)
    }

    pub async fn read<'a, T>(
        &'a self,
        read: impl FnOnce(&'a dyn Records) -> Call<'a, T>,
    ) -> Result<T, SessionError> {
        read(&*self.storage)
            .await
            .map_err(|error| self.failed(error))
    }

    pub async fn mint<T: From<RawId>>(&self) -> Result<T, SessionError> {
        let id = self.storage.mint_id().await;
        id.map(T::from).map_err(|error| self.failed(error))
    }

    fn failed(&self, error: StorageError) -> SessionError {
        match error {
            StorageError::Request(message) => SessionError::Rejected(message),
            StorageError::Failed(message) => self.end(SessionError::Failed(message)),
        }
    }

    /// Ends the session. The first reason is the one that everyone hears of.
    fn end(&self, why: SessionError) -> SessionError {
        let why = self.writer.borrow_mut().ended.get_or_insert(why).clone();
        self.work.borrow().wake_everyone();
        why
    }

    pub fn now(&self) -> u64 {
        self.clock.now()
    }

    pub fn sleep_until(&self, time: u64) -> LocalBoxFuture<'static, ()> {
        self.clock.sleep_until(time)
    }

    pub fn work(&self) -> Ref<'_, Work> {
        self.work.borrow()
    }

    pub fn work_mut(&self) -> RefMut<'_, Work> {
        self.work.borrow_mut()
    }

    pub async fn work_until(&self, done: impl Fn(&Work) -> bool) -> Result<(), SessionError> {
        let watcher = Rc::default();
        poll_fn(|context| {
            self.check()?;
            let work = self.work();
            if done(&work) {
                return Poll::Ready(Ok(()));
            }
            work.watchers.add(&watcher, context.waker());
            Poll::Pending
        })
        .await
    }

    /// Waits for a change to a task. A task that has ended does not change any more.
    pub async fn task_until(
        &self,
        id: TaskId,
        done: impl Fn(Option<&Live>) -> bool,
    ) -> Result<(), SessionError> {
        let watcher = Rc::default();
        poll_fn(|context| {
            self.check()?;
            let work = self.work();
            let live = work.live().get(&id);
            if done(live) {
                return Poll::Ready(Ok(()));
            }
            if let Some(live) = live {
                live.watchers.add(&watcher, context.waker());
            }
            Poll::Pending
        })
        .await
    }

    /// The newest record that a commit on its way to storage wrote.
    pub fn on_the_way<T>(&self, find: impl Fn(&Write) -> Option<T>) -> Option<T> {
        let writer = self.writer.borrow();
        let flying = writer.flight.iter().flat_map(|flight| &*flight.batches);
        flying.chain(&writer.pending).flatten().rev().find_map(find)
    }

    pub async fn conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, SessionError> {
        let on_the_way = self.on_the_way(|write| match write {
            Write::Conversation(record) if record.id == id => Some(record.clone()),
            _ => None,
        });
        match on_the_way {
            Some(record) => Ok(Some(record)),
            None => self.read(|records| records.conversation(id)).await,
        }
    }

    pub async fn submission(
        &self,
        id: SubmissionId,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        let on_the_way = self.on_the_way(|write| match write {
            Write::Submission(record) if record.id == id => Some(record.clone()),
            _ => None,
        });
        match on_the_way {
            Some(record) => Ok(Some(record)),
            None => self.read(|records| records.submission(id)).await,
        }
    }

    /// The current document at the address, as the last admitted commit left it. Ask on the line.
    pub async fn life(&self, address: &DocumentAddress) -> Result<Option<Rc<Life>>, SessionError> {
        let used_at = self.clock.now();
        if let Some(known) = self.memory.borrow_mut().documents.get_mut(address) {
            known.used_at = used_at;
            return Ok(known.life.clone());
        }
        let copied = self.on_the_way(|write| match write {
            Write::CopyDocument { document, .. } => (document.address() == *address).then_some(()),
            _ => None,
        });
        if copied.is_some() {
            self.all_stored().await?;
        }
        let record = self
            .read(|records| records.find_document(address, Point::Current))
            .await?;
        let life = match record {
            Some(record) => Some(Rc::new(self.stored_life(record.document).await?)),
            None => None,
        };
        let remembered = Remembered {
            life: life.clone(),
            used_at,
            commit: 0,
        };
        let documents = &mut self.memory.borrow_mut().documents;
        documents.insert(address.clone(), remembered);
        Ok(life)
    }

    async fn stored_life(&self, document: NewDocument) -> Result<Life, SessionError> {
        let id = document.id;
        let stored = self
            .read(|records| records.document(id, Point::Current))
            .await?
            .ok_or_else(|| {
                let missing = format!("storage lost the content of document {id}");
                self.failed(StorageError::Failed(missing))
            })?;
        Ok(Life {
            document,
            version: stored.version,
            value: stored.value,
            changes_since_whole: stored.deltas_since_base,
        })
    }

    /// Puts a commit on the way to storage. From now on the session can only go on with it or fail.
    pub fn admit(
        &self,
        batch: Batch,
        documents: Vec<(DocumentAddress, Option<Rc<Life>>)>,
        tasks: BTreeMap<TaskId, Staged>,
    ) {
        if batch.is_empty() {
            return;
        }
        let used_at = self.clock.now();
        let mut memory = self.memory.borrow_mut();
        let mut writer = self.writer.borrow_mut();
        for write in &batch {
            if let Write::CopyDocument { document, .. } = write {
                memory.documents.remove(&document.address());
            }
        }
        writer.pending.push(batch);
        writer.admitted += 1;
        let commit = writer.admitted;
        self.work.borrow_mut().admit(commit, tasks, &documents);
        memory
            .documents
            .extend(documents.into_iter().map(|(address, life)| {
                let remembered = Remembered {
                    life,
                    used_at,
                    commit,
                };
                (address, remembered)
            }));
    }

    fn forget_idle_documents(&self) {
        let now = self.clock.now();
        let mut memory = self.memory.borrow_mut();
        if now < memory.next_sweep {
            return;
        }
        memory.next_sweep = now + DOCUMENT_IDLE_MS / 10;
        let stored = self.writer.borrow().stored;
        memory.documents.retain(|_, remembered| {
            remembered.commit > stored || now < remembered.used_at + DOCUMENT_IDLE_MS
        });
    }

    /// Returns once storage holds every admitted commit. On the line no other can join them.
    pub async fn all_stored(&self) -> Result<(), SessionError> {
        let admitted = self.writer.borrow().admitted;
        self.stored(admitted).await
    }

    /// Holds up the line while too many commits wait. Those whose callers left could pile up
    /// without an end.
    async fn wait_for_room(&self) -> Result<(), SessionError> {
        self.check()?;
        while self.writer.borrow().pending.len() >= COMMITS_WAITING {
            let next = self.writer.borrow().stored + 1;
            self.stored(next).await?;
        }
        Ok(())
    }

    async fn stored(&self, commit: u64) -> Result<(), SessionError> {
        loop {
            let flight = {
                let mut writer = self.writer.borrow_mut();
                if commit <= writer.stored {
                    return Ok(());
                }
                match (&writer.flight, &writer.ended) {
                    (None, Some(ended)) => return Err(ended.clone()),
                    _ => writer.fly(&self.storage),
                }
            };
            let outcome = flight.call.clone().await;
            let landed = self.writer.borrow_mut().land(&flight, &outcome);
            if let Err(failure) = landed {
                self.end(SessionError::Failed(failure));
            }
        }
    }
}

impl Writer {
    fn last_in_flight(&self) -> u64 {
        let flying = self
            .flight
            .as_ref()
            .map_or(0, |flight| flight.batches.len());
        self.stored + flying as u64
    }

    fn fly(&mut self, storage: &Rc<dyn Storage>) -> Flight {
        let pending = &mut self.pending;
        let flight = self.flight.get_or_insert_with(|| {
            let batches = Rc::new(std::mem::take(pending));
            let (storage, sent) = (storage.clone(), batches.clone());
            let call = async move { Rc::new(storage.commit(&sent).await) };
            Flight {
                batches,
                call: call.boxed_local().shared(),
            }
        });
        flight.clone()
    }

    /// Everyone who waited for the call reports it. The first one counts.
    fn land(
        &mut self,
        landed: &Flight,
        outcome: &Result<Stored, StorageError>,
    ) -> Result<(), String> {
        let current = |flight: &mut Flight| Rc::ptr_eq(&flight.batches, &landed.batches);
        if self.flight.take_if(current).is_none() {
            return Ok(());
        }
        let Stored { seqs, refused } = outcome.as_ref().map_err(ToString::to_string)?;
        self.stored += seqs.len() as u64;
        match refused {
            Some(refusal) => Err(refusal.to_string()),
            None if seqs.len() == landed.batches.len() => Ok(()),
            None => Err("storage did not store every commit".into()),
        }
    }
}

impl Work {
    fn admit(
        &mut self,
        commit: u64,
        tasks: BTreeMap<TaskId, Staged>,
        documents: &[(DocumentAddress, Option<Rc<Life>>)],
    ) {
        if !tasks.is_empty() {
            self.version += 1;
            self.watchers.wake();
        }
        for (id, staged) in tasks {
            let (documents, watchers) = match self.remove(id) {
                Some(live) => (live.documents, live.watchers),
                None => (Vec::new(), Watchers::default()),
            };
            watchers.wake();
            if !matches!(staged.record.state, TaskState::Terminal { .. }) {
                let live = Live {
                    record: staged.record,
                    place: staged.place,
                    commit,
                    documents,
                    watchers,
                };
                self.insert(id, live);
            }
        }
        for (address, life) in documents {
            if let Scope::Task { task_id } = address.scope
                && let Some(live) = self.live_mut(task_id)
            {
                live.documents.retain(|(known, _)| known != address);
                let id = life.as_ref().map(|life| life.document.id);
                live.documents.extend(id.map(|id| (address.clone(), id)));
            }
        }
    }
}
