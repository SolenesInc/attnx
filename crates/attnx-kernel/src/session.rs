use std::cell::{Ref, RefCell, RefMut};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::poll_fn;
use std::rc::Rc;
use std::task::Poll;

use futures::FutureExt;
use futures::future::{LocalBoxFuture, Shared};
use serde_json::Value;

use crate::batch::{Batch, Write};
use crate::document::{self, Document, Draft};
use crate::ids::{ConversationId, DocumentId, RawId, SubmissionId, TaskId};
use crate::line::Line;
use crate::records::{
    ConversationRecord, DocumentAddress, History, LatestFork, Lifetime, NewDocument, Point, Scope,
    SubmissionRecord, SubmissionStatus, TaskOutcome, TaskRecord, TaskState,
};
use crate::storage::{
    Call, ConversationQuery, PruneOutcome, PruneRequest, Records, Storage, StorageError, Stored,
};
use crate::transaction::{Staged, Tx};
use crate::watch::Watch;
use crate::work::{Live, Watcher, Watchers, Work};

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

/// How long storage took to store the commits that had gathered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageCall {
    pub commits: usize,
    pub milliseconds: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SessionError {
    /// The session has ended, because storage failed. Whether this commit is stored is unknown.
    /// Open the session again to go on from what is stored.
    #[error("the session has failed: {0}")]
    Failed(String),
    /// The session has ended because its SQLite database is corrupt.
    #[error("the session database is corrupt: {0}")]
    Corrupt(String),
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
    clock: Rc<dyn Clock>,
    line: Line,
    /// Lets one drive of the tasks at a time through.
    pub driving: Line,
    memory: RefCell<Memory>,
    work: RefCell<Work>,
    writer: RefCell<Writer>,
    changes: RefCell<Changes>,
}

/// Durable conversation-level change tracking for session-wide and per-conversation watchers.
/// Never wakes on ephemeral `Session::show` updates.
#[derive(Default)]
struct Changes {
    seq: u64,
    structure_seq: u64,
    commit: u64,
    conversations: BTreeMap<ConversationId, u64>,
    entries: BTreeMap<ConversationId, u64>,
    documents: BTreeMap<(ConversationId, String), u64>,
    watchers: Watchers,
    entry_watchers: HashMap<ConversationId, Watchers>,
}

/// Durable changes observed across the session since the previous `ChangeWatch::next`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SessionChanges {
    /// Conversations that were created, pruned, appended an entry, or changed a watched document.
    pub conversations: BTreeSet<ConversationId>,
    /// True when conversations were created or pruned.
    pub structure_changed: bool,
}

/// Watches durable conversation, entry, and selected conversation-scoped document changes across
/// the whole session.
pub struct ChangeWatch {
    session: Session,
    document_kinds: BTreeSet<String>,
    seen_seq: u64,
    seen_structure: u64,
    watcher: Rc<Watcher>,
}

impl ChangeWatch {
    fn new(session: Session, document_kinds: &[&str]) -> Self {
        let (seen_seq, seen_structure) = {
            let changes = session.0.changes.borrow();
            (changes.seq, changes.structure_seq)
        };
        Self {
            session,
            document_kinds: document_kinds
                .iter()
                .map(|&kind| kind.to_string())
                .collect(),
            seen_seq,
            seen_structure,
            watcher: Rc::default(),
        }
    }

    /// Waits until at least one durable commit or prune matches this watch, then returns the
    /// affected conversation IDs and whether conversation membership changed.
    pub async fn next(&mut self) -> Result<SessionChanges, SessionError> {
        let session = &*self.session.0;
        let (seq, structure_seq, commit, conversations) = poll_fn(|context| {
            let changes = session.changes.borrow();
            if changes.seq == self.seen_seq {
                session.check()?;
                changes.watchers.add(&self.watcher, context.waker());
                return Poll::Pending;
            }
            let mut dirty = BTreeSet::new();
            for (&id, &at) in &changes.conversations {
                if at > self.seen_seq {
                    dirty.insert(id);
                }
            }
            for (&id, &at) in &changes.entries {
                if at > self.seen_seq {
                    dirty.insert(id);
                }
            }
            if !self.document_kinds.is_empty() {
                for ((id, kind), &at) in &changes.documents {
                    if at > self.seen_seq && self.document_kinds.contains(kind) {
                        dirty.insert(*id);
                    }
                }
            }
            let structure_changed = changes.structure_seq != self.seen_structure;
            if dirty.is_empty() && !structure_changed {
                self.seen_seq = changes.seq;
                session.check()?;
                changes.watchers.add(&self.watcher, context.waker());
                return Poll::Pending;
            }
            Poll::Ready(Ok::<_, SessionError>((
                changes.seq,
                changes.structure_seq,
                changes.commit,
                dirty,
            )))
        })
        .await?;
        session.stored(commit).await?;
        let structure_changed = structure_seq != self.seen_structure;
        self.seen_seq = seq;
        self.seen_structure = structure_seq;
        Ok(SessionChanges {
            conversations,
            structure_changed,
        })
    }
}

/// Watches durable `Write::Entry` commits on one conversation.
pub struct EntryWatch {
    session: Session,
    conversation: ConversationId,
    seen_seq: u64,
    watcher: Rc<Watcher>,
}

impl EntryWatch {
    fn new(session: Session, conversation: ConversationId) -> Self {
        let seen_seq = session
            .0
            .changes
            .borrow()
            .entries
            .get(&conversation)
            .copied()
            .unwrap_or(0);
        Self {
            session,
            conversation,
            seen_seq,
            watcher: Rc::default(),
        }
    }

    /// Waits until a new entry is durably committed on this conversation.
    pub async fn next(&mut self) -> Result<(), SessionError> {
        let session = &*self.session.0;
        let (seq, commit) = poll_fn(|context| {
            let mut changes = session.changes.borrow_mut();
            let current = changes
                .entries
                .get(&self.conversation)
                .copied()
                .unwrap_or(0);
            if current <= self.seen_seq {
                session.check()?;
                changes
                    .entry_watchers
                    .entry(self.conversation)
                    .or_default()
                    .add(&self.watcher, context.waker());
                return Poll::Pending;
            }
            Poll::Ready(Ok::<_, SessionError>((current, changes.commit)))
        })
        .await?;
        session.stored(commit).await?;
        self.seen_seq = seq;
        Ok(())
    }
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
    watchers: Watchers,
}

/// The current life of a document.
pub(crate) struct Life {
    pub document: NewDocument,
    pub version: u32,
    pub value: Value,
    pub changes_since_whole: usize,
    /// The document as storage has it, when it was shown with changes that are not stored.
    pub stored: Option<Rc<Life>>,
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
    /// Someone let others join the next call, and left before it began.
    is_late: bool,
    hear: Option<Rc<dyn Fn(StorageCall)>>,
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
            clock: Rc::new(clock),
            line: Line::default(),
            driving: Line::default(),
            memory: RefCell::default(),
            work: RefCell::default(),
            writer: RefCell::default(),
            changes: RefCell::default(),
        }));
        session
            .commit(async |tx| {
                if tx.read(|records| records.session_initialized()).await? {
                    tx.inherit().await
                } else {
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

    /// The document as it is now, or none when there is none.
    pub async fn snapshot<T: Document>(&self, of: T::Of) -> Result<Option<T>, SessionError> {
        self.watch(of).next().await
    }

    /// Shows the document each time it has changed.
    pub fn watch<T: Document>(&self, of: T::Of) -> Watch<T> {
        Watch::new(self.clone(), T::place(of))
    }

    /// Watches durable conversation, entry, and selected conversation-scoped document changes
    /// across the whole session. Pass the document kinds whose conversation-scoped writes should
    /// wake this watch (or an empty slice to watch only conversation membership and entries).
    pub fn watch_changes(&self, document_kinds: &[&str]) -> ChangeWatch {
        ChangeWatch::new(self.clone(), document_kinds)
    }

    /// Watches durable entry appends on one conversation.
    pub fn watch_entries(&self, conversation: ConversationId) -> EntryWatch {
        EntryWatch::new(self.clone(), conversation)
    }

    /// Checks whether the session is still open and healthy (not failed, corrupt, or closing).
    pub fn check_open(&self) -> Result<(), SessionError> {
        self.0.check_open()
    }

    /// Changes a document for those who watch it. Storage gets the change with the next commit
    /// that opens the document, and a session that ends before that loses it. This is for what
    /// changes often and costs little to lose, such as an answer that streams in.
    ///
    /// The document must exist, belong to a conversation, have no history and stay out of forks.
    pub async fn show<T: Document>(
        &self,
        of: T::Of,
        change: impl FnOnce(&mut T),
    ) -> Result<(), SessionError> {
        let session = &*self.0;
        let place = T::place(of);
        let Lifetime::Conversation(_, History::Latest(LatestFork::Initial)) = place.lifetime else {
            return Err(document::rejected::<T>(
                "its changes are stored before they are shown",
            ));
        };
        session.check_open()?;
        let _turn = session.line.turn().await;
        session.check()?;
        let address = place.address(T::KIND);
        let missing = || document::rejected::<T>("it does not exist");
        let life = session.life(&address).await?.ok_or_else(missing)?;
        let mut draft: T =
            document::read(life.document.lifetime, &place, life.version, &life.value)?;
        change(&mut draft);
        let value = draft.value()?;
        draft.require_readable(&value)?;
        let stored = life.stored.clone().unwrap_or(life);
        let shown = Life {
            document: stored.document.clone(),
            version: draft.version(),
            value,
            changes_since_whole: stored.changes_since_whole,
            stored: Some(stored),
        };
        session.show(&address, shown);
        Ok(())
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

    /// Waits until none of the tasks goes on by itself: each sleeps, waits or has ended.
    pub async fn wait_until_at_rest(&self, tasks: &[TaskId]) -> Result<(), SessionError> {
        let rests = |live: &Live| {
            let state = &live.record.state;
            matches!(
                state,
                TaskState::Sleeping { .. } | TaskState::Waiting { .. }
            )
        };
        let rest = |work: &Work| {
            let mut live = tasks.iter().filter_map(|id| work.live().get(id));
            live.all(rests)
        };
        self.0.work_until(rest).await
    }

    /// Waits until the submission is answered, or it is certain that it never will be.
    pub async fn wait_for_submission(
        &self,
        id: SubmissionId,
    ) -> Result<SubmissionRecord, SessionError> {
        let session = &*self.0;
        loop {
            let seen = session.work().submissions;
            let missing = || SessionError::Rejected(format!("submission {id} does not exist"));
            let record = session.submission(id).await?.ok_or_else(missing)?;
            if let SubmissionStatus::Done | SubmissionStatus::Unanswered = record.status() {
                session.all_stored().await?;
                return Ok(record);
            }
            let changed = |work: &Work| work.submissions != seen;
            session.work_until(changed).await?;
        }
    }

    /// The time on the host's clock, in milliseconds since 1970.
    pub fn now(&self) -> u64 {
        self.0.now()
    }

    /// Resolves once `now` reaches the time, or later.
    pub fn sleep_until(&self, time: u64) -> LocalBoxFuture<'static, ()> {
        self.0.sleep_until(time)
    }

    /// Hears of every call that storage answers, for a host that measures them.
    pub fn on_storage_call(&self, hear: impl Fn(StorageCall) + 'static) {
        self.0.writer.borrow_mut().hear = Some(Rc::new(hear));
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

    /// Marks requested closed conversations `prunable`, retries previously marked `prunable`
    /// conversations, deletes every idle leafless one (cascading upward through `prunable`
    /// ancestors), deletes requested standalone documents, evicts affected cached documents, and
    /// reclaims storage.
    pub async fn prune(&self, request: PruneRequest) -> Result<PruneOutcome, SessionError> {
        let session = &*self.0;
        session.check_open()?;
        let _turn = session.line.turn().await;
        session.all_stored().await?;

        // Collect every conversation with live work (tasks directly on it, tasks inside it, or a
        // live owner task) so requested, retried, and cascaded conversations all obey the same
        // live-work guard while still being marked `prunable = 1` when requested.
        let mut busy: BTreeSet<ConversationId> = request.busy_conversations.into_iter().collect();
        let mut live_tasks = Vec::new();
        for (&task_id, live) in session.work().live() {
            busy.insert(live.record.conversation_id);
            for inside in &live.place.inside {
                busy.insert(inside.conversation);
            }
            live_tasks.push(task_id);
        }
        for owner_task in live_tasks {
            let mut cursor = None;
            loop {
                let query = ConversationQuery {
                    owner_task: Some(owner_task),
                    ..ConversationQuery::default()
                };
                let page = session
                    .read(move |records| records.scan_conversations(query, 64, cursor))
                    .await?;
                for conv in page.items {
                    busy.insert(conv.id);
                }
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }
        }

        let guarded = PruneRequest {
            conversations: request.conversations,
            busy_conversations: busy.into_iter().collect(),
            documents: request.documents,
        };
        let outcome = session
            .storage
            .prune(&guarded)
            .await
            .map_err(|error| session.failed(error))?;

        if !outcome.deleted_conversations.is_empty() || !outcome.deleted_documents.is_empty() {
            let deleted_convs: BTreeSet<ConversationId> =
                outcome.deleted_conversations.iter().copied().collect();
            let deleted_docs: BTreeSet<DocumentId> =
                outcome.deleted_documents.iter().copied().collect();
            let mut memory = session.memory.borrow_mut();
            let evicted: Vec<_> = memory
                .documents
                .extract_if(|address, known| {
                    let conv_deleted = matches!(
                        address.scope,
                        Scope::Conversation { conversation_id }
                            if deleted_convs.contains(&conversation_id)
                    );
                    let doc_deleted = known
                        .life
                        .as_ref()
                        .is_some_and(|life| deleted_docs.contains(&life.document.id));
                    conv_deleted || doc_deleted
                })
                .collect();
            for (_, known) in evicted {
                known.watchers.wake();
            }
        }
        if !outcome.deleted_conversations.is_empty() {
            let deleted_convs: BTreeSet<ConversationId> =
                outcome.deleted_conversations.iter().copied().collect();
            let mut changes = session.changes.borrow_mut();
            changes.seq += 1;
            changes.structure_seq += 1;
            let seq = changes.seq;
            changes.commit = session.writer.borrow().stored;
            for &id in &outcome.deleted_conversations {
                changes.conversations.insert(id, seq);
                changes.entries.remove(&id);
                if let Some(watchers) = changes.entry_watchers.remove(&id) {
                    watchers.wake();
                }
            }
            changes
                .documents
                .retain(|(id, _), _| !deleted_convs.contains(id));
            changes.watchers.wake();
        }

        Ok(outcome)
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
        let freed = session.storage.close().map_err(|error| match error {
            StorageError::Corrupt(message) => SessionError::Corrupt(message),
            other => SessionError::Failed(other.to_string()),
        });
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
            StorageError::Corrupt(message) => self.end(SessionError::Corrupt(message)),
            StorageError::NewerSchema { .. } | StorageError::Failed(_) => {
                self.end(SessionError::Failed(error.to_string()))
            }
        }
    }

    /// Ends the session. The first reason is the one that everyone hears of.
    fn end(&self, why: SessionError) -> SessionError {
        let why = self.writer.borrow_mut().ended.get_or_insert(why).clone();
        self.work.borrow().wake_everyone();
        let changes = self.changes.borrow();
        changes.watchers.wake();
        for watchers in changes.entry_watchers.values() {
            watchers.wake();
        }
        drop(changes);
        let documents = &self.memory.borrow().documents;
        documents.values().for_each(|known| known.watchers.wake());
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

    /// Waits until the document differs from `shown`. Returns it with the commit that wrote it.
    pub async fn differs(
        &self,
        address: &DocumentAddress,
        shown: Option<&Option<Rc<Life>>>,
        watcher: &Rc<Watcher>,
    ) -> Result<(Option<Rc<Life>>, u64), SessionError> {
        let same = |shown: &Option<Rc<Life>>, now: &Option<Rc<Life>>| {
            shown.as_ref().map(|life| &life.value) == now.as_ref().map(|life| &life.value)
        };
        loop {
            let found = poll_fn(|context| {
                let mut memory = self.memory.borrow_mut();
                let Some(known) = memory.documents.get_mut(address) else {
                    return Poll::Ready(Ok::<_, SessionError>(None));
                };
                if shown.is_some_and(|shown| same(shown, &known.life)) {
                    self.check()?;
                    known.watchers.add(watcher, context.waker());
                    return Poll::Pending;
                }
                known.used_at = self.now();
                Poll::Ready(Ok(Some((known.life.clone(), known.commit))))
            });
            if let Some(found) = found.await? {
                return Ok(found);
            }
            let _turn = self.line.turn().await;
            self.check()?;
            self.life(address).await?;
        }
    }

    fn show(&self, address: &DocumentAddress, shown: Life) {
        let mut memory = self.memory.borrow_mut();
        let known = memory.documents.get_mut(address);
        let known = known.expect("the document was just read");
        known.life = Some(Rc::new(shown));
        known.watchers.wake();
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
            watchers: Watchers::default(),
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
            stored: None,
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
                let before = memory.documents.remove(&document.address());
                before.iter().for_each(|known| known.watchers.wake());
            }
        }
        let submissions = batch
            .iter()
            .any(|write| matches!(write, Write::Submission(_)));
        let mut structure_changed = false;
        let mut created_convs: Vec<ConversationId> = Vec::new();
        let mut entry_convs: Vec<ConversationId> = Vec::new();
        let mut doc_changes: Vec<(ConversationId, String)> = Vec::new();
        for write in &batch {
            match write {
                Write::Conversation(record) => {
                    structure_changed = true;
                    created_convs.push(record.id);
                }
                Write::Entry(entry) => {
                    entry_convs.push(entry.conversation_id);
                }
                _ => {}
            }
        }
        for (address, _) in &documents {
            if let Scope::Conversation { conversation_id } = address.scope {
                doc_changes.push((conversation_id, address.kind.clone()));
            }
        }
        writer.pending.push(batch);
        writer.admitted += 1;
        let commit = writer.admitted;
        if structure_changed || !entry_convs.is_empty() || !doc_changes.is_empty() {
            let mut changes = self.changes.borrow_mut();
            changes.seq += 1;
            if structure_changed {
                changes.structure_seq += 1;
            }
            let seq = changes.seq;
            changes.commit = commit;
            for id in created_convs {
                changes.conversations.insert(id, seq);
            }
            for id in &entry_convs {
                changes.entries.insert(*id, seq);
            }
            for key in doc_changes {
                changes.documents.insert(key, seq);
            }
            changes.watchers.wake();
            for id in entry_convs {
                if let Some(watchers) = changes.entry_watchers.get(&id) {
                    watchers.wake();
                }
            }
        }
        let mut work = self.work.borrow_mut();
        work.admit(commit, tasks, &documents);
        if submissions {
            work.submissions += 1;
            work.watchers.wake();
        }
        drop(work);
        for (address, life) in documents {
            let remembered = Remembered {
                life,
                used_at,
                commit,
                watchers: Watchers::default(),
            };
            let before = memory.documents.insert(address, remembered);
            before.iter().for_each(|known| known.watchers.wake());
        }
    }

    fn forget_idle_documents(&self) {
        let now = self.clock.now();
        let mut memory = self.memory.borrow_mut();
        if now < memory.next_sweep {
            return;
        }
        memory.next_sweep = now + DOCUMENT_IDLE_MS / 10;
        let stored = self.writer.borrow().stored;
        memory.documents.retain(|_, known| {
            let shown = |life: &Rc<Life>| life.stored.is_some();
            known.commit > stored
                || now < known.used_at + DOCUMENT_IDLE_MS
                || known.watchers.any()
                || known.life.as_ref().is_some_and(shown)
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

    /// Lets everyone who can go on now do so before the next call begins, so that their commits share
    /// it. Storage that blocks lets nobody come while it works.
    async fn let_others_join(&self, commit: u64) {
        let is_next =
            |writer: &Writer| commit > writer.stored && writer.flight.is_none() && !writer.is_late;
        if !is_next(&self.writer.borrow()) {
            return;
        }
        let leaves = Leaves(&self.writer);
        let mut is_back = false;
        poll_fn(|context| {
            if is_back {
                return Poll::Ready(());
            }
            is_back = true;
            context.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
        std::mem::forget(leaves);
    }

    pub async fn stored(&self, commit: u64) -> Result<(), SessionError> {
        loop {
            self.let_others_join(commit).await;
            let flight = {
                let mut writer = self.writer.borrow_mut();
                if commit <= writer.stored {
                    return Ok(());
                }
                match (&writer.flight, &writer.ended) {
                    (None, Some(ended)) => return Err(ended.clone()),
                    _ => writer.fly(&self.storage, &self.clock),
                }
            };
            let outcome = flight.call.clone().await;
            let landed = self.writer.borrow_mut().land(&flight, &outcome);
            if let Err(failure) = landed {
                self.end(failure);
            }
        }
    }
}

/// Makes up for a caller that leaves while it lets others go first.
struct Leaves<'a>(&'a RefCell<Writer>);

impl Drop for Leaves<'_> {
    fn drop(&mut self) {
        self.0.borrow_mut().is_late = true;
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

    fn fly(&mut self, storage: &Rc<dyn Storage>, clock: &Rc<dyn Clock>) -> Flight {
        self.is_late = false;
        let (pending, hear) = (&mut self.pending, &self.hear);
        let flight = self.flight.get_or_insert_with(|| {
            let batches = Rc::new(std::mem::take(pending));
            let (storage, sent) = (storage.clone(), batches.clone());
            let hear = hear.clone().map(|hear| (hear, clock.clone()));
            let call = async move {
                let Some((hear, clock)) = hear else {
                    return Rc::new(storage.commit(&sent).await);
                };
                let began = clock.now();
                let outcome = storage.commit(&sent).await;
                hear(StorageCall {
                    commits: sent.len(),
                    milliseconds: clock.now().saturating_sub(began),
                });
                Rc::new(outcome)
            };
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
    ) -> Result<(), SessionError> {
        let current = |flight: &mut Flight| Rc::ptr_eq(&flight.batches, &landed.batches);
        if self.flight.take_if(current).is_none() {
            return Ok(());
        }
        let Stored { seqs, refused } = match outcome {
            Ok(stored) => stored,
            Err(StorageError::Corrupt(message)) => {
                return Err(SessionError::Corrupt(message.clone()));
            }
            Err(error) => return Err(SessionError::Failed(error.to_string())),
        };
        self.stored += seqs.len() as u64;
        match refused {
            Some(refusal) => Err(SessionError::Failed(refusal.to_string())),
            None if seqs.len() == landed.batches.len() => Ok(()),
            None => Err(SessionError::Failed(
                "storage did not store every commit".into(),
            )),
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
