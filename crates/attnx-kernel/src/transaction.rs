mod tasks;

use std::collections::BTreeMap;
use std::rc::Rc;

use indexmap::IndexMap;
use serde_json::Value;

use crate::batch::{Base, Batch, Content, Write, claim};
use crate::delta;
use crate::document::{self, Document, Draft};
use crate::ids::{
    ConversationId, DocumentId, EntryId, ROOT_CONVERSATION, RawId, SubmissionId, TaskId,
};
use crate::records::{
    ContextEdit, ConversationOwner, ConversationRecord, DocumentAddress, EntryRecord, ForkPoint,
    History, LatestFork, Lifetime, NewDocument, Point, RewindableFork, Scope, Settlement,
    SubmissionNotify, SubmissionProgress, SubmissionRecord, SubmissionStatus,
};
use crate::session::{Inner, Life, SessionError};
use crate::storage::{Call, DocumentQuery, Records};
pub(crate) use tasks::Staged;

/// A page of a scan that the session makes for itself. pi-durable reads as many.
const PAGE: usize = 256;

/// What one commit reads and writes.
pub struct Tx<'s> {
    session: &'s Inner,
    writes: Batch,
    documents: IndexMap<DocumentAddress, Open>,
    retired: Vec<DocumentId>,
    fork_sources: Vec<DocumentId>,
    /// Conversations that this commit forks.
    forked: Vec<ConversationId>,
    tasks: BTreeMap<TaskId, Staged>,
    /// The tasks that own what this commit creates.
    owners: Vec<TaskId>,
    /// The task that makes this commit.
    by: Option<TaskId>,
}

enum Open {
    Absent,
    /// A fork starts with it, and nothing has read it yet.
    Copied {
        document: NewDocument,
        source: DocumentId,
        at: Point,
    },
    Created(NewDocument, Box<dyn Draft>),
    Stored {
        life: Rc<Life>,
        /// The draft before any change. A type may write a value differently from how it is stored.
        unchanged: Value,
        draft: Box<dyn Draft>,
    },
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct NewEntry {
    pub kind: String,
    /// What the entry adds to a model's context.
    pub model: Option<Vec<Value>>,
    pub data: Option<Value>,
    /// From this entry on, context starts there.
    pub head: Option<Head>,
    pub edits: Option<Vec<ContextEdit>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Head {
    /// The entry that says so.
    Itself,
    At(EntryId),
}

#[derive(Clone, Debug, PartialEq)]
pub struct NewSubmission {
    pub conversation: ConversationId,
    /// Names the submission within its conversation, so that a caller can find it after a crash.
    pub request_id: Option<String>,
    pub notify: Option<SubmissionNotify>,
    pub progress: SubmissionProgress,
}

impl<'s> Tx<'s> {
    pub(crate) fn new(session: &'s Inner) -> Self {
        Tx {
            session,
            writes: Batch::new(),
            documents: IndexMap::new(),
            retired: Vec::new(),
            fork_sources: Vec::new(),
            forked: Vec::new(),
            tasks: BTreeMap::new(),
            owners: Vec::new(),
            by: None,
        }
    }

    /// The time on the host's clock, in milliseconds since 1970.
    pub fn now(&self) -> u64 {
        self.session.now()
    }

    pub async fn conversation(
        &self,
        id: ConversationId,
    ) -> Result<Option<ConversationRecord>, SessionError> {
        let written = self.written(|write| match write {
            Write::Conversation(record) if record.id == id => Some(record),
            _ => None,
        });
        match written {
            Some(record) => Ok(Some(record.clone())),
            None => self.session.conversation(id).await,
        }
    }

    pub async fn entry(&self, id: EntryId) -> Result<Option<EntryRecord>, SessionError> {
        fn find(id: EntryId) -> impl Fn(&Write) -> Option<EntryRecord> {
            move |write| match write {
                Write::Entry(record) if record.id == id => Some(record.clone()),
                _ => None,
            }
        }
        let known = self.writes.iter().find_map(find(id));
        if let Some(record) = known.or_else(|| self.session.on_the_way(find(id))) {
            return Ok(Some(record));
        }
        let stored = self.session.read(|records| records.entry(id)).await?;
        Ok(stored.map(|stored| stored.entry))
    }

    pub async fn submission(
        &self,
        id: SubmissionId,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        let written = self.written(|write| match write {
            Write::Submission(record) if record.id == id => Some(record),
            _ => None,
        });
        match written {
            Some(record) => Ok(Some(record.clone())),
            None => self.session.submission(id).await,
        }
    }

    pub async fn submission_by_request(
        &self,
        conversation: ConversationId,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        let find = |write: &Write| match write {
            Write::Submission(record)
                if record.conversation_id == conversation
                    && record.request_id.as_deref() == Some(request_id) =>
            {
                Some(record.clone())
            }
            _ => None,
        };
        let known = self.writes.iter().find_map(find);
        match known.or_else(|| self.session.on_the_way(find)) {
            Some(record) => Ok(Some(record)),
            None => {
                self.session
                    .read(|records| records.submission_by_request(conversation, request_id))
                    .await
            }
        }
    }

    /// Any other read, of what earlier commits left. It waits until they are stored. Once this
    /// commit has written a record it is refused, because it would not show that record. It never
    /// shows documents that this commit changed.
    pub async fn read<T>(
        &self,
        read: impl for<'a> FnOnce(&'a dyn Records) -> Call<'a, T>,
    ) -> Result<T, SessionError> {
        if !self.writes.is_empty() || !self.tasks.is_empty() {
            return Err(rejected("a commit makes its scans before its first write"));
        }
        self.read_earlier(read).await
    }

    async fn read_earlier<T>(
        &self,
        read: impl for<'a> FnOnce(&'a dyn Records) -> Call<'a, T>,
    ) -> Result<T, SessionError> {
        self.session.all_stored().await?;
        self.session.read(read).await
    }

    /// Starts an empty conversation. An owner ends after all work in it, and an abort of the owner
    /// aborts that work.
    pub async fn create_conversation(
        &mut self,
        owner: Option<TaskId>,
    ) -> Result<ConversationId, SessionError> {
        let owner = self.conversation_owner(owner).await?;
        let id = self.session.mint().await?;
        self.writes.push(Write::Conversation(ConversationRecord {
            id,
            parent: None,
            owner,
        }));
        Ok(id)
    }

    async fn conversation_owner(
        &mut self,
        owner: Option<TaskId>,
    ) -> Result<Option<ConversationOwner>, SessionError> {
        let Some(task_id) = owner else {
            return Ok(None);
        };
        let conversation_id = self.owner_conversation(task_id).await?;
        self.owners.push(task_id);
        Ok(Some(ConversationOwner {
            conversation_id,
            task_id,
        }))
    }

    /// Starts a conversation that shows what `parent` shows up to `at`, an entry of an earlier
    /// commit.
    pub async fn fork_conversation(
        &mut self,
        parent: ConversationId,
        at: EntryId,
        owner: Option<TaskId>,
    ) -> Result<ConversationId, SessionError> {
        let entry = self
            .read_earlier(|records| records.visible_entry(parent, at))
            .await?
            .ok_or_else(|| rejected(format!("conversation {parent} does not show entry {at}")))?;
        let id = self.session.mint().await?;
        self.copy_documents(entry.entry.conversation_id, Point::At(entry.commit_seq), id)
            .await?;
        self.copy_documents(parent, Point::Current, id).await?;
        self.forked.push(parent);
        let owner = self.conversation_owner(owner).await?;
        self.writes.push(Write::Conversation(ConversationRecord {
            id,
            parent: Some(ForkPoint {
                conversation_id: parent,
                at,
            }),
            owner,
        }));
        Ok(id)
    }

    async fn copy_documents(
        &mut self,
        from: ConversationId,
        at: Point,
        to: ConversationId,
    ) -> Result<(), SessionError> {
        let query = DocumentQuery {
            scope: Scope::Conversation {
                conversation_id: from,
            },
            at,
            kind: None,
        };
        let mut cursor = None;
        loop {
            let page = self
                .read_earlier(|records| records.scan_documents(query.clone(), PAGE, cursor))
                .await?;
            for source in page.items {
                let source = source.document;
                let Lifetime::Conversation(_, history) = source.lifetime else {
                    continue;
                };
                let wanted = match forks_current(history) {
                    Some(current) => current == (at == Point::Current),
                    None => false,
                };
                if !wanted {
                    continue;
                }
                let document = NewDocument {
                    id: self.session.mint().await?,
                    lifetime: Lifetime::Conversation(to, history),
                    ..source.clone()
                };
                self.fork_sources.push(source.id);
                let copied = Open::Copied {
                    document: document.clone(),
                    source: source.id,
                    at,
                };
                let earlier = self.documents.insert(document.address(), copied);
                if let Some(Open::Copied { .. }) = earlier {
                    let kind = document.kind;
                    return Err(rejected(format!(
                        "the fork would start with two documents {kind} at one address"
                    )));
                }
            }
            cursor = page.next;
            if cursor.is_none() {
                return Ok(());
            }
        }
    }

    pub async fn append_entry(
        &mut self,
        conversation: ConversationId,
        entry: NewEntry,
    ) -> Result<EntryId, SessionError> {
        self.require_conversation(conversation).await?;
        let id = self.session.mint().await?;
        self.writes.push(Write::Entry(EntryRecord {
            id,
            conversation_id: conversation,
            kind: entry.kind,
            model: entry.model,
            data: entry.data,
            head: entry.head.map(|head| match head {
                Head::Itself => id,
                Head::At(entry) => entry,
            }),
            edits: entry.edits,
            by_task_id: self.by,
        }));
        Ok(id)
    }

    pub async fn create_submission(
        &mut self,
        submission: NewSubmission,
    ) -> Result<SubmissionId, SessionError> {
        let conversation = submission.conversation;
        self.require_conversation(conversation).await?;
        if let Some(request) = &submission.request_id
            && let Some(earlier) = self.submission_by_request(conversation, request).await?
        {
            return Err(rejected(format!(
                "submission {} of conversation {conversation} has the request ID {request:?} already",
                earlier.id
            )));
        }
        let id = self.session.mint().await?;
        let record = SubmissionRecord {
            id,
            conversation_id: conversation,
            request_id: submission.request_id,
            notify: submission.notify,
            progress: submission.progress,
        };
        self.write_submission(record).await?;
        Ok(id)
    }

    /// Notes that a queued submission joined the conversation as `entry`.
    pub async fn place_submission(
        &mut self,
        id: SubmissionId,
        entry: EntryId,
    ) -> Result<(), SessionError> {
        let record = self.required_submission(id).await?;
        let progress = record.progress.placed(entry);
        self.move_submission(record, progress).await
    }

    /// A submission settles once. Later settlements change nothing.
    pub async fn settle_submission(
        &mut self,
        id: SubmissionId,
        settlement: Settlement,
    ) -> Result<(), SessionError> {
        let record = self.required_submission(id).await?;
        match record.status() {
            SubmissionStatus::Done | SubmissionStatus::Unanswered => Ok(()),
            SubmissionStatus::Queued | SubmissionStatus::Placed => {
                let progress = record.progress.settled(settlement);
                self.move_submission(record, progress).await
            }
        }
    }

    async fn required_submission(
        &self,
        id: SubmissionId,
    ) -> Result<SubmissionRecord, SessionError> {
        self.submission(id)
            .await?
            .ok_or_else(|| rejected(format!("submission {id} does not exist")))
    }

    async fn move_submission(
        &mut self,
        record: SubmissionRecord,
        progress: Option<SubmissionProgress>,
    ) -> Result<(), SessionError> {
        let progress = progress.ok_or_else(|| {
            let status = format!("{:?}", record.status()).to_lowercase();
            rejected(format!("submission {} is {status}", record.id))
        })?;
        self.write_submission(SubmissionRecord { progress, ..record })
            .await
    }

    async fn write_submission(&mut self, record: SubmissionRecord) -> Result<(), SessionError> {
        if let SubmissionStatus::Done | SubmissionStatus::Unanswered = record.status() {
            self.notify(&record).await?;
        }
        self.replace(Write::Submission(record));
        Ok(())
    }

    /// The document, for changes that this commit stores. It starts as `initial` when there is none.
    pub async fn doc<T: Document>(
        &mut self,
        of: T::Of,
        initial: impl FnOnce() -> T,
    ) -> Result<&mut T, SessionError> {
        let place = T::place(of);
        let address = place.address(T::KIND);
        self.open::<T>(&place, &address).await?;
        if let Some(Open::Absent) = self.documents.get(&address) {
            match place.lifetime {
                Lifetime::Session => {}
                Lifetime::Conversation(id, _) => self.require_conversation(id).await?,
                Lifetime::Task(id) => {
                    let ended = || rejected(format!("task {id} has ended or does not exist"));
                    self.live(id).ok_or_else(ended)?;
                }
            }
            let document = NewDocument {
                id: self.session.mint().await?,
                kind: address.kind.clone(),
                key: address.key.clone(),
                lifetime: place.lifetime,
            };
            let created = Open::Created(document, Box::new(initial()));
            self.documents.insert(address.clone(), created);
        }
        let draft = self.draft(&address)?;
        Ok(draft.expect("the document was just opened"))
    }

    /// The document, for changes that this commit stores, or none when there is none.
    pub async fn existing_doc<T: Document>(
        &mut self,
        of: T::Of,
    ) -> Result<Option<&mut T>, SessionError> {
        let place = T::place(of);
        let address = place.address(T::KIND);
        self.open::<T>(&place, &address).await?;
        self.draft(&address)
    }

    /// Ends the document's life. The next `doc` starts a new one.
    pub async fn retire_doc<T: Document>(&mut self, of: T::Of) -> Result<(), SessionError> {
        let place = T::place(of);
        let address = place.address(T::KIND);
        let stored = match self.documents.get(&address) {
            Some(Open::Stored { life, .. }) => Some(life.clone()),
            Some(_) => None,
            None => self.session.life(&address).await?,
        };
        if let Some(life) = stored {
            document::check_lifetime::<T>(life.document.lifetime, &place)?;
            self.retired.push(life.document.id);
        }
        self.documents.insert(address, Open::Absent);
        Ok(())
    }

    async fn open<T: Document>(
        &mut self,
        place: &document::Place,
        address: &DocumentAddress,
    ) -> Result<(), SessionError> {
        let opened = match self.documents.get(address) {
            None => match self.session.life(address).await? {
                None => Open::Absent,
                Some(life) => {
                    let stored = life.document.lifetime;
                    let draft = document::read::<T>(stored, place, life.version, &life.value)?;
                    Open::Stored {
                        life,
                        unchanged: draft.value()?,
                        draft: Box::new(draft),
                    }
                }
            },
            Some(Open::Copied {
                document,
                source,
                at,
            }) => {
                let (document, source, at) = (document.clone(), *source, *at);
                let stored = self
                    .session
                    .read(|records| records.document(source, at))
                    .await?
                    .ok_or_else(|| document::rejected::<T>("the fork's source is gone"))?;
                let kept = document.lifetime;
                let draft = document::read::<T>(kept, place, stored.version, &stored.value)?;
                Open::Created(document, Box::new(draft))
            }
            Some(Open::Absent | Open::Created(..) | Open::Stored { .. }) => return Ok(()),
        };
        self.documents.insert(address.clone(), opened);
        Ok(())
    }

    fn draft<T: Document>(
        &mut self,
        address: &DocumentAddress,
    ) -> Result<Option<&mut T>, SessionError> {
        match self.documents.get_mut(address) {
            Some(Open::Created(_, draft) | Open::Stored { draft, .. }) => {
                let typed = draft.as_mut().as_any().downcast_mut::<T>();
                let other = || document::rejected::<T>("this commit uses it as another type");
                typed.map(Some).ok_or_else(other)
            }
            _ => Ok(None),
        }
    }

    pub(crate) fn start_session(&mut self) {
        self.writes.push(Write::Conversation(ConversationRecord {
            id: ROOT_CONVERSATION,
            parent: None,
            owner: None,
        }));
    }

    /// Checks the commit as a whole and puts it on the way to storage.
    pub(crate) fn finish(mut self) -> Result<(), SessionError> {
        self.session.check()?;
        self.check_owners()?;
        self.follow_through();
        self.retire_documents_of_ended_tasks();
        let mut lives = Vec::new();
        for (address, open) in std::mem::take(&mut self.documents) {
            match open {
                Open::Absent => lives.push((address, None)),
                Open::Copied {
                    document,
                    source,
                    at,
                } => self.writes.push(Write::CopyDocument {
                    document,
                    source,
                    at,
                }),
                Open::Created(document, draft) => {
                    self.require_not_forked(&document)?;
                    let value = draft.value()?;
                    draft.require_readable(&value)?;
                    let version = draft.version();
                    let base = Base { version, value };
                    self.writes
                        .push(Write::CreateDocument(document.clone(), base.clone()));
                    lives.push((address, Some(Rc::new(Life::whole(document, base)))));
                }
                Open::Stored {
                    life,
                    unchanged,
                    draft,
                } => {
                    if let Some(life) = self.change(&life, &unchanged, &*draft)? {
                        lives.push((address, Some(Rc::new(life))));
                    }
                }
            }
        }
        for id in std::mem::take(&mut self.retired) {
            self.require_no_fork_source(id)?;
            self.writes.push(Write::RetireDocument(id));
        }
        let tasks = self.tasks.values();
        self.writes
            .extend(tasks.map(|staged| Write::Task(Box::new((*staged.record).clone()))));
        self.session.admit(self.writes, lives, self.tasks);
        Ok(())
    }

    fn change(
        &mut self,
        life: &Life,
        unchanged: &Value,
        draft: &dyn Draft,
    ) -> Result<Option<Life>, SessionError> {
        let (id, version, mut value) = (life.document.id, draft.version(), draft.value()?);
        if value == *unchanged && life.version == version {
            // The type of the draft may not know everything that the document holds.
            value = life.value.clone();
        }
        let life = life.stored.as_deref().unwrap_or(life);
        let migrated = life.version != version;
        let ops = delta::diff(&life.value, &value);
        if ops.is_empty() && !migrated {
            return Ok(None);
        }
        self.require_no_fork_source(id)?;
        draft.require_readable(&value)?;
        let whole = migrated || draft.checkpoint(&ops, life.changes_since_whole);
        let (content, life) = if whole {
            let base = Base { version, value };
            let life = Life::whole(life.document.clone(), base.clone());
            (Content::Base(base), life)
        } else {
            // What a new process would read, which can differ in the order of keys.
            let mut value = life.value.clone();
            delta::apply(&mut value, ops.iter().cloned())
                .map_err(|error| rejected(format!("document {id}: {error}")))?;
            let life = Life {
                document: life.document.clone(),
                version,
                value,
                changes_since_whole: life.changes_since_whole + 1,
                stored: None,
            };
            (Content::Delta { version, ops }, life)
        };
        self.writes.push(Write::ChangeDocument(id, content));
        Ok(Some(life))
    }

    fn require_no_fork_source(&self, id: DocumentId) -> Result<(), SessionError> {
        match self.fork_sources.contains(&id) {
            true => Err(rejected(format!(
                "a commit cannot both fork from document {id} and change it"
            ))),
            false => Ok(()),
        }
    }

    /// A fork copies what earlier commits left, so it would miss a document created beside it.
    fn require_not_forked(&self, document: &NewDocument) -> Result<(), SessionError> {
        match document.lifetime {
            Lifetime::Conversation(id, history)
                if self.forked.contains(&id) && forks_current(history) == Some(true) =>
            {
                let kind = &document.kind;
                Err(rejected(format!(
                    "a commit cannot both fork conversation {id} and create its document {kind}"
                )))
            }
            _ => Ok(()),
        }
    }

    async fn require_conversation(&self, id: ConversationId) -> Result<(), SessionError> {
        match self.conversation(id).await? {
            Some(_) => Ok(()),
            None => Err(rejected(format!("conversation {id} does not exist"))),
        }
    }

    fn written<T>(&self, find: impl Fn(&Write) -> Option<&T>) -> Option<&T> {
        self.writes.iter().find_map(find)
    }

    /// Writes a record that this commit may have written before.
    fn replace(&mut self, write: Write) {
        let id = claim(&write).map(|(id, _)| id);
        let same = |earlier: &&mut Write| claim(earlier).map(|(id, _): (RawId, _)| id) == id;
        match self.writes.iter_mut().find(same) {
            Some(earlier) => *earlier = write,
            None => self.writes.push(write),
        }
    }
}

impl Life {
    fn whole(document: NewDocument, base: Base) -> Self {
        Life {
            document,
            version: base.version,
            value: base.value,
            changes_since_whole: 0,
            stored: None,
        }
    }
}

/// Whether a fork starts with the current value of the document, or with the one that its entry
/// saw. None means that it starts without.
fn forks_current(history: History) -> Option<bool> {
    match history {
        History::Rewindable(RewindableFork::AsOf) => Some(false),
        History::Rewindable(RewindableFork::Current) | History::Latest(LatestFork::Current) => {
            Some(true)
        }
        History::Rewindable(RewindableFork::Initial) | History::Latest(LatestFork::Initial) => None,
    }
}

fn rejected(why: impl Into<String>) -> SessionError {
    SessionError::Rejected(why.into())
}
