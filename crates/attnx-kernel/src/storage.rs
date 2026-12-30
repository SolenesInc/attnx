use futures::future::LocalBoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::batch::{Batch, Refusal};
use crate::ids::{ConversationId, DocumentId, EntryId, RawId, Seq, SubmissionId, TaskId};
use crate::records::{
    ConversationRecord, DocumentAddress, DocumentRecord, EntryRecord, Point, Scope,
    SubmissionRecord, SubmissionStatus, TaskRecord, TaskStatus,
};

pub type Call<'a, T> = LocalBoxFuture<'a, Result<T, StorageError>>;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StorageError {
    /// The caller asked for something that cannot be read. Only this call fails.
    #[error("{0}")]
    Request(String),
    /// The database is corrupt or is not a valid SQLite database.
    #[error("{0}")]
    Corrupt(String),
    /// The database uses a schema version newer than this build supports.
    #[error(
        "This session file uses schema version {found}, which is newer than the maximum version ({supported}) this version of attnx supports. Update attnx to open it."
    )]
    NewerSchema { found: i64, supported: i64 },
    /// Nothing is known about what the call did, so the session ends and is opened again.
    #[error("{0}")]
    Failed(String),
}

/// The batches that a commit made durable, and what stopped it before the end.
#[derive(Debug, PartialEq, Eq)]
pub struct Stored {
    /// One for each durable batch, in order.
    pub seqs: Vec<Seq>,
    /// Why the batch after the last durable one was refused.
    pub refused: Option<Refusal>,
}

/// Everything that a storage can be asked. It answers with what is stored, and never waits for a
/// commit that is on the way.
pub trait Records {
    /// Whether this session has already been initialized, even if conversation 1 was later deleted.
    fn session_initialized(&self) -> Call<'_, bool>;

    fn conversation(&self, id: ConversationId) -> Call<'_, Option<ConversationRecord>>;
    fn scan_conversations(
        &self,
        query: ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<ConversationRecord>>;

    fn entry(&self, id: EntryId) -> Call<'_, Option<StoredEntry>>;
    /// The entry, when the conversation or one that it forked from shows it.
    fn visible_entry(
        &self,
        conversation: ConversationId,
        id: EntryId,
    ) -> Call<'_, Option<StoredEntry>>;
    /// The newest visible entry with a `head`, at or before `cutoff`.
    fn latest_head_marker(
        &self,
        conversation: ConversationId,
        cutoff: Option<EntryId>,
    ) -> Call<'_, Option<EntryRecord>>;
    /// Pages through what the conversation shows, newest first unless the query says otherwise.
    fn scan_entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<EntryRecord>>;

    fn task(&self, id: TaskId) -> Call<'_, Option<TaskRecord>>;
    fn scan_tasks(
        &self,
        query: TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<TaskRecord>>;

    fn submission(&self, id: SubmissionId) -> Call<'_, Option<SubmissionRecord>>;
    fn submission_by_request(
        &self,
        conversation: ConversationId,
        request_id: &str,
    ) -> Call<'_, Option<SubmissionRecord>>;
    fn scan_submissions(
        &self,
        query: SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<SubmissionRecord>>;

    fn find_document(
        &self,
        address: &DocumentAddress,
        at: Point,
    ) -> Call<'_, Option<DocumentRecord>>;
    /// One life of a document. It never follows a later one at the same address.
    fn document(&self, id: DocumentId, at: Point) -> Call<'_, Option<StoredDocument>>;
    fn scan_documents(
        &self,
        query: DocumentQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<DocumentRecord>>;
}

/// Conversations and standalone documents to prune from storage.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PruneRequest {
    /// Conversations to mark `prunable` and delete when idle and leafless.
    pub conversations: Vec<ConversationId>,
    /// Conversations that currently have live work and must stay intact during this pass (they
    /// are still marked `prunable` when requested so a later prune retries them).
    pub busy_conversations: Vec<ConversationId>,
    /// Standalone documents to delete.
    pub documents: Vec<DocumentId>,
}

/// Result of pruning conversations and standalone documents from storage.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PruneOutcome {
    /// Conversations permanently deleted (including newly leafless or newly idle `prunable`
    /// conversations and cascaded ancestors).
    pub deleted_conversations: Vec<ConversationId>,
    /// Conversations that remain marked `prunable = 1` because live work or a forked/owned
    /// descendant still depends on them.
    pub deferred_conversations: Vec<ConversationId>,
    /// Standalone documents permanently deleted.
    pub deleted_documents: Vec<DocumentId>,
}

/// Where a session keeps its records. The session is the only writer and calls `commit` one at a time.
///
/// Storage trusts the session to write records that make sense together. It enforces that a batch
/// is atomic, that an ID belongs to one record, and that a document has one current life.
pub trait Storage: Records {
    /// Stores each batch as its own atomic commit, in order, in as few round trips as possible.
    /// Each is checked against what the ones before it left, and the first refusal ends the call.
    /// Every batch holds at least one write.
    fn commit<'a>(&'a self, batches: &'a [Batch]) -> Call<'a, Stored>;

    /// Deletes closed leaf conversations (marking ancestors with live forked or owned descendants
    /// as `prunable` and cascading upward once the last descendant goes), deletes requested
    /// standalone documents, and reclaims freed space when supported.
    fn prune<'a>(&'a self, request: &'a PruneRequest) -> Call<'a, PruneOutcome>;

    /// An ID above every one minted since the storage was opened and every one stored. It never
    /// waits for a commit that is on the way.
    fn mint_id(&self) -> Call<'_, RawId>;

    /// Frees what the storage holds, such as a file, which is complete afterwards. No commit is on
    /// the way. A read may be, and can fail.
    fn close(&self) -> Result<(), StorageError>;
}

#[derive(Clone, Debug, PartialEq)]
pub struct StoredEntry {
    pub entry: EntryRecord,
    pub commit_seq: Seq,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StoredDocument {
    pub record: DocumentRecord,
    pub version: u32,
    pub value: Value,
    pub deltas_since_base: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ScanOrder {
    Ascending,
    Descending,
}

/// Where a scan goes on. It belongs to the scan that returned it and keeps that scan's order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    pub after: RawId,
    pub order: ScanOrder,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next: Option<Cursor>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ConversationQuery {
    pub owner_conversation: Option<ConversationId>,
    pub owner_task: Option<TaskId>,
    pub order: Option<ScanOrder>,
}

#[derive(Clone, Copy, Debug)]
pub struct EntryQuery {
    pub conversation: ConversationId,
    pub oldest: Option<EntryId>,
    pub newest: Option<EntryId>,
    pub order: Option<ScanOrder>,
}

#[derive(Clone, Debug, Default)]
pub struct TaskQuery {
    pub conversation: Option<ConversationId>,
    pub kind: Option<String>,
    pub status: Option<TaskStatus>,
    pub abort_requested: Option<bool>,
    pub background: Option<bool>,
    pub order: Option<ScanOrder>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SubmissionQuery {
    pub conversation: Option<ConversationId>,
    pub status: Option<SubmissionStatus>,
    pub order: Option<ScanOrder>,
}

/// The documents alive at one point in one scope, oldest first.
#[derive(Clone, Debug)]
pub struct DocumentQuery {
    pub scope: Scope,
    pub at: Point,
    pub kind: Option<String>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ScanStart {
    pub order: ScanOrder,
    pub after: Option<RawId>,
}

impl ScanStart {
    pub fn new(
        requested: Option<ScanOrder>,
        cursor: Option<Cursor>,
        fallback: ScanOrder,
    ) -> Result<Self, StorageError> {
        match cursor {
            None => Ok(ScanStart {
                order: requested.unwrap_or(fallback),
                after: None,
            }),
            Some(Cursor { order, .. }) if requested.is_some_and(|asked| asked != order) => Err(
                StorageError::Request("the cursor continues a scan in the other order".into()),
            ),
            Some(Cursor { after, order }) => Ok(ScanStart {
                order,
                after: Some(after),
            }),
        }
    }
}

impl<T> Page<T> {
    /// Takes one more item than `limit` to learn whether the scan goes on.
    pub(crate) fn collect(
        found: impl Iterator<Item = T>,
        limit: usize,
        order: ScanOrder,
        id: impl Fn(&T) -> RawId,
    ) -> Self {
        let mut items: Vec<T> = found.take(limit.saturating_add(1)).collect();
        let more = items.len() > limit;
        items.truncate(limit);
        let next = items.last().filter(|_| more).map(|last| Cursor {
            after: id(last),
            order,
        });
        Page { items, next }
    }
}
