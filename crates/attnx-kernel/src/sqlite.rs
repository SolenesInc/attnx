use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, VecDeque};
use std::rc::Rc;

use futures::FutureExt;
use futures::future::{LocalBoxFuture, ready};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::batch::{
    Actions, Base, Batch, Change, CheckState, Content, Refusal, Write, actions, claim, copied,
    replay,
};
use crate::ids::{
    ConversationId, DocumentId, EntryId, MAX_NUMBER, ROOT_CONVERSATION, RawId, Seq, SubmissionId,
    TaskId,
};
use crate::records::{
    ConversationRecord, DocumentAddress, DocumentRecord, EntryRecord, Point, Scope,
    SubmissionRecord, TaskRecord,
};
use crate::storage::{
    Call, ConversationQuery, Cursor, DocumentQuery, EntryQuery, Page, PruneOutcome, PruneRequest,
    Records, ScanOrder, ScanStart, Storage, StorageError, Stored, StoredDocument, StoredEntry,
    SubmissionQuery, TaskQuery,
};

/// One forward-only SQLite schema migration step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SqliteMigration {
    pub version: i64,
    pub statements: &'static [&'static str],
}

/// Ordered forward-only SQLite schema migrations applied when opening a session.
pub const SQLITE_MIGRATIONS: &[SqliteMigration] = &[
    SqliteMigration {
        version: 1,
        statements: &[
            include_str!("schema.sql"),
            "INSERT INTO session (singleton, schema, next_id, next_seq) VALUES (1, 1, 2, 1)",
        ],
    },
    SqliteMigration {
        version: 2,
        statements: &[
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY) STRICT",
            "INSERT INTO schema_migrations (version) VALUES (1)",
            "CREATE INDEX documents_by_scope_kind ON documents (scope, owner, kind, id)",
            "CREATE INDEX tasks_by_abort_requested ON tasks (abort_requested, id)",
            "CREATE INDEX tasks_by_background ON tasks (background, id)",
        ],
    },
    SqliteMigration {
        version: 3,
        statements: &[
            "ALTER TABLE session ADD COLUMN initialized INTEGER NOT NULL DEFAULT 0",
            "UPDATE session SET initialized = 1 WHERE EXISTS (SELECT 1 FROM conversations)",
            "ALTER TABLE conversations ADD COLUMN parent_conversation INTEGER",
            "ALTER TABLE conversations ADD COLUMN prunable INTEGER NOT NULL DEFAULT 0",
            "UPDATE conversations SET parent_conversation = CAST(json_extract(record, '$.parent.conversationId') AS INTEGER) WHERE json_extract(record, '$.parent.conversationId') IS NOT NULL",
            "CREATE INDEX conversations_by_parent_conversation ON conversations (parent_conversation, id)",
        ],
    },
];

/// The latest SQLite schema version understood by this build.
pub const SQLITE_SCHEMA_VERSION: i64 = 3;

/// The SQLite that a host has: a file, or the database of a Durable Object.
pub trait Sql {
    fn query(&self, sql: &str, values: &[SqlValue]) -> Result<Vec<Vec<SqlValue>>, StorageError>;

    /// Runs `work` in one transaction and undoes all of it when `work` fails.
    fn transaction(
        &self,
        work: &mut dyn FnMut() -> Result<(), StorageError>,
    ) -> Result<(), StorageError>;

    /// Runs a multi-statement read inside one consistent snapshot when supported by the host.
    /// Hosts without concurrent writers (such as a Durable Object) run `work` directly.
    fn read_transaction(
        &self,
        work: &mut dyn FnMut() -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        work()
    }

    /// Resolves once every transaction before it survives a crash.
    fn sync(&self) -> LocalBoxFuture<'_, Result<(), StorageError>>;

    /// Reclaims freed pages after pruning when the host manages a file-backed SQLite database.
    fn reclaim(&self) -> Result<(), StorageError> {
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum SqlValue {
    Null,
    /// At most `MAX_NUMBER` + 1, which a Durable Object still returns exactly.
    Integer(i64),
    Text(String),
}

macro_rules! sql_values {
    ($($id:ident),+ $(,)?) => {$(
        impl From<$id> for SqlValue {
            fn from(id: $id) -> Self {
                SqlValue::Integer(id.0 as i64)
            }
        }
    )+};
}

sql_values!(
    RawId,
    ConversationId,
    EntryId,
    TaskId,
    SubmissionId,
    DocumentId,
    Seq
);

impl From<bool> for SqlValue {
    fn from(value: bool) -> Self {
        SqlValue::Integer(value.into())
    }
}

impl From<String> for SqlValue {
    fn from(text: String) -> Self {
        SqlValue::Text(text)
    }
}

impl From<&str> for SqlValue {
    fn from(text: &str) -> Self {
        SqlValue::Text(text.into())
    }
}

impl<T: Into<SqlValue>> From<Option<T>> for SqlValue {
    fn from(value: Option<T>) -> Self {
        value.map_or(SqlValue::Null, Into::into)
    }
}

/// Keeps a session in a SQLite database.
pub struct SqliteStorage<D> {
    tables: RefCell<Option<Rc<Tables<D>>>>,
    next_id: Cell<u64>,
}

impl<D: Sql> SqliteStorage<D> {
    pub fn open(sql: D) -> Result<Self, StorageError> {
        Self::open_with_migrations(sql, SQLITE_MIGRATIONS)
    }

    /// Opens SQLite storage using an explicit ordered list of forward-only migrations.
    pub fn open_with_migrations(
        sql: D,
        migrations: &[SqliteMigration],
    ) -> Result<Self, StorageError> {
        let mut tables = Tables { sql, schema: 0 };
        let (next_id, schema) = tables.set_up(migrations)?;
        tables.schema = schema;
        Ok(SqliteStorage {
            tables: RefCell::new(Some(Rc::new(tables))),
            next_id: Cell::new(next_id),
        })
    }

    /// Opens a read-only view of an already-migrated SQLite database without writing to it.
    pub fn open_read_only(sql: D) -> Self {
        SqliteStorage {
            tables: RefCell::new(Some(Rc::new(Tables {
                sql,
                schema: SQLITE_SCHEMA_VERSION,
            }))),
            next_id: Cell::new(0),
        }
    }

    /// The next ID above every stored and minted one.
    pub fn next_id(&self) -> u64 {
        self.next_id.get()
    }

    /// Stores `batches` synchronously using `minted` as the floor for `session.next_id`.
    /// Intended for hosts whose `Sql::transaction` commit is already durable (e.g. a dedicated
    /// SQLite writer thread with `synchronous = FULL`).
    pub fn commit_sync(
        &self,
        batches: &[Batch],
        minted: u64,
    ) -> Result<(Stored, u64), StorageError> {
        let tables = self.tables()?;
        let floor = self.next_id.get().max(minted);
        let (stored, next_id) = tables.store(batches, floor)?;
        self.next_id.set(next_id);
        Ok((stored, next_id))
    }

    /// Prunes closed conversations and standalone documents synchronously, then reclaims freed
    /// pages when supported by the host `Sql` implementation.
    pub fn prune_sync(&self, request: &PruneRequest) -> Result<PruneOutcome, StorageError> {
        let tables = self.tables()?;
        let outcome = tables.prune(request)?;
        if !outcome.deleted_conversations.is_empty() || !outcome.deleted_documents.is_empty() {
            tables.sql.reclaim()?;
        }
        Ok(outcome)
    }

    fn tables(&self) -> Result<Rc<Tables<D>>, StorageError> {
        let closed = || StorageError::Failed("the storage is closed".into());
        self.tables.borrow().clone().ok_or_else(closed)
    }

    fn read<'a, T: 'a>(
        &self,
        read: impl FnOnce(&Tables<D>) -> Result<T, StorageError>,
    ) -> Call<'a, T> {
        ready(self.tables().and_then(|tables| read(&tables))).boxed_local()
    }
}

type Row = Vec<SqlValue>;

struct Tables<D> {
    sql: D,
    schema: i64,
}

impl<D: Sql> Tables<D> {
    /// Creates or migrates the tables of a session in strict ascending version order and returns
    /// `(next_id, schema_version)`. Refuses a database written by a newer schema without mutating
    /// anything.
    fn set_up(&self, migrations: &[SqliteMigration]) -> Result<(u64, i64), StorageError> {
        let target = migrations.last().map(|m| m.version).ok_or_else(|| {
            StorageError::Failed("SQLite storage requires at least one migration.".into())
        })?;
        for (index, migration) in migrations.iter().enumerate() {
            let expected = (index as i64) + 1;
            if migration.version != expected {
                return Err(StorageError::Failed(format!(
                    "SQLite migrations must be numbered sequentially starting at 1. Expected version {expected}, got {}.",
                    migration.version
                )));
            }
        }
        // Inspect existing schema before starting any mutating transaction so a newer schema is
        // refused with zero writes.
        let created = "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'session'";
        let current = if self.sql.query(created, &[])?.is_empty() {
            0
        } else {
            let schema = self.sql.query("SELECT schema FROM session", &[])?;
            let row = schema
                .first()
                .ok_or_else(|| StorageError::Failed("the session row is missing".into()))?;
            let version = integer(row, 0).map_err(StorageError::Failed)? as i64;
            if version > target {
                return Err(StorageError::NewerSchema {
                    found: version,
                    supported: target,
                });
            }
            if version < 1 {
                return Err(StorageError::Failed(format!(
                    "This session file has an invalid schema version ({version}). Expected version 1 through {target}."
                )));
            }
            version
        };
        if current < target {
            self.sql.transaction(&mut || {
                for migration in migrations.iter().filter(|m| m.version > current) {
                    for chunk in migration.statements {
                        for statement in chunk.split(';').map(str::trim).filter(|s| !s.is_empty()) {
                            self.sql.query(statement, &[])?;
                        }
                    }
                    if migration.version >= 2 {
                        self.sql.query(
                            "INSERT INTO schema_migrations (version) VALUES (?)",
                            &[SqlValue::Integer(migration.version)],
                        )?;
                        self.sql.query(
                            "UPDATE session SET schema = ?",
                            &[SqlValue::Integer(migration.version)],
                        )?;
                    }
                }
                Ok(())
            })?;
        }
        let row = self.sql.query("SELECT next_id FROM session", &[])?;
        let first = row
            .first()
            .ok_or_else(|| StorageError::Failed("the session row is missing".into()))?;
        let next_id = integer(first, 0).map_err(StorageError::Failed)?;
        Ok((next_id, target))
    }

    fn read_snapshot<T>(
        &self,
        mut work: impl FnMut() -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let mut result = None;
        self.sql.read_transaction(&mut || {
            result = Some(work()?);
            Ok(())
        })?;
        result.ok_or_else(|| StorageError::Failed("the read transaction did not run".into()))
    }

    fn rows(&self, sql: &str, values: &[SqlValue]) -> Result<Vec<Row>, StorageError> {
        self.sql.query(sql, values)
    }

    fn record<T: DeserializeOwned>(
        &self,
        sql: &str,
        values: &[SqlValue],
    ) -> Result<Option<T>, StorageError> {
        Ok(self.records(sql, values)?.pop())
    }

    fn records<T: DeserializeOwned>(
        &self,
        sql: &str,
        values: &[SqlValue],
    ) -> Result<Vec<T>, StorageError> {
        let rows = self.rows(sql, values)?;
        rows.iter()
            .map(|row| json(row, 0).map_err(StorageError::Failed))
            .collect()
    }

    fn scan<T: DeserializeOwned>(
        &self,
        table: &str,
        filter: Filter,
        start: ScanStart,
        limit: usize,
        id: impl Fn(&T) -> RawId,
    ) -> Result<Page<T>, StorageError> {
        let (sql, values) = filter.select(table, start, limit.saturating_add(1));
        let found: Vec<T> = self.records(&sql, &values)?;
        Ok(Page::collect(found.into_iter(), limit, start.order, id))
    }

    /// Returns the next ID as well, which is above every minted and every stored one.
    fn store(&self, batches: &[Batch], minted: u64) -> Result<(Stored, u64), StorageError> {
        let mut result = None;
        self.sql.transaction(&mut || {
            let rows = self
                .sql
                .query("SELECT next_id, next_seq FROM session", &[])?;
            let row = rows
                .first()
                .ok_or_else(|| StorageError::Failed("the session row is missing".into()))?;
            let mut next_id = integer(row, 0).map_err(StorageError::Failed)?.max(minted);
            let mut next_seq = integer(row, 1).map_err(StorageError::Failed)?;
            let mut stored = Stored {
                seqs: Vec::with_capacity(batches.len()),
                refused: None,
            };
            let mut wrote_conversation = false;
            for batch in batches {
                match self.store_batch(batch, Seq(next_seq))? {
                    Ok(()) => {
                        stored.seqs.push(Seq(next_seq));
                        next_seq += 1;
                        if batch
                            .iter()
                            .any(|write| matches!(write, Write::Conversation(_)))
                        {
                            wrote_conversation = true;
                        }
                        let claimed = batch.iter().filter_map(claim).map(|(id, _)| id.0 + 1);
                        next_id = claimed.fold(next_id, u64::max);
                    }
                    Err(refusal) => {
                        stored.refused = Some(refusal);
                        break;
                    }
                }
            }
            if self.schema >= 3 && wrote_conversation {
                self.sql.query(
                    "UPDATE session SET next_id = ?, next_seq = ?, initialized = 1",
                    &[RawId(next_id).into(), Seq(next_seq).into()],
                )?;
            } else {
                self.sql.query(
                    "UPDATE session SET next_id = ?, next_seq = ?",
                    &[RawId(next_id).into(), Seq(next_seq).into()],
                )?;
            }
            result = Some((stored, next_id));
            Ok(())
        })?;
        result.ok_or_else(|| StorageError::Failed("the transaction did not run".into()))
    }

    /// Checks the whole batch before it writes any of it, because a Durable Object has no savepoints.
    fn store_batch(&self, batch: &Batch, seq: Seq) -> Result<Result<(), Refusal>, StorageError> {
        let mut actions = match actions(batch) {
            Ok(actions) => actions,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let mut check = self.read_check_state(batch, &actions)?;
        if let Err(refusal) = check.check(batch, &actions) {
            return Ok(Err(refusal));
        }
        for action in actions.values_mut() {
            if let Some(Change::Copy(document, source, at)) = action.change {
                let found = match self.read_document(source, at) {
                    Err(
                        error @ (StorageError::Failed(_)
                        | StorageError::Corrupt(_)
                        | StorageError::NewerSchema { .. }),
                    ) => return Err(error),
                    found => found,
                };
                match copied(document, source, found) {
                    Ok(base) => {
                        let base = std::borrow::Cow::Owned(base);
                        action.change = Some(Change::Create(document, base));
                    }
                    Err(refusal) => return Ok(Err(refusal)),
                }
            }
        }
        check.apply(batch, &actions, seq);
        for write in batch {
            self.write_record(write, seq)?;
        }
        for (id, action) in &actions {
            let record = &check.documents[id];
            self.write_document(record, action.change.as_ref(), action.retire, seq)?;
        }
        Ok(Ok(()))
    }

    fn read_check_state(
        &self,
        batch: &Batch,
        actions: &Actions<'_>,
    ) -> Result<CheckState, StorageError> {
        let mut state = CheckState::default();
        for (id, _) in batch.iter().filter_map(claim) {
            let sql = "SELECT kind FROM record_ids WHERE id = ?";
            if let Some(row) = self.sql.query(sql, &[id.into()])?.first() {
                state
                    .claimed
                    .insert(id, named(row, 0).map_err(StorageError::Failed)?);
            }
        }
        for (id, action) in actions {
            let sql = "SELECT record FROM documents WHERE id = ?";
            if let Some(row) = self.sql.query(sql, &[(*id).into()])?.first() {
                state
                    .documents
                    .insert(*id, json(row, 0).map_err(StorageError::Failed)?);
            }
            let sql = "SELECT version FROM document_contents WHERE document = ? ORDER BY seq DESC LIMIT 1";
            if let Some(row) = self.sql.query(sql, &[(*id).into()])?.first() {
                state
                    .versions
                    .insert(*id, integer(row, 0).map_err(StorageError::Failed)? as u32);
            }
            let created = action.change.as_ref().and_then(Change::created);
            if let Some(address) = created.map(|document| document.address()) {
                let (sql, values) = at_address(&address, Point::Current);
                if let Some(row) = self.sql.query(&sql, &values)?.first() {
                    let current: DocumentRecord = json(row, 0).map_err(StorageError::Failed)?;
                    state.current.insert(address, current.document.id);
                }
            }
        }
        for record in state.documents.values() {
            if record.retired_at.is_none() {
                let address = record.document.address();
                state.current.entry(address).or_insert(record.document.id);
            }
        }
        Ok(state)
    }

    fn write_record(&self, write: &Write, seq: Seq) -> Result<(), StorageError> {
        if let Some((id, kind)) = claim(write) {
            self.sql.query(
                "INSERT OR IGNORE INTO record_ids (id, kind) VALUES (?, ?)",
                &[id.into(), name(&kind).map_err(StorageError::Failed)?.into()],
            )?;
        }
        match write {
            Write::Conversation(record) if self.schema >= 3 => self.sql.query(
                "INSERT INTO conversations (id, owner_conversation, owner_task, parent_conversation, record) VALUES (?, ?, ?, ?, ?)",
                &[
                    record.id.into(),
                    record.owner.map(|owner| owner.conversation_id).into(),
                    record.owner.map(|owner| owner.task_id).into(),
                    record.parent.map(|parent| parent.conversation_id).into(),
                    text(record).map_err(StorageError::Failed)?,
                ],
            )?,
            Write::Conversation(record) => self.sql.query(
                "INSERT INTO conversations (id, owner_conversation, owner_task, record) VALUES (?, ?, ?, ?)",
                &[
                    record.id.into(),
                    record.owner.map(|owner| owner.conversation_id).into(),
                    record.owner.map(|owner| owner.task_id).into(),
                    text(record).map_err(StorageError::Failed)?,
                ],
            )?,
            Write::Entry(record) => self.sql.query(
                "INSERT INTO entries (id, conversation, head, commit_seq, record) VALUES (?, ?, ?, ?, ?)",
                &[
                    record.id.into(),
                    record.conversation_id.into(),
                    record.head.into(),
                    seq.into(),
                    text(record).map_err(StorageError::Failed)?,
                ],
            )?,
            Write::Task(record) => self.sql.query(
                "INSERT OR REPLACE INTO tasks (id, conversation, kind, status, abort_requested, background, record)
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
                &[
                    record.id.into(),
                    record.conversation_id.into(),
                    record.kind.as_str().into(),
                    name(&record.state.status())
                        .map_err(StorageError::Failed)?
                        .into(),
                    record.abort_requested.into(),
                    record.background.into(),
                    text(record).map_err(StorageError::Failed)?,
                ],
            )?,
            Write::Submission(record) => self.sql.query(
                "INSERT OR REPLACE INTO submissions (id, conversation, request, status, record)
                 VALUES (?, ?, ?, ?, ?)",
                &[
                    record.id.into(),
                    record.conversation_id.into(),
                    record.request_id.as_deref().into(),
                    name(&record.status()).map_err(StorageError::Failed)?.into(),
                    text(record).map_err(StorageError::Failed)?,
                ],
            )?,
            Write::CreateDocument(..)
            | Write::CopyDocument { .. }
            | Write::ChangeDocument(..)
            | Write::RetireDocument(_) => return Ok(()),
        };
        Ok(())
    }

    fn write_document(
        &self,
        record: &DocumentRecord,
        change: Option<&Change<'_>>,
        retire: bool,
        seq: Seq,
    ) -> Result<(), StorageError> {
        let id = record.document.id;
        let created = change.and_then(Change::created).is_some();
        if created || retire {
            let (scope, owner) = scope_columns(record.document.lifetime.scope());
            self.sql.query(
                "INSERT OR REPLACE INTO documents (id, kind, key, scope, owner, created_at, retired_at, record)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                &[
                    id.into(),
                    record.document.kind.as_str().into(),
                    record.document.key.as_deref().into(),
                    scope,
                    owner,
                    record.created_at.into(),
                    record.retired_at.into(),
                    text(record).map_err(StorageError::Failed)?,
                ],
            )?;
        }
        let content = match change {
            Some(Change::Create(_, base)) => Some((
                true,
                base.version,
                text(&base.value).map_err(StorageError::Failed)?,
            )),
            Some(Change::Content(Content::Base(base))) => Some((
                true,
                base.version,
                text(&base.value).map_err(StorageError::Failed)?,
            )),
            Some(Change::Content(Content::Delta { version, ops })) => {
                Some((false, *version, text(ops).map_err(StorageError::Failed)?))
            }
            Some(Change::Copy(..)) | None => None,
        };
        let replaces_the_past = matches!(content, Some((true, ..))) && !created;
        if (retire || replaces_the_past) && !record.document.lifetime.keeps_history() {
            self.sql.query(
                "DELETE FROM document_contents WHERE document = ?",
                &[id.into()],
            )?;
            if retire {
                return Ok(());
            }
        }
        if let Some((is_base, version, content)) = content {
            self.sql.query(
                "INSERT INTO document_contents (document, seq, is_base, version, content) VALUES (?, ?, ?, ?, ?)",
                &[
                    id.into(),
                    seq.into(),
                    is_base.into(),
                    SqlValue::Integer(version.into()),
                    content,
                ],
            )?;
        }
        Ok(())
    }

    fn read_document(
        &self,
        id: DocumentId,
        at: Point,
    ) -> Result<Option<StoredDocument>, StorageError> {
        let sql = "SELECT record FROM documents WHERE id = ?";
        let Some(record) = self.record::<DocumentRecord>(sql, &[id.into()])? else {
            return Ok(None);
        };
        let newest = match at {
            Point::Current => Seq(MAX_NUMBER),
            Point::At(_) if !record.document.lifetime.keeps_history() => {
                return Err(StorageError::Request(format!(
                    "document {id} does not retain historical content"
                )));
            }
            Point::At(seq) => seq,
        };
        if !record.alive_at(at) {
            return Ok(None);
        }
        let rows = self.rows(
            "SELECT is_base, version, content FROM document_contents
             WHERE document = ?1 AND seq <= ?2 AND seq >= (
                 SELECT max(seq) FROM document_contents WHERE document = ?1 AND is_base = 1 AND seq <= ?2
             ) ORDER BY seq",
            &[id.into(), newest.into()],
        )?;
        let mut contents = rows
            .iter()
            .map(content)
            .collect::<Result<Vec<_>, _>>()
            .map_err(StorageError::Failed)?
            .into_iter();
        match contents.next() {
            Some(Content::Base(base)) => replay(record, base, contents).map(Some),
            _ => Err(StorageError::Failed(format!("document {id} has no base"))),
        }
    }

    /// The fork chain from the conversation back to the oldest one that can hold an entry at or
    /// after `oldest`, each with the newest entry that it shows.
    fn segments(
        &self,
        conversation: ConversationId,
        oldest: Option<EntryId>,
        newest: Option<EntryId>,
    ) -> Result<Vec<(ConversationId, EntryId)>, StorageError> {
        let mut segments = Vec::new();
        let mut next = conversation;
        let mut newest = newest.unwrap_or(EntryId(MAX_NUMBER));
        loop {
            let sql = "SELECT record FROM conversations WHERE id = ?";
            let record: ConversationRecord = self
                .record(sql, &[next.into()])?
                .ok_or_else(|| StorageError::Request(format!("unknown conversation {next}")))?;
            segments.push((next, newest));
            let Some(parent) = record.parent else { break };
            newest = newest.min(parent.at);
            if oldest.is_some_and(|oldest| newest < oldest) {
                break;
            }
            next = parent.conversation_id;
        }
        Ok(segments)
    }

    fn prune(&self, request: &PruneRequest) -> Result<PruneOutcome, StorageError> {
        if self.schema < 3 {
            return Err(StorageError::Failed(
                "pruning requires SQLite schema version 3 or newer".into(),
            ));
        }
        let mut result = None;
        self.sql.transaction(&mut || {
            let mut outcome = PruneOutcome::default();

            let mut seen_docs = BTreeSet::new();
            for &doc_id in &request.documents {
                if !seen_docs.insert(doc_id) {
                    continue;
                }
                if self
                    .rows("SELECT 1 FROM documents WHERE id = ?", &[doc_id.into()])?
                    .is_empty()
                {
                    continue;
                }
                self.sql.query(
                    "DELETE FROM document_contents WHERE document = ?",
                    &[doc_id.into()],
                )?;
                self.sql
                    .query("DELETE FROM record_ids WHERE id = ?", &[doc_id.into()])?;
                self.sql
                    .query("DELETE FROM documents WHERE id = ?", &[doc_id.into()])?;
                outcome.deleted_documents.push(doc_id);
            }

            let busy: BTreeSet<ConversationId> =
                request.busy_conversations.iter().copied().collect();

            // Always mark every requested, existing conversation so busy or parent chats are
            // retried on later prunes instead of being forgotten.
            let mut seen_convs = BTreeSet::new();
            for &id in &request.conversations {
                if !seen_convs.insert(id) {
                    continue;
                }
                if self
                    .rows("SELECT 1 FROM conversations WHERE id = ?", &[id.into()])?
                    .is_empty()
                {
                    continue;
                }
                self.sql.query(
                    "UPDATE conversations SET prunable = 1 WHERE id = ?",
                    &[id.into()],
                )?;
            }

            // Retry every conversation currently marked prunable (newly requested or deferred earlier).
            let mut queue: VecDeque<ConversationId> = VecDeque::new();
            for row in self.rows(
                "SELECT id FROM conversations WHERE prunable = 1 ORDER BY id ASC",
                &[],
            )? {
                let id = ConversationId(integer(&row, 0).map_err(StorageError::Failed)?);
                queue.push_back(id);
            }

            while let Some(id) = queue.pop_front() {
                if busy.contains(&id) {
                    continue;
                }
                let rows = self.rows(
                    "SELECT parent_conversation, owner_conversation, prunable FROM conversations WHERE id = ?",
                    &[id.into()],
                )?;
                let Some(row) = rows.first() else {
                    continue;
                };
                let prunable = integer(row, 2).map_err(StorageError::Failed)? != 0;
                if !prunable || self.has_live_tasks(id)? || self.has_child_conversation(id)? {
                    continue;
                }
                let parent_id = optional_integer(row, 0)
                    .map_err(StorageError::Failed)?
                    .map(ConversationId);
                let owner_id = optional_integer(row, 1)
                    .map_err(StorageError::Failed)?
                    .map(ConversationId);
                self.delete_conversation(id)?;
                outcome.deleted_conversations.push(id);
                if let Some(parent_id) = parent_id {
                    queue.push_back(parent_id);
                }
                if let Some(owner_id) = owner_id
                    && Some(owner_id) != parent_id
                {
                    queue.push_back(owner_id);
                }
            }

            for row in self.rows(
                "SELECT id FROM conversations WHERE prunable = 1 ORDER BY id ASC",
                &[],
            )? {
                let id = ConversationId(integer(&row, 0).map_err(StorageError::Failed)?);
                outcome.deferred_conversations.push(id);
            }

            result = Some(outcome);
            Ok(())
        })?;
        result.ok_or_else(|| StorageError::Failed("the prune transaction did not run".into()))
    }

    fn has_live_tasks(&self, id: ConversationId) -> Result<bool, StorageError> {
        Ok(!self
            .rows(
                "SELECT 1 FROM tasks WHERE conversation = ? AND status != 'terminal' LIMIT 1",
                &[id.into()],
            )?
            .is_empty())
    }

    fn has_child_conversation(&self, id: ConversationId) -> Result<bool, StorageError> {
        if !self
            .rows(
                "SELECT 1 FROM conversations WHERE parent_conversation = ? LIMIT 1",
                &[id.into()],
            )?
            .is_empty()
        {
            return Ok(true);
        }
        Ok(!self
            .rows(
                "SELECT 1 FROM conversations WHERE owner_conversation = ? LIMIT 1",
                &[id.into()],
            )?
            .is_empty())
    }

    fn delete_conversation(&self, id: ConversationId) -> Result<(), StorageError> {
        let param = [id.into()];
        self.sql.query(
            "DELETE FROM document_contents WHERE document IN (
                SELECT id FROM documents WHERE scope = 'task' AND owner IN (
                    SELECT id FROM tasks WHERE conversation = ?
                )
            )",
            &param,
        )?;
        self.sql.query(
            "DELETE FROM record_ids WHERE id IN (
                SELECT id FROM documents WHERE scope = 'task' AND owner IN (
                    SELECT id FROM tasks WHERE conversation = ?
                )
            )",
            &param,
        )?;
        self.sql.query(
            "DELETE FROM documents WHERE scope = 'task' AND owner IN (
                SELECT id FROM tasks WHERE conversation = ?
            )",
            &param,
        )?;
        self.sql.query(
            "DELETE FROM document_contents WHERE document IN (
                SELECT id FROM documents WHERE scope = 'conversation' AND owner = ?
            )",
            &param,
        )?;
        self.sql.query(
            "DELETE FROM record_ids WHERE id IN (
                SELECT id FROM documents WHERE scope = 'conversation' AND owner = ?
            )",
            &param,
        )?;
        self.sql.query(
            "DELETE FROM documents WHERE scope = 'conversation' AND owner = ?",
            &param,
        )?;
        self.sql.query(
            "DELETE FROM record_ids WHERE id IN (SELECT id FROM entries WHERE conversation = ?)",
            &param,
        )?;
        self.sql
            .query("DELETE FROM entries WHERE conversation = ?", &param)?;
        self.sql.query(
            "DELETE FROM record_ids WHERE id IN (SELECT id FROM tasks WHERE conversation = ?)",
            &param,
        )?;
        self.sql
            .query("DELETE FROM tasks WHERE conversation = ?", &param)?;
        self.sql.query(
            "DELETE FROM record_ids WHERE id IN (SELECT id FROM submissions WHERE conversation = ?)",
            &param,
        )?;
        self.sql
            .query("DELETE FROM submissions WHERE conversation = ?", &param)?;
        self.sql
            .query("DELETE FROM record_ids WHERE id = ?", &param)?;
        self.sql
            .query("DELETE FROM conversations WHERE id = ?", &param)?;
        Ok(())
    }

    fn read_entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<Page<EntryRecord>, StorageError> {
        let start = ScanStart::new(query.order, cursor, ScanOrder::Descending)?;
        let mut segments = self.segments(query.conversation, query.oldest, query.newest)?;
        if start.order == ScanOrder::Ascending {
            segments.reverse();
        }
        let wanted = limit.saturating_add(1);
        let mut found = Vec::new();
        for (conversation, newest) in segments {
            let mut filter = Filter::default();
            filter.is("conversation", conversation);
            filter.on("id <= ?", newest);
            if let Some(oldest) = query.oldest {
                filter.on("id >= ?", oldest);
            }
            let (sql, values) = filter.select("entries", start, wanted - found.len());
            found.extend(self.records::<EntryRecord>(&sql, &values)?);
            if found.len() == wanted {
                break;
            }
        }
        Ok(Page::collect(
            found.into_iter(),
            limit,
            start.order,
            |entry| entry.id.into(),
        ))
    }
}

impl<D: Sql> Storage for SqliteStorage<D> {
    fn commit<'a>(&'a self, batches: &'a [Batch]) -> Call<'a, Stored> {
        async move {
            let tables = self.tables()?;
            let (stored, next_id) = tables.store(batches, self.next_id.get())?;
            self.next_id.set(next_id);
            tables.sql.sync().await?;
            Ok(stored)
        }
        .boxed_local()
    }

    fn prune<'a>(&'a self, request: &'a PruneRequest) -> Call<'a, PruneOutcome> {
        async move {
            let tables = self.tables()?;
            let outcome = tables.prune(request)?;
            if !outcome.deleted_conversations.is_empty() || !outcome.deleted_documents.is_empty() {
                tables.sql.reclaim()?;
            }
            tables.sql.sync().await?;
            Ok(outcome)
        }
        .boxed_local()
    }

    fn mint_id(&self) -> Call<'_, RawId> {
        self.read(|_| {
            let id = self.next_id.get();
            if id > MAX_NUMBER {
                return Err(StorageError::Failed("the ID space is exhausted".into()));
            }
            self.next_id.set(id + 1);
            Ok(RawId(id))
        })
    }

    fn close(&self) -> Result<(), StorageError> {
        self.tables.borrow_mut().take();
        Ok(())
    }
}

impl<D: Sql> Records for SqliteStorage<D> {
    fn session_initialized(&self) -> Call<'_, bool> {
        self.read(|tables| {
            if tables.schema >= 3 {
                let rows = tables.rows("SELECT initialized FROM session", &[])?;
                let row = rows
                    .first()
                    .ok_or_else(|| StorageError::Failed("the session row is missing".into()))?;
                Ok(integer(row, 0).map_err(StorageError::Failed)? != 0)
            } else {
                Ok(tables
                    .record::<ConversationRecord>(
                        "SELECT record FROM conversations WHERE id = ?",
                        &[ROOT_CONVERSATION.into()],
                    )?
                    .is_some())
            }
        })
    }

    fn conversation(&self, id: ConversationId) -> Call<'_, Option<ConversationRecord>> {
        let sql = "SELECT record FROM conversations WHERE id = ?";
        self.read(|tables| tables.record(sql, &[id.into()]))
    }

    fn scan_conversations(
        &self,
        query: ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<ConversationRecord>> {
        self.read(|tables| {
            let start = ScanStart::new(query.order, cursor, ScanOrder::Ascending)?;
            let mut filter = Filter::default();
            filter.is_if("owner_conversation", query.owner_conversation);
            filter.is_if("owner_task", query.owner_task);
            tables.scan(
                "conversations",
                filter,
                start,
                limit,
                |c: &ConversationRecord| c.id.into(),
            )
        })
    }

    fn entry(&self, id: EntryId) -> Call<'_, Option<StoredEntry>> {
        self.read(|tables| tables.read_entry(id))
    }

    fn visible_entry(
        &self,
        conversation: ConversationId,
        id: EntryId,
    ) -> Call<'_, Option<StoredEntry>> {
        self.read(|tables| {
            tables.read_snapshot(|| {
                let segments = tables.segments(conversation, Some(id), Some(id))?;
                let stored = tables.read_entry(id)?;
                Ok(stored.filter(|stored| {
                    let holder = stored.entry.conversation_id;
                    segments
                        .iter()
                        .any(|(conversation, _)| *conversation == holder)
                }))
            })
        })
    }

    fn latest_head_marker(
        &self,
        conversation: ConversationId,
        cutoff: Option<EntryId>,
    ) -> Call<'_, Option<EntryRecord>> {
        self.read(|tables| {
            tables.read_snapshot(|| {
                for (conversation, newest) in tables.segments(conversation, None, cutoff)? {
                    let marker = tables.record(
                        "SELECT record FROM entries WHERE conversation = ? AND id <= ?
                         AND head IS NOT NULL ORDER BY id DESC LIMIT 1",
                        &[conversation.into(), newest.into()],
                    )?;
                    if marker.is_some() {
                        return Ok(marker);
                    }
                }
                Ok(None)
            })
        })
    }

    fn scan_entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<EntryRecord>> {
        self.read(|tables| tables.read_snapshot(|| tables.read_entries(query, limit, cursor)))
    }

    fn task(&self, id: TaskId) -> Call<'_, Option<TaskRecord>> {
        let sql = "SELECT record FROM tasks WHERE id = ?";
        self.read(|tables| tables.record(sql, &[id.into()]))
    }

    fn scan_tasks(
        &self,
        query: TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<TaskRecord>> {
        self.read(|tables| {
            let start = ScanStart::new(query.order, cursor, ScanOrder::Ascending)?;
            let mut filter = Filter::default();
            filter.is_if("conversation", query.conversation);
            filter.is_if("kind", query.kind);
            filter.is_if("status", name_of(&query.status)?);
            filter.is_if("abort_requested", query.abort_requested);
            filter.is_if("background", query.background);
            tables.scan("tasks", filter, start, limit, |task: &TaskRecord| {
                task.id.into()
            })
        })
    }

    fn submission(&self, id: SubmissionId) -> Call<'_, Option<SubmissionRecord>> {
        let sql = "SELECT record FROM submissions WHERE id = ?";
        self.read(|tables| tables.record(sql, &[id.into()]))
    }

    fn submission_by_request(
        &self,
        conversation: ConversationId,
        request_id: &str,
    ) -> Call<'_, Option<SubmissionRecord>> {
        let sql = "SELECT record FROM submissions WHERE conversation = ? AND request = ?";
        self.read(|tables| tables.record(sql, &[conversation.into(), request_id.into()]))
    }

    fn scan_submissions(
        &self,
        query: SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<SubmissionRecord>> {
        self.read(|tables| {
            let start = ScanStart::new(query.order, cursor, ScanOrder::Ascending)?;
            let mut filter = Filter::default();
            filter.is_if("conversation", query.conversation);
            filter.is_if("status", name_of(&query.status)?);
            tables.scan(
                "submissions",
                filter,
                start,
                limit,
                |s: &SubmissionRecord| s.id.into(),
            )
        })
    }

    fn find_document(
        &self,
        address: &DocumentAddress,
        at: Point,
    ) -> Call<'_, Option<DocumentRecord>> {
        let (sql, values) = at_address(address, at);
        self.read(|tables| tables.record(&sql, &values))
    }

    fn document(&self, id: DocumentId, at: Point) -> Call<'_, Option<StoredDocument>> {
        self.read(|tables| tables.read_snapshot(|| tables.read_document(id, at)))
    }

    fn scan_documents(
        &self,
        query: DocumentQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<DocumentRecord>> {
        self.read(|tables| {
            let start = ScanStart::new(None, cursor, ScanOrder::Ascending)?;
            let (scope, owner) = scope_columns(query.scope);
            let mut filter = Filter::default();
            filter.is("scope", scope);
            filter.is("owner", owner);
            filter.is_if("kind", query.kind);
            filter.alive_at(query.at);
            tables.scan(
                "documents",
                filter,
                start,
                limit,
                |record: &DocumentRecord| record.document.id.into(),
            )
        })
    }
}

impl<D: Sql> Tables<D> {
    fn read_entry(&self, id: EntryId) -> Result<Option<StoredEntry>, StorageError> {
        let sql = "SELECT record, commit_seq FROM entries WHERE id = ?";
        let rows = self.rows(sql, &[id.into()])?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let read = || -> Result<StoredEntry, String> {
            Ok(StoredEntry {
                entry: json(row, 0)?,
                commit_seq: Seq(integer(row, 1)?),
            })
        };
        read().map(Some).map_err(StorageError::Failed)
    }
}

#[derive(Default)]
struct Filter {
    clauses: Vec<String>,
    values: Vec<SqlValue>,
}

impl Filter {
    fn on(&mut self, clause: &str, value: impl Into<SqlValue>) {
        self.clauses.push(clause.into());
        self.values.push(value.into());
    }

    fn is(&mut self, column: &str, value: impl Into<SqlValue>) {
        self.on(&format!("{column} = ?"), value);
    }

    fn is_if(&mut self, column: &str, value: Option<impl Into<SqlValue>>) {
        if let Some(value) = value {
            self.is(column, value);
        }
    }

    fn alive_at(&mut self, point: Point) {
        match point {
            Point::Current => self.clauses.push("retired_at IS NULL".into()),
            Point::At(seq) => {
                self.on("created_at <= ?", seq);
                self.on("(retired_at IS NULL OR retired_at > ?)", seq);
            }
        }
    }

    fn select(mut self, table: &str, start: ScanStart, limit: usize) -> (String, Vec<SqlValue>) {
        let (after, direction) = match start.order {
            ScanOrder::Ascending => ("id > ?", "ASC"),
            ScanOrder::Descending => ("id < ?", "DESC"),
        };
        if let Some(id) = start.after {
            self.on(after, id);
        }
        let filter = match self.clauses.is_empty() {
            true => String::new(),
            false => format!(" WHERE {}", self.clauses.join(" AND ")),
        };
        self.values
            .push(SqlValue::Integer(i64::try_from(limit).unwrap_or(i64::MAX)));
        let sql = format!("SELECT record FROM {table}{filter} ORDER BY id {direction} LIMIT ?");
        (sql, self.values)
    }
}

fn at_address(address: &DocumentAddress, at: Point) -> (String, Vec<SqlValue>) {
    let (scope, owner) = scope_columns(address.scope);
    let mut filter = Filter::default();
    filter.is("kind", address.kind.as_str());
    filter.on("scope = ?", scope);
    filter.on("owner = ?", owner);
    filter.on("key IS ?", address.key.as_deref());
    filter.alive_at(at);
    let sql = format!(
        "SELECT record FROM documents WHERE {}",
        filter.clauses.join(" AND ")
    );
    (sql, filter.values)
}

fn scope_columns(scope: Scope) -> (SqlValue, SqlValue) {
    match scope {
        Scope::Session => ("session".into(), SqlValue::Integer(0)),
        Scope::Conversation { conversation_id } => ("conversation".into(), conversation_id.into()),
        Scope::Task { task_id } => ("task".into(), task_id.into()),
    }
}

fn content(row: &Row) -> Result<Content, String> {
    let version = integer(row, 1)? as u32;
    Ok(match integer(row, 0)? {
        0 => Content::Delta {
            version,
            ops: json(row, 2)?,
        },
        _ => Content::Base(Base {
            version,
            value: json(row, 2)?,
        }),
    })
}

fn optional_integer(row: &Row, column: usize) -> Result<Option<u64>, String> {
    match row.get(column) {
        Some(SqlValue::Null) => Ok(None),
        Some(SqlValue::Integer(number)) => u64::try_from(*number)
            .map(Some)
            .map_err(|_| format!("column {column} holds {number}")),
        other => Err(format!(
            "column {column} holds {other:?}, not a number or null"
        )),
    }
}

fn integer(row: &Row, column: usize) -> Result<u64, String> {
    match row.get(column) {
        Some(SqlValue::Integer(number)) => {
            u64::try_from(*number).map_err(|_| format!("column {column} holds {number}"))
        }
        other => Err(format!("column {column} holds {other:?}, not a number")),
    }
}

/// Reads a value however deep it nests, because a commit stored it at that depth.
fn json<T: DeserializeOwned>(row: &Row, column: usize) -> Result<T, String> {
    match row.get(column) {
        Some(SqlValue::Text(text)) => {
            let mut stored = serde_json::Deserializer::from_str(text);
            stored.disable_recursion_limit();
            T::deserialize(&mut stored).map_err(|error| format!("a stored record: {error}"))
        }
        other => Err(format!("column {column} holds {other:?}, not text")),
    }
}

fn text(record: &impl Serialize) -> Result<SqlValue, String> {
    serde_json::to_string(record)
        .map(SqlValue::Text)
        .map_err(|error| error.to_string())
}

/// A kind or status as a bare word, so that a person or a partial index can match the column.
fn name(value: &impl Serialize) -> Result<String, String> {
    match serde_json::to_value(value) {
        Ok(Value::String(name)) => Ok(name),
        other => Err(format!("{other:?} is not a name")),
    }
}

fn name_of(value: &Option<impl Serialize>) -> Result<Option<String>, StorageError> {
    let name = value.as_ref().map(name).transpose();
    name.map_err(StorageError::Failed)
}

fn named<T: DeserializeOwned>(row: &Row, column: usize) -> Result<T, String> {
    match row.get(column) {
        Some(SqlValue::Text(name)) => serde_json::from_value(Value::String(name.clone()))
            .map_err(|error| format!("column {column}: {error}")),
        other => Err(format!("column {column} holds {other:?}, not a name")),
    }
}
