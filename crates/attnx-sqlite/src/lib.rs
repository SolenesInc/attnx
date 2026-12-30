use std::cell::{Cell, RefCell};
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use attnx_kernel::{
    Batch, Call, ConversationId, ConversationQuery, ConversationRecord, Cursor, DocumentAddress,
    DocumentId, DocumentQuery, DocumentRecord, EntryId, EntryQuery, EntryRecord, MAX_NUMBER, Page,
    Point, PruneOutcome, PruneRequest, RawId, Records, SQLITE_SCHEMA_VERSION, Sql, SqlValue,
    SqliteStorage, Storage, StorageError, Stored, StoredDocument, StoredEntry, SubmissionId,
    SubmissionQuery, SubmissionRecord, TaskId, TaskQuery, TaskRecord,
};
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::{LocalBoxFuture, ready};
use rusqlite::types::{Value, ValueRef};
use rusqlite::{Connection, ErrorCode, OpenFlags, params_from_iter};

/// How long internal reader/writer WAL handoffs wait on a transient SQLite busy status.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Opens the session in the file, and creates both when they do not exist.
///
/// Writes run on a dedicated SQLite writer thread with `synchronous = FULL` and `fullfsync = ON`,
/// reads run concurrently on a separate read-only WAL connection, and an advisory `<path>.lock`
/// file keeps a second opener out without ever unlinking the lock file.
pub fn open(path: impl AsRef<Path>) -> Result<Sqlite, StorageError> {
    Sqlite::open(path.as_ref())
}

/// Returns the advisory lock file path for a SQLite database file (`<path>.lock`).
pub fn lock_path(path: impl AsRef<Path>) -> PathBuf {
    let mut name = path.as_ref().as_os_str().to_os_string();
    name.push(".lock");
    PathBuf::from(name)
}

fn map_sqlite_error(error: rusqlite::Error) -> StorageError {
    match error.sqlite_error_code() {
        Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase) => {
            StorageError::Corrupt(error.to_string())
        }
        Some(ErrorCode::DatabaseBusy) => StorageError::Failed("another process works on it".into()),
        _ => StorageError::Failed(error.to_string()),
    }
}

/// Concurrent WAL SQLite storage backed by a dedicated writer thread, a separate read-only
/// connection on the session thread, and an advisory `.lock` file.
pub struct Sqlite {
    reader: SqliteStorage<ReadOnlyFile>,
    writer: RefCell<Option<WriterHandle>>,
    next_id: Cell<u64>,
}

struct WriterHandle {
    tx: mpsc::Sender<WriterCmd>,
    thread: JoinHandle<Result<(), StorageError>>,
    // Dropped last (after both SQLite connections close) to release the OS advisory lock without
    // unlinking the `.lock` file.
    _lock: std::fs::File,
}

enum WriterCmd {
    Commit {
        batches: Vec<Batch>,
        minted: u64,
        reply: oneshot::Sender<Result<(Stored, u64), StorageError>>,
    },
    Prune {
        request: PruneRequest,
        reply: oneshot::Sender<Result<PruneOutcome, StorageError>>,
    },
}

impl Sqlite {
    pub fn open(path: &Path) -> Result<Self, StorageError> {
        let lock = acquire_lock(path)?;
        let db_path = path.to_path_buf();
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<u64, StorageError>>(1);
        let (writer_tx, writer_rx) = mpsc::channel::<WriterCmd>();
        let writer_thread = thread::Builder::new()
            .name("attnx-sqlite-writer".into())
            .spawn(move || run_writer(db_path, ready_tx, writer_rx))
            .map_err(|error| {
                StorageError::Failed(format!("could not start SQLite writer thread: {error}"))
            })?;

        let next_id = match ready_rx.recv() {
            Ok(Ok(next_id)) => next_id,
            Ok(Err(error)) => {
                let _ = writer_thread.join();
                return Err(error);
            }
            Err(_) => {
                let _ = writer_thread.join();
                return Err(StorageError::Failed(
                    "the SQLite writer thread stopped during open".into(),
                ));
            }
        };

        let reader_file = match ReadOnlyFile::open(path) {
            Ok(reader) => reader,
            Err(error) => {
                drop(writer_tx);
                let _ = writer_thread.join();
                return Err(error);
            }
        };
        let reader = SqliteStorage::open_read_only(reader_file);

        Ok(Sqlite {
            reader,
            writer: RefCell::new(Some(WriterHandle {
                tx: writer_tx,
                thread: writer_thread,
                _lock: lock,
            })),
            next_id: Cell::new(next_id),
        })
    }
}

impl Drop for Sqlite {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn acquire_lock(path: &Path) -> Result<std::fs::File, StorageError> {
    let lock = lock_path(path);
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock)
        .map_err(|error| {
            StorageError::Failed(format!(
                "could not open lock file {}: {error}",
                lock.display()
            ))
        })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => {
            Err(StorageError::Failed("another process works on it".into()))
        }
        Err(std::fs::TryLockError::Error(error)) => Err(StorageError::Failed(format!(
            "could not lock {}: {error}",
            lock.display()
        ))),
    }
}

fn run_writer(
    path: PathBuf,
    ready: mpsc::SyncSender<Result<u64, StorageError>>,
    commands: mpsc::Receiver<WriterCmd>,
) -> Result<(), StorageError> {
    let (file, storage) = match open_writer_storage(&path) {
        Ok(opened) => opened,
        Err(error) => {
            let _ = ready.send(Err(error));
            return Ok(());
        }
    };
    if ready.send(Ok(storage.next_id())).is_err() {
        let _ = storage.close();
        drop(file);
        return Ok(());
    }

    while let Ok(cmd) = commands.recv() {
        match cmd {
            WriterCmd::Commit {
                batches,
                minted,
                reply,
            } => {
                let outcome = storage.commit_sync(&batches, minted);
                let _ = reply.send(outcome);
            }
            WriterCmd::Prune { request, reply } => {
                let outcome = storage.prune_sync(&request);
                let _ = reply.send(outcome);
            }
        }
    }

    // Channel closed: flush WAL cleanly and drop the writer connection before exiting.
    let _ = storage.close();
    let checkpoint = file
        .0
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
        .map_err(map_sqlite_error);
    drop(file);
    checkpoint
}

/// Inspects an existing non-empty database file read-only so a corrupt, newer-schema, or
/// invalid-schema database is refused without ever opening it read-write (preventing WAL
/// checkpoints or rollback-journal mutations on refusal).
fn probe_existing_schema(path: &Path) -> Result<bool, StorageError> {
    let Ok(meta) = std::fs::metadata(path) else {
        return Ok(false);
    };
    if meta.len() == 0 {
        return Ok(false);
    }
    let probe = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(map_sqlite_error)?;
    probe.busy_timeout(BUSY_TIMEOUT).map_err(map_sqlite_error)?;
    let has_session: bool = probe
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'session')",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(map_sqlite_error)?
        != 0;
    if has_session {
        let schema: i64 = probe
            .query_row("SELECT schema FROM session", [], |row| row.get(0))
            .map_err(map_sqlite_error)?;
        if schema > SQLITE_SCHEMA_VERSION {
            return Err(StorageError::NewerSchema {
                found: schema,
                supported: SQLITE_SCHEMA_VERSION,
            });
        }
        if schema < 1 {
            return Err(StorageError::Failed(format!(
                "This session file has an invalid schema version ({schema}). Expected version 1 through {SQLITE_SCHEMA_VERSION}."
            )));
        }
    }
    Ok(has_session)
}

fn open_writer_storage(path: &Path) -> Result<(Rc<File>, SqliteStorage<SharedFile>), StorageError> {
    let has_session = probe_existing_schema(path)?;

    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(map_sqlite_error)?;
    connection
        .busy_timeout(BUSY_TIMEOUT)
        .map_err(map_sqlite_error)?;
    for (pragma, value) in [
        ("locking_mode", "NORMAL"),
        ("synchronous", "FULL"),
        // On Apple systems only `fullfsync` also empties the drive's own cache.
        ("fullfsync", "ON"),
    ] {
        connection
            .pragma_update(None, pragma, value)
            .map_err(map_sqlite_error)?;
    }

    if !has_session {
        // Must be set before the first table is created so SQLite writes the incremental
        // auto_vacuum header from the start.
        connection
            .pragma_update(None, "auto_vacuum", "INCREMENTAL")
            .map_err(map_sqlite_error)?;
    }
    connection
        .pragma_update(None, "journal_mode", "WAL")
        .map_err(map_sqlite_error)?;

    let file = Rc::new(File(connection));
    let storage = SqliteStorage::open(SharedFile(file.clone()))?;

    // Upgraded pre-P1 databases have `auto_vacuum = NONE` (0), which only switches to
    // `INCREMENTAL` (2) after a one-time `VACUUM`. Subsequent opens see `2` and skip it.
    if has_session {
        let mode: i64 = file
            .0
            .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
            .map_err(map_sqlite_error)?;
        if mode != 2 {
            file.0
                .pragma_update(None, "auto_vacuum", "INCREMENTAL")
                .map_err(map_sqlite_error)?;
            file.0.execute_batch("VACUUM").map_err(map_sqlite_error)?;
        }
    }

    Ok((file, storage))
}

impl Storage for Sqlite {
    fn commit<'a>(&'a self, batches: &'a [Batch]) -> Call<'a, Stored> {
        async move {
            let (writer_tx, minted) = {
                let borrow = self.writer.borrow();
                let writer = borrow
                    .as_ref()
                    .ok_or_else(|| StorageError::Failed("the storage is closed".into()))?;
                (writer.tx.clone(), self.next_id.get())
            };
            let (reply_tx, reply_rx) = oneshot::channel();
            writer_tx
                .send(WriterCmd::Commit {
                    batches: batches.to_vec(),
                    minted,
                    reply: reply_tx,
                })
                .map_err(|_| StorageError::Failed("the SQLite writer thread stopped".into()))?;
            let (stored, next_id) = reply_rx
                .await
                .map_err(|_| StorageError::Failed("the SQLite writer thread stopped".into()))??;
            self.next_id.set(self.next_id.get().max(next_id));
            Ok(stored)
        }
        .boxed_local()
    }

    fn prune<'a>(&'a self, request: &'a PruneRequest) -> Call<'a, PruneOutcome> {
        async move {
            let writer_tx = {
                let borrow = self.writer.borrow();
                let writer = borrow
                    .as_ref()
                    .ok_or_else(|| StorageError::Failed("the storage is closed".into()))?;
                writer.tx.clone()
            };
            let (reply_tx, reply_rx) = oneshot::channel();
            writer_tx
                .send(WriterCmd::Prune {
                    request: request.clone(),
                    reply: reply_tx,
                })
                .map_err(|_| StorageError::Failed("the SQLite writer thread stopped".into()))?;
            reply_rx
                .await
                .map_err(|_| StorageError::Failed("the SQLite writer thread stopped".into()))?
        }
        .boxed_local()
    }

    fn mint_id(&self) -> Call<'_, RawId> {
        let outcome = if self.writer.borrow().is_none() {
            Err(StorageError::Failed("the storage is closed".into()))
        } else {
            let id = self.next_id.get();
            if id > MAX_NUMBER {
                Err(StorageError::Failed("the ID space is exhausted".into()))
            } else {
                self.next_id.set(id + 1);
                Ok(RawId(id))
            }
        };
        ready(outcome).boxed_local()
    }

    fn close(&self) -> Result<(), StorageError> {
        let Some(WriterHandle { tx, thread, _lock }) = self.writer.borrow_mut().take() else {
            return Ok(());
        };
        // Close the read-only connection first so our own reader cannot hold WAL frames pinned
        // during the writer's final `wal_checkpoint(TRUNCATE)`.
        let reader_close = self.reader.close();
        drop(tx);
        let writer_close = thread.join().unwrap_or_else(|_| {
            Err(StorageError::Failed(
                "the SQLite writer thread stopped".into(),
            ))
        });
        // `_lock` drops here, releasing the advisory lock without unlinking `<path>.lock`.
        drop(_lock);
        reader_close.and(writer_close)
    }
}

impl Records for Sqlite {
    fn session_initialized(&self) -> Call<'_, bool> {
        self.reader.session_initialized()
    }

    fn conversation(&self, id: ConversationId) -> Call<'_, Option<ConversationRecord>> {
        self.reader.conversation(id)
    }

    fn scan_conversations(
        &self,
        query: ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<ConversationRecord>> {
        self.reader.scan_conversations(query, limit, cursor)
    }

    fn entry(&self, id: EntryId) -> Call<'_, Option<StoredEntry>> {
        self.reader.entry(id)
    }

    fn visible_entry(
        &self,
        conversation: ConversationId,
        id: EntryId,
    ) -> Call<'_, Option<StoredEntry>> {
        self.reader.visible_entry(conversation, id)
    }

    fn latest_head_marker(
        &self,
        conversation: ConversationId,
        cutoff: Option<EntryId>,
    ) -> Call<'_, Option<EntryRecord>> {
        self.reader.latest_head_marker(conversation, cutoff)
    }

    fn scan_entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<EntryRecord>> {
        self.reader.scan_entries(query, limit, cursor)
    }

    fn task(&self, id: TaskId) -> Call<'_, Option<TaskRecord>> {
        self.reader.task(id)
    }

    fn scan_tasks(
        &self,
        query: TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<TaskRecord>> {
        self.reader.scan_tasks(query, limit, cursor)
    }

    fn submission(&self, id: SubmissionId) -> Call<'_, Option<SubmissionRecord>> {
        self.reader.submission(id)
    }

    fn submission_by_request(
        &self,
        conversation: ConversationId,
        request_id: &str,
    ) -> Call<'_, Option<SubmissionRecord>> {
        self.reader.submission_by_request(conversation, request_id)
    }

    fn scan_submissions(
        &self,
        query: SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<SubmissionRecord>> {
        self.reader.scan_submissions(query, limit, cursor)
    }

    fn find_document(
        &self,
        address: &DocumentAddress,
        at: Point,
    ) -> Call<'_, Option<DocumentRecord>> {
        self.reader.find_document(address, at)
    }

    fn document(&self, id: DocumentId, at: Point) -> Call<'_, Option<StoredDocument>> {
        self.reader.document(id, at)
    }

    fn scan_documents(
        &self,
        query: DocumentQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<DocumentRecord>> {
        self.reader.scan_documents(query, limit, cursor)
    }
}

struct SharedFile(Rc<File>);

impl Sql for SharedFile {
    fn query(&self, sql: &str, values: &[SqlValue]) -> Result<Vec<Vec<SqlValue>>, StorageError> {
        self.0.query(sql, values)
    }

    fn transaction(
        &self,
        work: &mut dyn FnMut() -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        self.0.transaction(work)
    }

    fn sync(&self) -> LocalBoxFuture<'_, Result<(), StorageError>> {
        self.0.sync()
    }

    fn reclaim(&self) -> Result<(), StorageError> {
        self.0.reclaim()
    }
}

struct ReadOnlyFile(Connection);

impl ReadOnlyFile {
    fn open(path: &Path) -> Result<Self, StorageError> {
        let connection = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(map_sqlite_error)?;
        connection
            .busy_timeout(BUSY_TIMEOUT)
            .map_err(map_sqlite_error)?;
        connection
            .pragma_update(None, "query_only", "ON")
            .map_err(map_sqlite_error)?;
        Ok(ReadOnlyFile(connection))
    }
}

impl Sql for ReadOnlyFile {
    fn query(&self, sql: &str, values: &[SqlValue]) -> Result<Vec<Vec<SqlValue>>, StorageError> {
        query_connection(&self.0, sql, values)
    }

    fn transaction(
        &self,
        _work: &mut dyn FnMut() -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        Err(StorageError::Failed(
            "the read-only SQLite connection cannot write".into(),
        ))
    }

    fn read_transaction(
        &self,
        work: &mut dyn FnMut() -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        let transaction = self.0.unchecked_transaction().map_err(map_sqlite_error)?;
        work()?;
        transaction.commit().map_err(map_sqlite_error)
    }

    fn sync(&self) -> LocalBoxFuture<'_, Result<(), StorageError>> {
        ready(Ok(())).boxed_local()
    }
}

/// A single-connection SQLite file implementing [`Sql`] directly (used for SQL conformance checks,
/// custom test wrappers, and in-memory benchmarks).
pub struct File(Connection);

impl File {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let connection = Connection::open(path).map_err(map_sqlite_error)?;
        connection
            .busy_timeout(Duration::ZERO)
            .map_err(map_sqlite_error)?;
        // On Apple systems only `fullfsync` also empties the drive's own cache.
        for (pragma, value) in [
            ("locking_mode", "EXCLUSIVE"),
            ("journal_mode", "WAL"),
            ("synchronous", "FULL"),
            ("fullfsync", "ON"),
        ] {
            connection
                .pragma_update(None, pragma, value)
                .map_err(map_sqlite_error)?;
        }
        Ok(File(connection))
    }
}

impl Sql for File {
    fn query(&self, sql: &str, values: &[SqlValue]) -> Result<Vec<Vec<SqlValue>>, StorageError> {
        query_connection(&self.0, sql, values)
    }

    fn transaction(
        &self,
        work: &mut dyn FnMut() -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        let transaction = self.0.unchecked_transaction().map_err(map_sqlite_error)?;
        work()?;
        transaction.commit().map_err(map_sqlite_error)
    }

    fn sync(&self) -> LocalBoxFuture<'_, Result<(), StorageError>> {
        ready(Ok(())).boxed_local()
    }

    fn reclaim(&self) -> Result<(), StorageError> {
        let mode: i64 = self
            .0
            .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
            .map_err(map_sqlite_error)?;
        if mode == 2 {
            // Step every row of `PRAGMA incremental_vacuum(256)` until all free pages are
            // returned (`execute_batch` without stepping only frees 1 page).
            let mut last_free = i64::MAX;
            loop {
                let free: i64 = self
                    .0
                    .query_row("PRAGMA freelist_count", [], |row| row.get(0))
                    .map_err(map_sqlite_error)?;
                if free <= 0 || free >= last_free {
                    break;
                }
                last_free = free;
                let mut stmt = self
                    .0
                    .prepare("PRAGMA incremental_vacuum(256)")
                    .map_err(map_sqlite_error)?;
                let mut rows = stmt.query([]).map_err(map_sqlite_error)?;
                while rows.next().map_err(map_sqlite_error)?.is_some() {}
            }
        }
        self.0
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .map_err(map_sqlite_error)?;
        Ok(())
    }
}

fn query_connection(
    connection: &Connection,
    sql: &str,
    values: &[SqlValue],
) -> Result<Vec<Vec<SqlValue>>, StorageError> {
    let mut statement = connection.prepare_cached(sql).map_err(map_sqlite_error)?;
    let columns = statement.column_count();
    let mut rows = statement
        .query(params_from_iter(values.iter().map(bound)))
        .map_err(map_sqlite_error)?;
    let mut found = Vec::new();
    while let Some(row) = rows.next().map_err(map_sqlite_error)? {
        let mut parsed = Vec::with_capacity(columns);
        for column in 0..columns {
            let value = row.get::<_, Value>(column).map_err(map_sqlite_error)?;
            parsed.push(read(value)?);
        }
        found.push(parsed);
    }
    Ok(found)
}

fn bound(value: &SqlValue) -> ValueRef<'_> {
    match value {
        SqlValue::Null => ValueRef::Null,
        SqlValue::Integer(number) => ValueRef::Integer(*number),
        SqlValue::Text(text) => ValueRef::Text(text.as_bytes()),
    }
}

fn read(value: Value) -> Result<SqlValue, StorageError> {
    match value {
        Value::Null => Ok(SqlValue::Null),
        Value::Integer(number) => Ok(SqlValue::Integer(number)),
        Value::Text(text) => Ok(SqlValue::Text(text)),
        other => Err(StorageError::Corrupt(format!(
            "unexpected SQLite value storage class {other:?}"
        ))),
    }
}
