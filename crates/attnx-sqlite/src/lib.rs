use std::path::Path;
use std::time::Duration;

use attnx_kernel::{Sql, SqlValue, SqliteStorage, StorageError};
use futures::FutureExt;
use futures::future::{LocalBoxFuture, ready};
use rusqlite::types::{Value, ValueRef};
use rusqlite::{Connection, ErrorCode, params_from_iter};

/// Opens the session in the file, and creates both when they do not exist. No other process can open
/// it until this one closes it or ends.
pub fn open(path: impl AsRef<Path>) -> Result<SqliteStorage<File>, StorageError> {
    SqliteStorage::open(File::open(path)?)
}

fn failed(error: rusqlite::Error) -> StorageError {
    StorageError::Failed(match error.sqlite_error_code() {
        Some(ErrorCode::DatabaseBusy) => "another process works on it".into(),
        _ => error.to_string(),
    })
}

/// A SQLite file whose transactions are on disk when they end. It has one connection at a time.
pub struct File(Connection);

impl File {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let connection = Connection::open(path).map_err(failed)?;
        connection.busy_timeout(Duration::ZERO).map_err(failed)?;
        // On Apple systems only `fullfsync` also empties the drive's own cache.
        for (pragma, value) in [
            ("locking_mode", "EXCLUSIVE"),
            ("journal_mode", "WAL"),
            ("synchronous", "FULL"),
            ("fullfsync", "ON"),
        ] {
            connection
                .pragma_update(None, pragma, value)
                .map_err(failed)?;
        }
        Ok(File(connection))
    }
}

impl Sql for File {
    fn query(&self, sql: &str, values: &[SqlValue]) -> Result<Vec<Vec<SqlValue>>, String> {
        let run = || -> rusqlite::Result<Vec<Vec<SqlValue>>> {
            let mut statement = self.0.prepare_cached(sql)?;
            let columns = statement.column_count();
            let mut rows = statement.query(params_from_iter(values.iter().map(bound)))?;
            let mut found = Vec::new();
            while let Some(row) = rows.next()? {
                found.push(
                    (0..columns)
                        .map(|column| row.get::<_, Value>(column).map(read))
                        .collect::<Result<_, _>>()?,
                );
            }
            Ok(found)
        };
        run().map_err(|error| error.to_string())
    }

    fn transaction(&self, work: &mut dyn FnMut() -> Result<(), String>) -> Result<(), String> {
        let transaction = self
            .0
            .unchecked_transaction()
            .map_err(|error| error.to_string())?;
        work()?;
        transaction.commit().map_err(|error| error.to_string())
    }

    fn sync(&self) -> LocalBoxFuture<'_, Result<(), String>> {
        ready(Ok(())).boxed_local()
    }
}

fn bound(value: &SqlValue) -> ValueRef<'_> {
    match value {
        SqlValue::Null => ValueRef::Null,
        SqlValue::Integer(number) => ValueRef::Integer(*number),
        SqlValue::Text(text) => ValueRef::Text(text.as_bytes()),
    }
}

fn read(value: Value) -> SqlValue {
    match value {
        Value::Null => SqlValue::Null,
        Value::Integer(number) => SqlValue::Integer(number),
        Value::Text(text) => SqlValue::Text(text),
        other => unreachable!("the schema has no column for {other:?}"),
    }
}
