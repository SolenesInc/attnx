use std::path::{Path, PathBuf};

use attnx_kernel::{
    Base, Content, ConversationId, DocumentId, EntryId, Point, ROOT_CONVERSATION, Records, Storage,
    StorageError, Write,
};
use attnx_storage_tests::{CASES, FileHost, check_file_storage, check_sql};
use futures::executor::block_on;
use serde_json::json;

struct SqliteHost;

impl FileHost for SqliteHost {
    type Storage = attnx_sqlite::Sqlite;

    fn open(&self, path: &Path) -> Result<Self::Storage, StorageError> {
        attnx_sqlite::open(path)
    }

    fn lock_path(&self, path: &Path) -> PathBuf {
        attnx_sqlite::lock_path(path)
    }

    fn exec_sql(&self, path: &Path, sql: &str) {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute_batch(sql).unwrap();
    }

    fn query_i64(&self, path: &Path, sql: &str) -> i64 {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.query_row(sql, [], |row| row.get(0)).unwrap()
    }

    fn query_string(&self, path: &Path, sql: &str) -> String {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.query_row(sql, [], |row| row.get(0)).unwrap()
    }
}

#[test]
fn a_sqlite_file_passes_every_file_storage_case() {
    let folder = tempfile::tempdir().unwrap();
    block_on(check_file_storage(&SqliteHost, folder.path()));
}

#[test]
fn a_sqlite_file_passes_every_storage_case() {
    for case in CASES {
        println!("{}", case.name);
        let folder = tempfile::tempdir().unwrap();
        let storage = attnx_sqlite::open(folder.path().join("session.db")).unwrap();
        block_on(case.run(&storage));
    }
}

#[test]
fn a_reopened_file_goes_on_where_it_stopped() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("session.db");
    let entry = |id: EntryId| {
        let record = json!({"id": id, "conversationId": 1, "kind": "message"});
        Write::Entry(serde_json::from_value(record).unwrap())
    };
    block_on(async {
        let storage = attnx_sqlite::open(&path).unwrap();
        let root = json!({"id": ROOT_CONVERSATION});
        let document = json!({"id": 3, "kind": "notes", "scope": {"kind": "session"}});
        let ops = serde_json::from_value(json!([["s", ["count"], 2]])).unwrap();
        let stored = storage
            .commit(&[
                vec![
                    Write::Conversation(serde_json::from_value(root).unwrap()),
                    entry(EntryId(2)),
                    Write::CreateDocument(
                        serde_json::from_value(document).unwrap(),
                        Base {
                            version: 1,
                            value: json!({"count": 1}),
                        },
                    ),
                ],
                vec![Write::ChangeDocument(
                    DocumentId(3),
                    Content::Delta { version: 1, ops },
                )],
            ])
            .await
            .unwrap();
        drop(storage);

        let storage = attnx_sqlite::open(&path).unwrap();
        assert!(
            storage
                .conversation(ConversationId(1))
                .await
                .unwrap()
                .is_some()
        );
        let read = storage.entry(EntryId(2)).await.unwrap().unwrap();
        assert_eq!(read.commit_seq, stored.seqs[0]);
        let notes = storage
            .document(DocumentId(3), Point::Current)
            .await
            .unwrap();
        assert_eq!(notes.unwrap().value, json!({"count": 2}));
        let id = storage.mint_id().await.unwrap();
        assert_eq!(id.0, 4);
        let after = storage.commit(&[vec![entry(id.into())]]).await.unwrap();
        assert!(after.seqs[0] > stored.seqs[1]);
    });
}

#[test]
fn a_closed_file_can_be_copied_whole() {
    let folder = tempfile::tempdir().unwrap();
    let (path, copy) = (folder.path().join("a.db"), folder.path().join("b.db"));
    block_on(async {
        let storage = attnx_sqlite::open(&path).unwrap();
        let root = serde_json::from_value(json!({"id": ROOT_CONVERSATION})).unwrap();
        let batch = vec![Write::Conversation(root)];
        storage.commit(&[batch]).await.unwrap();
        storage.close().unwrap();
        std::fs::copy(&path, &copy).unwrap();
        let copied = attnx_sqlite::open(&copy).unwrap();
        let root = copied.conversation(ROOT_CONVERSATION).await.unwrap();
        assert!(root.is_some());
    });
}

#[test]
fn a_sqlite_file_keeps_the_promises_of_sql() {
    let folder = tempfile::tempdir().unwrap();
    check_sql(&attnx_sqlite::File::open(folder.path().join("checked.db")).unwrap());
}

#[test]
fn forward_only_migrations_upgrade_v1_and_roll_back_on_failure() {
    use attnx_kernel::{SQLITE_MIGRATIONS, SQLITE_SCHEMA_VERSION, SqliteMigration, SqliteStorage};

    // 0. Brand-new database uses WAL + auto_vacuum=INCREMENTAL (2).
    let folder = tempfile::tempdir().unwrap();
    let fresh = folder.path().join("fresh.db");
    {
        let storage = attnx_sqlite::open(&fresh).unwrap();
        storage.close().unwrap();
        let conn = rusqlite::Connection::open(&fresh).unwrap();
        let auto_vacuum: i64 = conn
            .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
            .unwrap();
        let journal_mode: String = conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .unwrap();
        assert_eq!(auto_vacuum, 2, "fresh DB must use auto_vacuum=INCREMENTAL");
        assert_eq!(journal_mode.to_lowercase(), "wal");
    }

    // 1. Create a genuine v1 database using only migration 1, write root + entry + forked
    //    conversation, then open with full migrations and verify it upgrades atomically to
    //    SQLITE_SCHEMA_VERSION (backfilling initialized, parent_conversation, prunable, index,
    //    and switching auto_vacuum to INCREMENTAL).
    let path = folder.path().join("v1.db");
    block_on(async {
        let v1_file = attnx_sqlite::File::open(&path).unwrap();
        let v1_storage =
            SqliteStorage::open_with_migrations(v1_file, &SQLITE_MIGRATIONS[..1]).unwrap();
        let root = serde_json::from_value(json!({"id": ROOT_CONVERSATION})).unwrap();
        let entry = serde_json::from_value(json!({
            "id": 2,
            "conversationId": ROOT_CONVERSATION,
            "kind": "message",
        }))
        .unwrap();
        let fork = serde_json::from_value(json!({
            "id": 3,
            "parent": {"conversationId": ROOT_CONVERSATION, "at": 2},
        }))
        .unwrap();
        v1_storage
            .commit(&[vec![
                Write::Conversation(root),
                Write::Entry(entry),
                Write::Conversation(fork),
            ]])
            .await
            .unwrap();
        v1_storage.close().unwrap();
    });
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let version: i64 = conn
            .query_row("SELECT schema FROM session", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 1);
    }

    // Reopen with default migrations -> upgrades to v3, preserves all records, backfills columns.
    block_on(async {
        let upgraded = attnx_sqlite::open(&path).unwrap();
        assert!(
            upgraded
                .conversation(ROOT_CONVERSATION)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            upgraded
                .conversation(ConversationId(3))
                .await
                .unwrap()
                .is_some()
        );
        upgraded.close().unwrap();
    });
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let version: i64 = conn
            .query_row("SELECT schema FROM session", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SQLITE_SCHEMA_VERSION);
        let initialized: i64 = conn
            .query_row("SELECT initialized FROM session", [], |row| row.get(0))
            .unwrap();
        assert_eq!(initialized, 1);
        let parent_conv: Option<i64> = conn
            .query_row(
                "SELECT parent_conversation FROM conversations WHERE id = 3",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(parent_conv, Some(ROOT_CONVERSATION.0 as i64));
        let root_parent: Option<i64> = conn
            .query_row(
                "SELECT parent_conversation FROM conversations WHERE id = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(root_parent, None);
        let prunable: i64 = conn
            .query_row(
                "SELECT prunable FROM conversations WHERE id = 3",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(prunable, 0);
        let has_parent_idx: i64 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type = 'index' AND name = 'conversations_by_parent_conversation'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(has_parent_idx, 1);
        let auto_vacuum: i64 = conn
            .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            auto_vacuum, 2,
            "upgraded v1 DB must switch to auto_vacuum=INCREMENTAL"
        );
        let mut stmt = conn
            .prepare("SELECT version FROM schema_migrations ORDER BY version")
            .unwrap();
        let applied: Vec<i64> = stmt
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(applied, vec![1, 2, 3]);
    }

    // 2. Reopening at the current schema is idempotent.
    let again = attnx_sqlite::open(&path).unwrap();
    drop(again);

    // 3. A failing migration step rolls back all DDL/data changes atomically and keeps the
    //    previous schema version intact.
    let failing = [
        SQLITE_MIGRATIONS[0],
        SQLITE_MIGRATIONS[1],
        SQLITE_MIGRATIONS[2],
        SqliteMigration {
            version: 4,
            statements: &[
                "CREATE TABLE extra_v4 (id INTEGER PRIMARY KEY) STRICT",
                "INSERT INTO nonexistent_table VALUES (1)",
            ],
        },
    ];
    let file = attnx_sqlite::File::open(&path).unwrap();
    let err = SqliteStorage::open_with_migrations(file, &failing).err();
    assert!(matches!(err, Some(StorageError::Failed(_))));
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let version: i64 = conn
            .query_row("SELECT schema FROM session", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SQLITE_SCHEMA_VERSION);
        let has_extra: i64 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name = 'extra_v4'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            has_extra, 0,
            "failed migration must roll back DDL atomically"
        );
    }

    // 4. Real 0.1.0.db session fixture upgrades from v1 to v3 cleanly and marks session initialized.
    let shipped = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../attnx/tests/sessions/0.1.0.db"
    );
    let copied = folder.path().join("0.1.0.db");
    std::fs::copy(shipped, &copied).unwrap();
    let storage = attnx_sqlite::open(&copied).unwrap();
    drop(storage);
    let conn = rusqlite::Connection::open(&copied).unwrap();
    let version: i64 = conn
        .query_row("SELECT schema FROM session", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, SQLITE_SCHEMA_VERSION);
    let initialized: i64 = conn
        .query_row("SELECT initialized FROM session", [], |row| row.get(0))
        .unwrap();
    assert_eq!(initialized, 1);
    let auto_vacuum: i64 = conn
        .query_row("PRAGMA auto_vacuum", [], |row| row.get(0))
        .unwrap();
    assert_eq!(auto_vacuum, 2);
}
