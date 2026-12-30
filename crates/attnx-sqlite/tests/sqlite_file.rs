use attnx_kernel::{
    Base, Content, ConversationId, DocumentId, EntryId, Point, ROOT_CONVERSATION, Records, Storage,
    StorageError, Write,
};
use attnx_storage_tests::{CASES, check_sql};
use futures::executor::block_on;
use serde_json::json;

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
fn a_file_of_a_newer_schema_is_refused_unchanged() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("session.db");
    drop(attnx_sqlite::open(&path).unwrap());
    let connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .execute_batch(
            "UPDATE session SET schema = 1000;
             ALTER TABLE session RENAME COLUMN next_id TO next;
             ALTER TABLE entries RENAME TO items;
             DROP INDEX tasks_by_kind;",
        )
        .unwrap();
    drop(connection);
    let schema = || {
        let connection = rusqlite::Connection::open(&path).unwrap();
        let mut names = connection
            .prepare("SELECT group_concat(name || ifnull(sql, '')) FROM sqlite_master")
            .unwrap();
        names.query_row([], |row| row.get::<_, String>(0)).unwrap()
    };
    let before = schema();
    let refused = attnx_sqlite::open(&path).err();
    assert!(matches!(refused, Some(StorageError::Failed(message)) if message.contains("1000")));
    assert_eq!(schema(), before);
}

#[test]
fn a_session_is_open_only_once() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("session.db");
    let first = attnx_sqlite::open(&path).unwrap();
    let busy = StorageError::Failed("another process works on it".into());
    assert_eq!(attnx_sqlite::open(&path).err(), Some(busy));
    drop(first);
    assert!(attnx_sqlite::open(&path).is_ok());
}

#[test]
fn a_sqlite_file_keeps_the_promises_of_sql() {
    let folder = tempfile::tempdir().unwrap();
    check_sql(&attnx_sqlite::File::open(folder.path().join("checked.db")).unwrap());
}

#[test]
fn forward_only_migrations_upgrade_v1_and_roll_back_on_failure() {
    use attnx_kernel::{SQLITE_MIGRATIONS, SQLITE_SCHEMA_VERSION, SqliteMigration, SqliteStorage};

    // 1. Create a genuine v1 database using only migration 1, write data, then open with full
    //    migrations and verify it upgrades atomically to SQLITE_SCHEMA_VERSION.
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("v1.db");
    block_on(async {
        let v1_file = attnx_sqlite::File::open(&path).unwrap();
        let v1_storage =
            SqliteStorage::open_with_migrations(v1_file, &SQLITE_MIGRATIONS[..1]).unwrap();
        let root = serde_json::from_value(json!({"id": ROOT_CONVERSATION})).unwrap();
        v1_storage
            .commit(&[vec![Write::Conversation(root)]])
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

    // Reopen with default migrations -> upgrades to v2 and preserves all records.
    block_on(async {
        let upgraded = attnx_sqlite::open(&path).unwrap();
        assert!(
            upgraded
                .conversation(ROOT_CONVERSATION)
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
        let mut stmt = conn
            .prepare("SELECT version FROM schema_migrations ORDER BY version")
            .unwrap();
        let applied: Vec<i64> = stmt
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(applied, vec![1, 2]);
    }

    // 2. Reopening at the current schema is idempotent.
    let again = attnx_sqlite::open(&path).unwrap();
    drop(again);

    // 3. A failing migration step rolls back all DDL/data changes atomically and keeps the
    //    previous schema version intact.
    let failing = [
        SQLITE_MIGRATIONS[0],
        SQLITE_MIGRATIONS[1],
        SqliteMigration {
            version: 3,
            statements: &[
                "CREATE TABLE extra_v3 (id INTEGER PRIMARY KEY) STRICT",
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
                "SELECT count(*) FROM sqlite_master WHERE name = 'extra_v3'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            has_extra, 0,
            "failed migration must roll back DDL atomically"
        );
    }

    // 4. Real 0.1.0.db session fixture upgrades from v1 to v2 cleanly.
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
}
