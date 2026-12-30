//! File-backed SQLite storage conformance cases (advisory lock file, typed corruption errors at
//! open and at write, newer-schema refusal leaving the database untouched, and reopening after
//! conversation 1 is deleted).

use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write as _};
use std::path::{Path, PathBuf};

use attnx_kernel::{
    Clock, EntryId, EntryQuery, NewEntry, ROOT_CONVERSATION, SQLITE_SCHEMA_VERSION, ScanOrder,
    Session, SessionError, Storage, StorageError, Write,
};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde_json::json;

/// Operations provided by a file-backed SQLite host so these conformance cases can run without
/// depending on a specific SQLite driver.
pub trait FileHost {
    type Storage: Storage + 'static;

    fn open(&self, path: &Path) -> Result<Self::Storage, StorageError>;
    fn lock_path(&self, path: &Path) -> PathBuf;
    fn exec_sql(&self, path: &Path, sql: &str);
    fn query_i64(&self, path: &Path, sql: &str) -> i64;
    fn query_string(&self, path: &Path, sql: &str) -> String;
}

struct ZeroClock;

impl Clock for ZeroClock {
    fn now(&self) -> u64 {
        0
    }

    fn sleep_until(&self, _: u64) -> LocalBoxFuture<'static, ()> {
        std::future::pending().boxed_local()
    }
}

/// Runs every file-backed SQLite storage conformance case inside `dir`.
pub async fn check_file_storage<H: FileHost>(host: &H, dir: &Path) {
    a_second_opener_is_refused_while_locked_and_close_leaves_the_lock_file(
        host,
        &dir.join("lock.db"),
    )
    .await;
    a_corrupt_database_returns_a_typed_corruption_error_at_open_and_at_write(
        host,
        &dir.join("corrupt"),
    )
    .await;
    a_database_of_a_newer_schema_is_refused_as_its_own_error_and_left_unchanged(
        host,
        &dir.join("newer.db"),
    )
    .await;
    a_session_reopens_after_conversation_1_is_deleted(host, &dir.join("reopen_no_conv1.db")).await;
}

pub async fn a_second_opener_is_refused_while_locked_and_close_leaves_the_lock_file<H: FileHost>(
    host: &H,
    path: &Path,
) {
    let lock = host.lock_path(path);
    let first = host.open(path).unwrap();
    assert!(lock.exists(), "opening must create the advisory lock file");

    let second = host.open(path).err();
    assert!(
        matches!(second, Some(StorageError::Failed(ref msg)) if msg.contains("another process")),
        "second opener while locked must be refused as busy, got {second:?}"
    );

    first.close().unwrap();
    assert!(
        lock.exists(),
        "close() must never unlink the advisory lock file"
    );

    let reopened = host.open(path).unwrap();
    drop(reopened);
    assert!(
        lock.exists(),
        "Drop must never unlink the advisory lock file"
    );

    let again = host.open(path).unwrap();
    again.close().unwrap();
    assert!(lock.exists());
}

pub async fn a_corrupt_database_returns_a_typed_corruption_error_at_open_and_at_write<
    H: FileHost,
>(
    host: &H,
    dir: &Path,
) {
    fs::create_dir_all(dir).unwrap();

    // 1. Corrupt at open: non-SQLite garbage bytes.
    let garbage = dir.join("garbage.db");
    fs::write(&garbage, b"this is definitely not a sqlite database file\n").unwrap();
    let err = host.open(&garbage).err();
    assert!(
        matches!(err, Some(StorageError::Corrupt(_))),
        "expected StorageError::Corrupt on non-SQLite file, got {err:?}"
    );

    // 2. Corrupt at open: valid DB with corrupted header page.
    let bad_header = dir.join("bad_header.db");
    {
        let storage = host.open(&bad_header).unwrap();
        let session = Session::open(storage, ZeroClock).await.unwrap();
        session.close().await.unwrap();
    }
    {
        let mut f = OpenOptions::new().write(true).open(&bad_header).unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&[0xFF; 100]).unwrap();
        f.sync_all().unwrap();
    }
    let err = host.open(&bad_header).err();
    assert!(
        matches!(err, Some(StorageError::Corrupt(_))),
        "expected StorageError::Corrupt on corrupted header, got {err:?}"
    );

    // 3. Corrupt at write: corrupt the `entries` table B-tree root page while leaving
    //    `sqlite_master` and `session` intact. Opening succeeds (no startup quick_check), and
    //    committing an entry surfaces a typed corruption error at both Storage and Session layers.
    let bad_write = dir.join("bad_write.db");
    {
        let storage = host.open(&bad_write).unwrap();
        let session = Session::open(storage, ZeroClock).await.unwrap();
        session
            .commit(async |tx| {
                tx.append_entry(
                    ROOT_CONVERSATION,
                    NewEntry {
                        kind: "message".into(),
                        data: Some(json!({"text": "before corruption"})),
                        ..NewEntry::default()
                    },
                )
                .await
            })
            .await
            .unwrap();
        session.close().await.unwrap();
    }
    let page_size = host.query_i64(&bad_write, "PRAGMA page_size") as u64;
    let entries_root = host.query_i64(
        &bad_write,
        "SELECT rootpage FROM sqlite_master WHERE type = 'table' AND name = 'entries'",
    ) as u64;
    assert!(entries_root >= 2, "entries root page must be >= 2");
    {
        let mut f = OpenOptions::new().write(true).open(&bad_write).unwrap();
        let offset = (entries_root - 1) * page_size;
        f.seek(SeekFrom::Start(offset)).unwrap();
        f.write_all(&vec![0xFF; page_size as usize]).unwrap();
        f.sync_all().unwrap();
    }

    // Storage-level write corruption check:
    {
        let storage = host
            .open(&bad_write)
            .expect("open without quick_check succeeds when only entries page is corrupt");
        let entry_id: EntryId = storage.mint_id().await.unwrap().into();
        let record = json!({
            "id": entry_id,
            "conversationId": ROOT_CONVERSATION,
            "kind": "message",
            "data": {"text": "write into corrupt page"},
        });
        let write = Write::Entry(serde_json::from_value(record).unwrap());
        let err = storage.commit(&[vec![write]]).await.unwrap_err();
        assert!(
            matches!(err, StorageError::Corrupt(_)),
            "expected StorageError::Corrupt on write to corrupted page, got {err:?}"
        );
        let _ = storage.close();
    }

    // Session-level write corruption check:
    {
        let storage = host.open(&bad_write).unwrap();
        let session = Session::open(storage, ZeroClock).await.unwrap();
        let err = session
            .commit(async |tx| {
                tx.append_entry(
                    ROOT_CONVERSATION,
                    NewEntry {
                        kind: "message".into(),
                        data: Some(json!({"text": "session write into corrupt page"})),
                        ..NewEntry::default()
                    },
                )
                .await
            })
            .await
            .unwrap_err();
        assert!(
            matches!(err, SessionError::Corrupt(_)),
            "expected SessionError::Corrupt on session write to corrupted page, got {err:?}"
        );
        let _ = session.close().await;
    }
}

pub async fn a_database_of_a_newer_schema_is_refused_as_its_own_error_and_left_unchanged<
    H: FileHost,
>(
    host: &H,
    path: &Path,
) {
    let storage = host.open(path).unwrap();
    storage.close().unwrap();

    host.exec_sql(
        path,
        "UPDATE session SET schema = 1000;
         ALTER TABLE session RENAME COLUMN next_id TO next;
         ALTER TABLE entries RENAME TO items;
         DROP INDEX tasks_by_kind;",
    );
    let schema_before = host.query_string(
        path,
        "SELECT group_concat(name || ifnull(sql, '')) FROM sqlite_master",
    );
    let bytes_before = fs::read(path).unwrap();

    let err = host.open(path).err();
    assert_eq!(
        err,
        Some(StorageError::NewerSchema {
            found: 1000,
            supported: SQLITE_SCHEMA_VERSION,
        }),
        "newer schema must be refused with StorageError::NewerSchema (distinct from Corrupt)"
    );

    let schema_after = host.query_string(
        path,
        "SELECT group_concat(name || ifnull(sql, '')) FROM sqlite_master",
    );
    let bytes_after = fs::read(path).unwrap();
    assert_eq!(schema_after, schema_before);
    assert_eq!(
        bytes_after, bytes_before,
        "newer-schema DB bytes must stay untouched"
    );
}

pub async fn a_session_reopens_after_conversation_1_is_deleted<H: FileHost>(host: &H, path: &Path) {
    let (conv2, entry2, fork) = {
        let storage = host.open(path).unwrap();
        let session = Session::open(storage, ZeroClock).await.unwrap();
        let (conv2, entry2) = session
            .commit(async |tx| {
                let conv2 = tx.create_conversation(None).await?;
                let entry2 = tx
                    .append_entry(
                        conv2,
                        NewEntry {
                            kind: "message".into(),
                            data: Some(json!({"text": "survived"})),
                            ..NewEntry::default()
                        },
                    )
                    .await?;
                Ok::<_, SessionError>((conv2, entry2))
            })
            .await
            .unwrap();
        let fork = session
            .commit(async |tx| tx.fork_conversation(conv2, entry2, None).await)
            .await
            .unwrap();
        session.close().await.unwrap();
        (conv2, entry2, fork)
    };

    // Delete conversation 1 (and its record_id) and reopen `Session`.
    host.exec_sql(
        path,
        "DELETE FROM conversations WHERE id = 1; DELETE FROM record_ids WHERE id = 1;",
    );
    {
        let storage = host.open(path).unwrap();
        let session = Session::open(storage, ZeroClock).await.unwrap();
        let root = session
            .read(|records| records.conversation(ROOT_CONVERSATION))
            .await
            .unwrap();
        assert!(
            root.is_none(),
            "reopening must not resurrect deleted conversation 1"
        );
        let surviving = session
            .read(move |records| records.conversation(conv2))
            .await
            .unwrap();
        assert!(surviving.is_some());

        let visible = session
            .read(move |records| records.visible_entry(fork, entry2))
            .await
            .unwrap();
        assert!(visible.is_some());

        let added = session
            .commit(async |tx| {
                tx.append_entry(
                    conv2,
                    NewEntry {
                        kind: "message".into(),
                        data: Some(json!({"text": "after delete"})),
                        ..NewEntry::default()
                    },
                )
                .await
            })
            .await
            .unwrap();
        let entries = session
            .read(move |records| {
                records.scan_entries(
                    EntryQuery {
                        conversation: conv2,
                        oldest: None,
                        newest: None,
                        order: Some(ScanOrder::Ascending),
                    },
                    10,
                    None,
                )
            })
            .await
            .unwrap();
        assert_eq!(entries.items.len(), 2);
        assert_eq!(entries.items[1].id, added);
        session.close().await.unwrap();
    }

    // Even when every conversation in the database is deleted, reopening still succeeds without
    // trying to recreate conversation 1.
    host.exec_sql(path, "DELETE FROM conversations;");
    {
        let storage = host.open(path).unwrap();
        let session = Session::open(storage, ZeroClock).await.unwrap();
        assert!(
            session
                .read(|records| records.conversation(ROOT_CONVERSATION))
                .await
                .unwrap()
                .is_none()
        );
        session.close().await.unwrap();
    }
}
