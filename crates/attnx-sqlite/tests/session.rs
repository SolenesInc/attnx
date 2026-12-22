mod host;

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use attnx_kernel::delta::Op;
use attnx_kernel::{
    ConversationId, ConversationQuery, Document, DocumentQuery, EntryId, EntryQuery, History,
    InputProgress, LatestFork, NewEntry, NewSubmission, Place, Point, ROOT_CONVERSATION,
    RewindableFork, Scope, Session, SessionError, Settlement, SubmissionId, SubmissionProgress,
    SubmissionStatus, Tx, Unanswered,
};
use futures::channel::oneshot;
use futures::future::join_all;
use host::Host;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const ROOT: ConversationId = ROOT_CONVERSATION;

fn message(text: &str) -> NewEntry {
    NewEntry {
        kind: "message".into(),
        data: Some(json!(text)),
        ..NewEntry::default()
    }
}

fn queued(conversation: ConversationId, request: &str) -> NewSubmission {
    NewSubmission {
        conversation,
        request_id: Some(request.into()),
        notify: None,
        progress: SubmissionProgress::Input(InputProgress::Queued),
    }
}

async fn say(session: Session, text: &'static str) -> Result<EntryId, SessionError> {
    session
        .commit(async |tx| tx.append_entry(ROOT, message(text)).await)
        .await
}

fn said(host: &Host, session: &Session, conversation: ConversationId) -> Vec<Value> {
    let query = EntryQuery {
        conversation,
        oldest: None,
        newest: None,
        order: Some(attnx_kernel::ScanOrder::Ascending),
    };
    let page = host.run(session.read(|records| records.scan_entries(query, 100, None)));
    let entries = page.unwrap().items;
    entries.into_iter().filter_map(|entry| entry.data).collect()
}

/// What a conversation keeps for as long as it lives, replayed at most three changes deep.
macro_rules! conversation_document {
    ($name:ident, $kind:literal, $history:expr) => {
        #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
        struct $name {
            text: String,
        }

        impl Document for $name {
            const KIND: &'static str = $kind;
            const VERSION: u32 = 1;
            type Of = ConversationId;

            fn place(of: ConversationId) -> Place {
                Place::conversation(of, $history)
            }

            fn checkpoint(&self, _: &[Op], changes_since_whole: usize) -> bool {
                changes_since_whole >= 3
            }
        }
    };
}

conversation_document!(Notes, "notes", History::Latest(LatestFork::Current));
conversation_document!(Todos, "todos", History::Latest(LatestFork::Current));
conversation_document!(Scratch, "scratch", History::Latest(LatestFork::Initial));
conversation_document!(Plan, "plan", History::Rewindable(RewindableFork::AsOf));

async fn note(
    session: Session,
    of: ConversationId,
    text: &'static str,
) -> Result<(), SessionError> {
    session
        .commit(async |tx| {
            tx.doc(of, Notes::default).await?.text = text.into();
            Ok(())
        })
        .await
}

#[test]
fn a_commit_stores_all_that_it_wrote_or_nothing() {
    let host = Host::new();
    let session = host.open();
    let write = async |tx: &mut Tx<'_>| {
        tx.append_entry(ROOT, message("one")).await?;
        tx.doc(ROOT, Notes::default).await?.text = "one".into();
        tx.append_entry(ROOT, message("two")).await
    };
    let failed = host.run(session.commit(async |tx| {
        write(tx).await?;
        Err::<(), _>(SessionError::Rejected("changed my mind".into()))
    }));
    assert_eq!(
        failed,
        Err(SessionError::Rejected("changed my mind".into()))
    );
    assert!(said(&host, &session, ROOT).is_empty());
    assert_eq!(host.run(session.snapshot::<Notes>(ROOT)), Ok(None));

    host.run(session.commit(write)).unwrap();
    let session = host.open();
    assert_eq!(said(&host, &session, ROOT), [json!("one"), json!("two")]);
    let notes = host.run(session.snapshot::<Notes>(ROOT)).unwrap();
    assert_eq!(notes.unwrap().text, "one");
}

#[test]
fn commits_that_gather_while_the_disk_is_busy_are_stored_together() {
    let host = Host::new();
    let session = host.open();
    host.hold_disk();
    let before = host.syncs();
    let mut first = host.start(say(session.clone(), "first"));
    let mut gathered: Vec<_> = ["a", "b", "c"]
        .map(|text| host.start(say(session.clone(), text)))
        .into();
    assert_eq!(host.syncs(), before + 1);
    assert!(first.answer().is_none());

    host.finish_one_sync();
    assert!(first.answer().unwrap().is_ok());
    assert!(gathered.iter_mut().all(|commit| commit.answer().is_none()));
    assert_eq!(host.syncs(), before + 2);

    host.finish_one_sync();
    let answers = gathered.iter_mut().map(|commit| commit.answer().unwrap());
    let ids: Vec<EntryId> = answers.collect::<Result<_, _>>().unwrap();
    let seqs = ids.iter().map(|id| {
        let entry = host.run(session.read(|records| records.entry(*id)));
        entry.unwrap().unwrap().commit_seq
    });
    assert!(seqs.collect::<Vec<_>>().is_sorted_by(|a, b| a < b));
    assert_eq!(host.syncs(), before + 2);
}

#[test]
fn commits_that_come_at_the_same_time_share_one_sync() {
    let host = Host::new();
    let session = host.open();
    let before = host.syncs();
    let commits = ["a", "b", "c"].map(|text| say(session.clone(), text));
    let ids = host.run(join_all(commits));
    assert!(ids.iter().all(Result::is_ok));
    assert_eq!(host.syncs(), before + 1);
}

#[test]
fn a_commit_sees_what_earlier_ones_wrote_before_the_disk_has_it() {
    let host = Host::new();
    let session = host.open();
    host.hold_disk();
    let busy = host.start(say(session.clone(), "busy"));
    let writer = session.clone();
    let mut wrote = host.start(async move {
        writer
            .commit(async |tx| {
                let conversation = tx.create_conversation(None).await?;
                tx.append_entry(conversation, message("hello")).await?;
                tx.doc(conversation, Notes::default).await?.text = "seen".into();
                tx.create_submission(queued(conversation, "r1")).await?;
                Ok::<_, SessionError>(conversation)
            })
            .await
    });
    assert!(wrote.answer().is_none());

    let conversation = ConversationId(3);
    let reader = session.clone();
    let mut read = host.start(async move {
        reader
            .commit(async |tx| {
                let found = tx.conversation(conversation).await?.is_some();
                let text = tx.existing_doc::<Notes>(conversation).await?.cloned();
                let submission = tx.submission_by_request(conversation, "r1").await?;
                Ok::<_, SessionError>((found, text.unwrap().text, submission.unwrap().status()))
            })
            .await
    });
    assert!(
        read.answer().is_none(),
        "nobody hears of what is not stored"
    );

    host.release_disk();
    busy.drop_it();
    assert_eq!(wrote.answer(), Some(Ok(conversation)));
    let seen = (true, "seen".into(), SubmissionStatus::Queued);
    assert_eq!(read.answer(), Some(Ok(seen)));
}

#[test]
fn a_scan_waits_for_earlier_commits_and_refuses_after_a_write() {
    let host = Host::new();
    let session = host.open();
    host.hold_disk();
    let busy = host.start(say(session.clone(), "busy"));
    let mut wrote = host.start(say(session.clone(), "first"));
    let query = EntryQuery {
        conversation: ROOT,
        oldest: None,
        newest: None,
        order: None,
    };
    let scanner = session.clone();
    let mut scanned = host.start(async move {
        scanner
            .commit(async |tx| {
                let page = tx.read(|records| records.scan_entries(query, 10, None));
                Ok::<_, SessionError>(page.await?.items.len())
            })
            .await
    });
    host.release_disk();
    busy.drop_it();
    assert!(wrote.answer().unwrap().is_ok());
    assert_eq!(scanned.answer(), Some(Ok(2)));

    let refused = host.run(session.commit(async |tx| {
        tx.append_entry(ROOT, message("second")).await?;
        tx.read(|records| records.scan_entries(query, 10, None))
            .await
    }));
    assert!(matches!(refused, Err(SessionError::Rejected(_))));
    assert_eq!(said(&host, &session, ROOT), [json!("busy"), json!("first")]);
}

#[test]
fn a_broken_disk_ends_the_session_and_a_new_one_goes_on_from_what_is_stored() {
    let host = Host::new();
    let session = host.open();
    host.run(say(session.clone(), "stored")).unwrap();
    host.hold_disk();
    let mut waiting = [
        host.start(say(session.clone(), "in flight")),
        host.start(say(session.clone(), "gathered")),
    ];
    host.break_disk();
    let failed = SessionError::Failed("the disk is gone".into());
    for commit in &mut waiting {
        assert_eq!(commit.answer(), Some(Err(failed.clone())));
    }
    host.repair_disk();
    host.release_disk();
    assert_eq!(
        host.run(say(session.clone(), "too late")),
        Err(failed.clone())
    );
    assert_eq!(
        host.run(session.snapshot::<Notes>(ROOT)),
        Err(failed.clone())
    );
    assert_eq!(host.run(session.close()), Err(failed));

    let session = host.open();
    let stored = said(&host, &session, ROOT);
    assert_eq!(stored[0], json!("stored"));
    assert!(!stored.contains(&json!("gathered")));
    host.run(say(session.clone(), "again")).unwrap();
}

#[test]
fn a_failed_read_ends_the_session_and_a_commit_that_is_stored_says_so() {
    let host = Host::new();
    let session = host.open();
    host.hold_disk();
    let mut commit = host.start(say(session.clone(), "stored"));
    host.break_reads();
    let read = host.run(session.read(|records| records.entry(EntryId(2))));
    assert!(matches!(read, Err(SessionError::Failed(_))));
    let ended = host.run(say(session.clone(), "too late"));
    assert_eq!(ended.map(drop), read.map(drop));
    host.repair_disk();
    host.release_disk();
    assert_eq!(commit.answer(), Some(Ok(EntryId(2))));
    assert_eq!(said(&host, &host.open(), ROOT), [json!("stored")]);
}

#[test]
fn an_answer_that_rests_on_a_lost_commit_is_a_failure() {
    let host = Host::new();
    let session = host.open();
    host.hold_disk();
    let lost = host.start(say(session.clone(), "lost"));
    let (go_on, wait) = oneshot::channel::<()>();
    let mut answer = host.start(async move {
        session
            .commit(async |tx| {
                let seen = tx.entry(EntryId(2)).await?.is_some();
                wait.await.unwrap();
                Err::<(), _>(SessionError::Rejected(format!("seen: {seen}")))
            })
            .await
    });
    host.break_disk();
    go_on.send(()).unwrap();
    host.work();
    assert!(matches!(
        answer.answer(),
        Some(Err(SessionError::Failed(_)))
    ));
    lost.drop_it();
}

#[test]
fn a_read_shows_nothing_that_a_crash_can_take_back() {
    let host = Host::new();
    let session = host.open();
    host.hold_disk();
    let commit = host.start(say(session.clone(), "in flight"));
    let reader = session.clone();
    let mut read =
        host.start(async move { reader.read(|records| records.entry(EntryId(2))).await });
    assert!(read.answer().is_none());
    host.break_disk();
    assert!(matches!(read.answer(), Some(Err(SessionError::Failed(_)))));
    commit.drop_it();
}

#[test]
fn many_callers_can_leave_the_line_at_once() {
    let host = Host::new();
    let session = host.open();
    let (go_on, wait) = oneshot::channel::<()>();
    let holder = session.clone();
    let mut held = host.start(async move {
        holder
            .commit(async |_| {
                wait.await.unwrap();
                Ok::<_, SessionError>(())
            })
            .await
    });
    let waiting: Vec<_> = (0..20_000)
        .map(|_| host.start(say(session.clone(), "never ran")))
        .collect();
    drop(waiting);
    let mut last = host.start(say(session.clone(), "last"));
    go_on.send(()).unwrap();
    host.work();
    assert_eq!(held.answer(), Some(Ok(())));
    assert!(last.answer().unwrap().is_ok());
}

#[test]
fn commits_whose_callers_left_do_not_pile_up() {
    let host = Host::new();
    let session = host.open();
    host.hold_disk();
    let ran = Rc::new(Cell::new(0));
    for _ in 0..1_000 {
        let (session, ran) = (session.clone(), ran.clone());
        let commit = async move {
            session
                .commit(async |tx| {
                    ran.set(ran.get() + 1);
                    tx.append_entry(ROOT, message("again")).await
                })
                .await
        };
        host.start(commit).drop_it();
    }
    assert!(ran.get() < 300, "{} commits wait", ran.get());
    host.release_disk();
    host.run(session.close()).unwrap();
    assert_eq!(said(&host, &host.open(), ROOT).len(), ran.get().min(100));
}

#[test]
fn a_dropped_commit_is_undone_until_it_has_run_and_stored_after() {
    let host = Host::new();
    let session = host.open();
    let stuck = session.clone();
    let dropped = host.start(async move {
        stuck
            .commit(async |tx| {
                tx.append_entry(ROOT, message("undone")).await?;
                std::future::pending::<()>().await;
                Ok::<_, SessionError>(())
            })
            .await
    });
    let mut next = host.start(say(session.clone(), "next"));
    let waited_in_line = host.start(say(session.clone(), "never ran"));
    let mut last = host.start(say(session.clone(), "last"));
    waited_in_line.drop_it();
    dropped.drop_it();
    host.work();
    assert!(next.answer().unwrap().is_ok());
    assert!(last.answer().unwrap().is_ok());

    host.hold_disk();
    host.start(say(session.clone(), "ran")).drop_it();
    host.release_disk();
    host.run(session.close()).unwrap();
    let said = said(&host, &host.open(), ROOT);
    assert_eq!(said, [json!("next"), json!("last"), json!("ran")]);
}

#[test]
fn close_stores_what_was_asked_for_and_ends_the_session() {
    let host = Host::new();
    let session = host.open();
    host.hold_disk();
    let mut commits = [
        host.start(say(session.clone(), "one")),
        host.start(say(session.clone(), "two")),
    ];
    let closing = session.clone();
    let mut closed = host.start(async move { closing.close().await });
    let mut late = host.start(say(session.clone(), "late"));
    assert!(closed.answer().is_none());
    host.release_disk();
    assert_eq!(closed.answer(), Some(Ok(())));
    assert!(
        commits
            .iter_mut()
            .all(|commit| commit.answer().unwrap().is_ok())
    );
    assert_eq!(late.answer(), Some(Err(SessionError::Closed)));
    assert_eq!(host.run(session.close()), Ok(()));
    assert_eq!(
        said(&host, &host.open(), ROOT),
        [json!("one"), json!("two")]
    );
}

#[test]
fn close_says_so_when_a_commit_whose_caller_left_is_lost() {
    let host = Host::new();
    let session = host.open();
    host.hold_disk();
    host.start(say(session.clone(), "lost")).drop_it();
    host.break_disk();
    for _ in 0..2 {
        let closed = host.run(session.close());
        assert!(matches!(closed, Err(SessionError::Failed(_))));
    }
}

#[test]
fn a_close_whose_caller_left_still_ends_the_session() {
    let host = Host::new();
    let session = host.open();
    host.hold_disk();
    let mut before = host.start(say(session.clone(), "before"));
    let closing = session.clone();
    host.start(async move { closing.close().await }).drop_it();
    host.release_disk();
    assert!(before.answer().unwrap().is_ok());
    let after = host.run(say(session.clone(), "after"));
    assert_eq!(after, Err(SessionError::Closed));
    assert_eq!(host.run(session.close()), Ok(()));
    assert_eq!(said(&host, &host.open(), ROOT), [json!("before")]);
}

#[test]
fn a_document_changes_in_place_and_reads_the_same_after_a_restart() {
    let host = Host::new();
    let mut session = host.open();
    for text in ["a", "ab", "abc", "abcd", "abcde", "x"] {
        host.run(note(session.clone(), ROOT, text)).unwrap();
        let now = host.run(session.snapshot::<Notes>(ROOT)).unwrap();
        assert_eq!(now.unwrap().text, text);
        session = host.open();
        let reopened = host.run(session.snapshot::<Notes>(ROOT)).unwrap();
        assert_eq!(reopened.unwrap().text, text);
    }
}

#[test]
fn a_document_that_nobody_used_for_long_keeps_what_is_not_stored_yet() {
    let host = Host::new();
    let session = host.open();
    host.run(note(session.clone(), ROOT, "old")).unwrap();
    host.hold_disk();
    let first = host.start(say(session.clone(), "busy"));
    let changed = host.start(note(session.clone(), ROOT, "old and new"));
    let day = 24 * 60 * 60 * 1000;
    host.pass(day);
    let swept = host.start(say(session.clone(), "sweeps"));
    let reader = session.clone();
    let mut read = host.start(async move { reader.snapshot::<Notes>(ROOT).await });
    host.release_disk();
    assert_eq!(read.answer().unwrap().unwrap().unwrap().text, "old and new");
    for mut commit in [first, swept] {
        assert!(commit.answer().unwrap().is_ok());
    }
    changed.drop_it();
}

/// The same document as `Notes`, seen by a program that knows less of it.
#[derive(Serialize, Deserialize)]
struct Blind {}

impl Document for Blind {
    const KIND: &'static str = Notes::KIND;
    const VERSION: u32 = Notes::VERSION;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Notes::place(of)
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        false
    }
}

#[test]
fn a_document_that_a_commit_only_reads_stays_as_it_is() {
    let host = Host::new();
    let session = host.open();
    host.run(note(session.clone(), ROOT, "kept")).unwrap();
    let before = host.syncs();
    let read = async |tx: &mut Tx<'_>| {
        Ok::<_, SessionError>(tx.existing_doc::<Blind>(ROOT).await?.is_some())
    };
    assert_eq!(host.run(session.commit(read)), Ok(true));
    assert_eq!(host.syncs(), before);
    let notes = host.run(session.snapshot::<Notes>(ROOT)).unwrap();
    assert_eq!(notes.unwrap().text, "kept");
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Free {
    fields: serde_json::Map<String, Value>,
    ratio: f64,
}

impl Document for Free {
    const KIND: &'static str = "free";
    const VERSION: u32 = 1;
    type Of = ();

    fn place((): ()) -> Place {
        Place::session()
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        false
    }
}

#[test]
fn a_document_reads_the_same_in_this_process_and_the_next() {
    let host = Host::new();
    let session = host.open();
    host.run(session.commit(async |tx| {
        let free = tx.doc((), Free::default).await?;
        for key in ["a", "b", "c", "d"] {
            free.fields.insert(key.into(), json!(key));
        }
        Ok::<_, SessionError>(())
    }))
    .unwrap();
    host.run(session.commit(async |tx| {
        let free = tx.doc((), Free::default).await?;
        let first = free.fields.shift_remove("a").unwrap();
        free.fields.insert("a".into(), first);
        free.fields.shift_remove("b");
        free.ratio = 0.5;
        Ok::<_, SessionError>(())
    }))
    .unwrap();
    let read = |session: Session| {
        let free = host.run(session.snapshot::<Free>(())).unwrap();
        serde_json::to_string(&free.unwrap()).unwrap()
    };
    assert_eq!(read(session), read(host.open()));
}

#[test]
fn a_document_that_could_not_be_read_again_is_refused() {
    let host = Host::new();
    let session = host.open();
    let set = |ratio: f64| {
        session.commit(async move |tx: &mut Tx<'_>| {
            tx.doc((), Free::default).await?.ratio = ratio;
            Ok::<_, SessionError>(())
        })
    };
    host.run(set(0.5)).unwrap();
    let refused = host.run(set(f64::NAN));
    assert!(matches!(refused, Err(SessionError::Rejected(_))));
    host.run(set(0.25)).unwrap();
    let free = host.run(host.open().snapshot::<Free>(())).unwrap();
    assert_eq!(free.unwrap().ratio, 0.25);
}

#[test]
fn a_retired_document_is_gone_and_the_next_one_starts_anew() {
    let host = Host::new();
    let session = host.open();
    host.run(note(session.clone(), ROOT, "first life")).unwrap();
    host.run(session.commit(async |tx| tx.retire_doc::<Notes>(ROOT).await))
        .unwrap();
    assert_eq!(host.run(session.snapshot::<Notes>(ROOT)), Ok(None));
    let text = host.run(session.commit(async |tx| {
        let notes = tx.doc(ROOT, Notes::default).await?;
        let before = notes.text.clone();
        notes.text = "second life".into();
        tx.retire_doc::<Notes>(ROOT).await?;
        tx.doc(ROOT, Notes::default).await?.text = "third life".into();
        Ok::<_, SessionError>(before)
    }));
    assert_eq!(text, Ok(String::new()));
    let session = host.open();
    let notes = host.run(session.snapshot::<Notes>(ROOT)).unwrap();
    assert_eq!(notes.unwrap().text, "third life");
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Lines {
    lines: Vec<String>,
}

impl Document for Lines {
    const KIND: &'static str = "notes";
    const VERSION: u32 = 2;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Notes::place(of)
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        false
    }

    fn migrate(stored: Value, _: u32) -> Result<Self, String> {
        let old: Notes = serde_json::from_value(stored).map_err(|error| error.to_string())?;
        let lines = old.text.lines().map(Into::into).collect();
        Ok(Lines { lines })
    }
}

#[test]
fn a_newer_definition_reads_an_old_document_and_an_older_one_refuses_a_new_document() {
    let host = Host::new();
    let session = host.open();
    host.run(note(session.clone(), ROOT, "a\nb")).unwrap();
    let lines = |lines: &[&str]| Lines {
        lines: lines.iter().map(|line| line.to_string()).collect(),
    };
    let read = host.run(session.snapshot::<Lines>(ROOT));
    assert_eq!(read, Ok(Some(lines(&["a", "b"]))));
    let still_old = host.run(session.snapshot::<Notes>(ROOT)).unwrap();
    assert_eq!(still_old.unwrap().text, "a\nb");

    host.run(session.commit(async |tx| {
        let lines = tx.existing_doc::<Lines>(ROOT).await?.unwrap();
        lines.lines.push("c".into());
        Ok::<_, SessionError>(())
    }))
    .unwrap();
    let session = host.open();
    let read = host.run(session.snapshot::<Lines>(ROOT));
    assert_eq!(read, Ok(Some(lines(&["a", "b", "c"]))));
    let refused = host.run(session.snapshot::<Notes>(ROOT));
    assert!(matches!(refused, Err(SessionError::Rejected(_))));
}

#[test]
fn a_fork_starts_with_the_documents_that_their_definitions_ask_for() {
    let host = Host::new();
    let session = host.open();
    let write = |text: &'static str| {
        session.commit(async move |tx: &mut Tx<'_>| {
            tx.doc(ROOT, Notes::default).await?.text = text.into();
            tx.doc(ROOT, Scratch::default).await?.text = text.into();
            tx.doc(ROOT, Plan::default).await?.text = text.into();
            tx.append_entry(ROOT, message(text)).await
        })
    };
    let at: EntryId = host.run(write("then")).unwrap();
    host.run(write("now")).unwrap();
    let fork = host.run(session.commit(async |tx| {
        let fork = tx.fork_conversation(ROOT, at, None).await?;
        let plan = tx.existing_doc::<Plan>(fork).await?.unwrap();
        plan.text.push_str(", and more");
        Ok::<_, SessionError>(fork)
    }));
    let fork = fork.unwrap();
    let grandchild =
        host.run(session.commit(async |tx| tx.fork_conversation(fork, at, None).await));
    let grandchild = grandchild.unwrap();
    let peek = host.peek();
    for session in [session, peek] {
        assert_eq!(said(&host, &session, fork), [json!("then")]);
        let notes = host.run(session.snapshot::<Notes>(fork)).unwrap();
        assert_eq!(notes.unwrap().text, "now");
        assert_eq!(host.run(session.snapshot::<Scratch>(fork)), Ok(None));
        let plan = host.run(session.snapshot::<Plan>(fork)).unwrap();
        assert_eq!(plan.unwrap().text, "then, and more");
        let original = host.run(session.snapshot::<Plan>(ROOT)).unwrap();
        assert_eq!(original.unwrap().text, "now");
        let plan = host.run(session.snapshot::<Plan>(grandchild)).unwrap();
        assert_eq!(plan.unwrap().text, "then");
    }
}

#[test]
fn a_fork_finds_its_documents_also_where_someone_looked_before() {
    let host = Host::new();
    let session = host.open();
    host.run(note(session.clone(), ROOT, "copied")).unwrap();
    let at = host.run(say(session.clone(), "here")).unwrap();
    let next = ConversationId(4);
    assert_eq!(host.run(session.snapshot::<Notes>(next)), Ok(None));
    let forked = host.run(session.commit(async |tx| {
        assert!(tx.doc(next, Notes::default).await.is_err());
        tx.fork_conversation(ROOT, at, None).await
    }));
    assert_eq!(forked, Ok(next));
    let notes = host.run(session.snapshot::<Notes>(next)).unwrap();
    assert_eq!(notes.unwrap().text, "copied");
    host.run(note(session, next, "changed")).unwrap();
}

conversation_document!(Dated, "todos", History::Rewindable(RewindableFork::AsOf));

#[test]
fn a_fork_cannot_start_with_two_documents_at_one_address() {
    let host = Host::new();
    let session = host.open();
    let at = host.run(session.commit(async |tx| {
        tx.doc(ROOT, Dated::default).await?.text = "at the entry".into();
        tx.append_entry(ROOT, message("here")).await
    }));
    let at = at.unwrap();
    host.run(session.commit(async |tx| {
        tx.retire_doc::<Dated>(ROOT).await?;
        tx.doc(ROOT, Todos::default).await?.text = "now".into();
        Ok::<_, SessionError>(())
    }))
    .unwrap();
    let forked = host.run(session.commit(async |tx| tx.fork_conversation(ROOT, at, None).await));
    assert!(matches!(forked, Err(SessionError::Rejected(_))));
}

#[test]
fn a_request_id_names_one_submission_of_a_conversation() {
    let host = Host::new();
    let session = host.open();
    let create = |conversation, request| {
        session.commit(async move |tx: &mut Tx<'_>| {
            tx.create_submission(queued(conversation, request)).await
        })
    };
    let other = host.run(session.commit(async |tx| tx.create_conversation(None).await));
    host.run(create(ROOT, "r1")).unwrap();
    host.run(create(ROOT, "r2")).unwrap();
    host.run(create(other.unwrap(), "r1")).unwrap();
    let again = host.run(create(ROOT, "r1"));
    assert!(matches!(again, Err(SessionError::Rejected(_))));
}

#[test]
fn a_commit_can_fork_twice_and_after_it_wrote() {
    let host = Host::new();
    let session = host.open();
    let at = host.run(say(session.clone(), "here")).unwrap();
    let forks = host.run(session.commit(async |tx| {
        tx.append_entry(ROOT, message("later")).await?;
        let first = tx.fork_conversation(ROOT, at, None).await?;
        Ok::<_, SessionError>([first, tx.fork_conversation(ROOT, at, None).await?])
    }));
    for fork in forks.unwrap() {
        assert_eq!(said(&host, &session, fork), [json!("here")]);
    }
}

#[test]
fn a_fork_waits_for_the_commits_that_it_starts_from() {
    let host = Host::new();
    let session = host.open();
    host.hold_disk();
    let busy = host.start(say(session.clone(), "busy"));
    let mut wrote = host.start(note(session.clone(), ROOT, "new"));
    let mut entry = host.start(say(session.clone(), "here"));
    let forker = session.clone();
    let mut forked = host.start(async move {
        forker
            .commit(async |tx| tx.fork_conversation(ROOT, EntryId(4), None).await)
            .await
    });
    let reader = session.clone();
    let mut read = host.start(async move { reader.snapshot::<Notes>(ConversationId(5)).await });
    host.release_disk();
    busy.drop_it();
    assert_eq!(wrote.answer(), Some(Ok(())));
    assert_eq!(entry.answer(), Some(Ok(EntryId(4))));
    assert_eq!(forked.answer(), Some(Ok(ConversationId(5))));
    assert_eq!(read.answer().unwrap().unwrap().unwrap().text, "new");
}

#[test]
fn a_commit_that_forks_cannot_change_what_the_fork_starts_with() {
    let host = Host::new();
    let session = host.open();
    host.run(note(session.clone(), ROOT, "before")).unwrap();
    let at = host.run(say(session.clone(), "here")).unwrap();
    let refused = [
        host.run(session.commit(async |tx| {
            tx.fork_conversation(ROOT, at, None).await?;
            tx.doc(ROOT, Notes::default).await?.text = "after".into();
            Ok::<_, SessionError>(())
        })),
        host.run(session.commit(async |tx| {
            tx.fork_conversation(ROOT, at, None).await?;
            tx.retire_doc::<Notes>(ROOT).await
        })),
        host.run(session.commit(async |tx| {
            tx.doc(ROOT, Todos::default).await?.text = "new".into();
            tx.fork_conversation(ROOT, at, None).await.map(drop)
        })),
    ];
    for answer in refused {
        assert!(matches!(answer, Err(SessionError::Rejected(_))));
    }
    let conversations = host.run(
        session.read(|records| records.scan_conversations(ConversationQuery::default(), 10, None)),
    );
    assert_eq!(conversations.unwrap().items.len(), 1);
    host.run(note(session, ROOT, "after")).unwrap();
}

#[test]
fn writes_into_a_conversation_that_does_not_exist_are_refused() {
    let host = Host::new();
    let session = host.open();
    let nowhere = ConversationId(77);
    let refused = [
        host.run(
            session.commit(async |tx| tx.append_entry(nowhere, message("hello")).await.map(drop)),
        ),
        host.run(note(session.clone(), nowhere, "hello")),
        host.run(session.commit(async |tx| {
            tx.fork_conversation(nowhere, EntryId(1), None)
                .await
                .map(drop)
        })),
    ];
    for answer in refused {
        assert!(matches!(answer, Err(SessionError::Rejected(_))));
    }
    let query = DocumentQuery {
        scope: Scope::Conversation {
            conversation_id: nowhere,
        },
        at: Point::Current,
        kind: None,
    };
    let documents = host.run(session.read(|records| records.scan_documents(query, 10, None)));
    assert!(documents.unwrap().items.is_empty());
}

#[test]
fn a_submission_is_placed_and_settles_once() {
    let host = Host::new();
    let session = host.open();
    let progress = SubmissionProgress::Input(InputProgress::Queued);
    let id = host.run(session.commit(async |tx| {
        tx.create_submission(NewSubmission {
            conversation: ROOT,
            request_id: None,
            notify: None,
            progress,
        })
        .await
    }));
    let id = id.unwrap();
    let early = host.run(session.commit(async |tx| {
        tx.settle_submission(id, Settlement::Answered(EntryId(9)))
            .await
    }));
    assert!(matches!(early, Err(SessionError::Rejected(_))));

    let (entry, answer) = host
        .run(session.commit(async |tx| {
            let entry = tx.append_entry(ROOT, message("question")).await?;
            tx.place_submission(id, entry).await?;
            let answer = tx.append_entry(ROOT, message("answer")).await?;
            tx.settle_submission(id, Settlement::Answered(answer))
                .await?;
            Ok::<_, SessionError>((entry, answer))
        }))
        .unwrap();
    let late = Settlement::Unanswered(Unanswered {
        reason: "aborted".into(),
        detail: None,
    });
    host.run(session.commit(async |tx| tx.settle_submission(id, late).await))
        .unwrap();
    let record = host.run(host.open().read(|records| records.submission(id)));
    let done = SubmissionProgress::Input(InputProgress::Done { entry, answer });
    assert_eq!(record.unwrap().unwrap().progress, done);
}

#[test]
fn whoever_waits_for_a_submission_hears_of_its_end_once_that_is_stored() {
    let host = Host::new();
    let session = host.open();
    let id = session.commit(async |tx| tx.create_submission(queued(ROOT, "r1")).await);
    let id = host.run(id).unwrap();
    let wait = |id| {
        let session = session.clone();
        host.start(async move { session.wait_for_submission(id).await })
    };
    let (mut waits, mut missing) = (wait(id), wait(SubmissionId(99)));
    assert!(matches!(
        missing.answer(),
        Some(Err(SessionError::Rejected(_)))
    ));
    host.hold_disk();
    let settle = host.start({
        let session = session.clone();
        async move {
            let withdrawn = Settlement::Unanswered(Unanswered {
                reason: "withdrawn".into(),
                detail: None,
            });
            session
                .commit(async |tx| tx.settle_submission(id, withdrawn).await)
                .await
        }
    });
    assert!(waits.answer().is_none());
    host.release_disk();
    let settled = waits.answer().unwrap().unwrap();
    assert_eq!(settled.status(), SubmissionStatus::Unanswered);
    settle.drop_it();
}

#[test]
fn a_host_hears_how_long_storage_took() {
    let host = Host::new();
    let session = host.open();
    let calls = Rc::new(RefCell::new(Vec::new()));
    session.on_storage_call({
        let calls = calls.clone();
        move |call| calls.borrow_mut().push((call.commits, call.milliseconds))
    });
    host.hold_disk();
    let first = host.start(say(session.clone(), "one"));
    let second = host.start(say(session.clone(), "two"));
    let third = host.start(say(session.clone(), "three"));
    host.pass(7);
    host.release_disk();
    assert_eq!(calls.take(), [(1, 7), (2, 0)]);
    [first, second, third]
        .into_iter()
        .for_each(host::Running::drop_it);
}
