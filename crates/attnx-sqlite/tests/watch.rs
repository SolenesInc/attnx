//! What somebody who watches a document can rely on.

mod host;

use attnx_kernel::delta::Op;
use attnx_kernel::{
    ChangeWatch, ConversationId, Document, EntryWatch, History, LatestFork, NewEntry, Place,
    PruneRequest, ROOT_CONVERSATION, Session, SessionChanges, SessionError, Tx, Watch,
};
use futures::FutureExt;
use host::{Host, Running};
use serde::{Deserialize, Serialize};

const ROOT: ConversationId = ROOT_CONVERSATION;

macro_rules! document {
    ($name:ident, $kind:literal, $fork:expr) => {
        #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
        struct $name {
            text: String,
        }

        impl Document for $name {
            const KIND: &'static str = $kind;
            const VERSION: u32 = 1;
            type Of = ConversationId;

            fn place(of: ConversationId) -> Place {
                Place::conversation(of, History::Latest($fork))
            }

            fn checkpoint(&self, _: &[Op], changes_since_whole: usize) -> bool {
                changes_since_whole >= 3
            }
        }
    };
}

document!(Partial, "partial", LatestFork::Initial);
document!(Title, "title", LatestFork::Current);

/// `Partial` as a program knows it that is not interested in the text.
#[derive(Default, Serialize, Deserialize)]
struct Blind {}

impl Document for Blind {
    const KIND: &'static str = Partial::KIND;
    const VERSION: u32 = Partial::VERSION;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Partial::place(of)
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        false
    }
}

fn partial(text: &str) -> Option<Partial> {
    let text = text.into();
    Some(Partial { text })
}

async fn writes(session: Session, text: &'static str) -> Result<(), SessionError> {
    let change = async |tx: &mut Tx<'_>| {
        tx.doc(ROOT, Partial::default).await?.text = text.into();
        Ok(())
    };
    session.commit(change).await
}

fn write(host: &Host, session: &Session, text: &'static str) {
    host.run(writes(session.clone(), text)).unwrap();
    host.work();
}

/// Commits something that has nothing to do with the document.
fn speak(host: &Host, session: &Session) {
    let speak = session.commit(async |tx| {
        tx.doc(ROOT, Title::default).await?.text += "a";
        tx.append_entry(ROOT, NewEntry::default()).await
    });
    host.run(speak).unwrap();
    host.work();
}

fn show(host: &Host, session: &Session, text: &str) {
    let shown = session.show::<Partial>(ROOT, |partial| partial.text += text);
    host.run(shown).unwrap();
    host.work();
}

type Answer<T> = Result<Option<T>, SessionError>;

/// Asks for the next answer, and gives the watch back with it.
fn next<T: Document>(host: &Host, mut watch: Watch<T>) -> Running<(Answer<T>, Watch<T>)> {
    host.start(async move { (watch.next().await, watch) })
}

/// The text of the document in the next process.
fn stored(host: &Host) -> Option<Partial> {
    host.run(host.peek().snapshot::<Partial>(ROOT)).unwrap()
}

#[test]
fn a_watch_answers_at_once_and_then_after_each_change() {
    let host = Host::new();
    let session = host.open();
    let mut watch = session.watch::<Partial>(ROOT);
    assert_eq!(host.run(watch.next()), Ok(None));
    let mut change = next(&host, watch);
    assert!(change.answer().is_none());
    write(&host, &session, "one");
    let (answer, watch) = change.answer().unwrap();
    assert_eq!(answer, Ok(partial("one")));

    let mut change = next(&host, watch);
    write(&host, &session, "one");
    speak(&host, &session);
    assert!(change.answer().is_none());
    host.run(session.commit(async |tx| tx.retire_doc::<Partial>(ROOT).await))
        .unwrap();
    host.work();
    let (answer, mut watch) = change.answer().unwrap();
    assert_eq!(answer, Ok(None));

    for text in ["two", "three"] {
        write(&host, &session, text);
    }
    assert_eq!(host.run(watch.next()), Ok(partial("three")));
    assert!(next(&host, watch).answer().is_none());
}

#[test]
fn a_watch_shows_a_commit_once_it_is_stored() {
    let host = Host::new();
    let session = host.open();
    let mut watch = session.watch::<Partial>(ROOT);
    host.run(watch.next()).unwrap();
    let mut change = next(&host, watch);
    host.hold_disk();
    let _written = host.start(writes(session, "one"));
    assert!(change.answer().is_none());
    host.release_disk();
    assert_eq!(change.answer().unwrap().0, Ok(partial("one")));
}

#[test]
fn a_call_that_is_dropped_loses_no_change() {
    let host = Host::new();
    let session = host.open();
    let mut watch = session.watch::<Partial>(ROOT);
    host.run(watch.next()).unwrap();
    assert!(host.run(async { watch.next().now_or_never() }).is_none());
    host.hold_disk();
    let _written = host.start(writes(session, "one"));
    assert!(host.run(async { watch.next().now_or_never() }).is_none());
    host.release_disk();
    assert_eq!(host.run(watch.next()), Ok(partial("one")));
}

#[test]
fn a_watch_goes_on_after_the_document_was_idle_for_long() {
    let host = Host::new();
    let session = host.open();
    write(&host, &session, "one");
    let mut watch = session.watch::<Partial>(ROOT);
    host.run(watch.next()).unwrap();
    let mut change = next(&host, watch);
    for _ in 0..3 {
        host.pass(60 * 60 * 1000);
        speak(&host, &session);
    }
    assert!(change.answer().is_none());
    write(&host, &session, "two");
    assert_eq!(change.answer().unwrap().0, Ok(partial("two")));
}

#[test]
fn a_watch_sees_the_document_that_a_fork_starts_with() {
    let host = Host::new();
    let session = host.open();
    speak(&host, &session);
    let entry = session.commit(async |tx| tx.append_entry(ROOT, NewEntry::default()).await);
    let at = host.run(entry).unwrap();
    let new = ConversationId(at.0 + 1);
    let mut watch = session.watch::<Title>(new);
    assert_eq!(host.run(watch.next()), Ok(None));
    let mut change = next(&host, watch);
    let fork = session.commit(async |tx| tx.fork_conversation(ROOT, at, None).await);
    assert_eq!(host.run(fork), Ok(new));
    host.work();
    let text = "a".into();
    assert_eq!(change.answer().unwrap().0, Ok(Some(Title { text })));
}

#[test]
fn a_watch_hears_that_the_session_has_ended() {
    let host = Host::new();
    let session = host.open();
    let mut watch = session.watch::<Partial>(ROOT);
    host.run(watch.next()).unwrap();
    let mut change = next(&host, watch);
    host.run(session.close()).unwrap();
    host.work();
    let (answer, mut watch) = change.answer().unwrap();
    assert_eq!(answer, Err(SessionError::Closed));
    assert_eq!(host.run(watch.next()), Err(SessionError::Closed));
}

#[test]
fn a_watch_sees_a_shown_change_before_it_is_stored() {
    let host = Host::new();
    let session = host.open();
    write(&host, &session, "so ");
    let mut watch = session.watch::<Partial>(ROOT);
    host.run(watch.next()).unwrap();
    let syncs = host.syncs();
    let mut change = next(&host, watch);
    show(&host, &session, "far");
    let (answer, mut watch) = change.answer().unwrap();
    assert_eq!(answer, Ok(partial("so far")));
    show(&host, &session, ", so");
    show(&host, &session, " good");
    assert_eq!(host.run(watch.next()), Ok(partial("so far, so good")));
    assert_eq!(host.syncs(), syncs);
    host.crash();
    assert_eq!(stored(&host), partial("so "));
}

#[test]
fn the_next_commit_that_opens_a_shown_document_stores_it() {
    let host = Host::new();
    let session = host.open();
    write(&host, &session, "a");
    for round in 0..5 {
        show(&host, &session, "b");
        show(&host, &session, "c");
        host.pass(60 * 60 * 1000);
        speak(&host, &session);
        let text = "a".to_owned() + &"bcd".repeat(round);
        assert_eq!(stored(&host), partial(&text));
        let mut watch = session.watch::<Partial>(ROOT);
        host.run(watch.next()).unwrap();
        let derived = host.run(session.commit(async |tx| {
            let partial = tx.existing_doc::<Partial>(ROOT).await?.unwrap();
            Ok::<_, SessionError>(partial.text.clone())
        }));
        assert_eq!(derived, Ok(text.clone() + "bc"));
        assert_eq!(stored(&host), partial(&(text.clone() + "bc")));
        assert!(next(&host, watch).answer().is_none());
        show(&host, &session, "?");
        host.run(session.commit(async |tx| {
            let partial = tx.existing_doc::<Partial>(ROOT).await?.unwrap();
            partial.text = partial.text.replace('?', "d");
            Ok::<_, SessionError>(())
        }))
        .unwrap();
        assert_eq!(stored(&host), partial(&(text + "bcd")));
    }
}

#[test]
fn a_shown_change_that_is_taken_back_stores_nothing_new() {
    let host = Host::new();
    let session = host.open();
    write(&host, &session, "same");
    let shown = session.show::<Partial>(ROOT, |partial| partial.text = "other".into());
    host.run(shown).unwrap();
    let syncs = host.syncs();
    write(&host, &session, "same");
    assert_eq!(host.syncs(), syncs);
    write(&host, &session, "next");
    assert_eq!(stored(&host), partial("next"));
}

#[test]
fn only_a_document_that_can_lose_changes_is_shown_before_it_is_stored() {
    let host = Host::new();
    let session = host.open();
    let missing = host.run(session.show::<Partial>(ROOT, |_| ()));
    assert!(matches!(missing, Err(SessionError::Rejected(_))));
    host.run(session.commit(async |tx| tx.doc(ROOT, Title::default).await.map(drop)))
        .unwrap();
    let copied = host.run(session.show::<Title>(ROOT, |_| ()));
    assert!(matches!(copied, Err(SessionError::Rejected(_))));
}

#[test]
fn a_commit_that_only_reads_a_shown_document_stores_all_of_it() {
    let host = Host::new();
    let session = host.open();
    write(&host, &session, "so ");
    show(&host, &session, "far");
    let read = async |tx: &mut Tx<'_>| tx.existing_doc::<Blind>(ROOT).await.map(drop);
    host.run(session.commit(read)).unwrap();
    assert_eq!(stored(&host), partial("so far"));
}

#[test]
fn a_watch_shows_the_last_change_before_the_end_of_the_session() {
    let host = Host::new();
    let session = host.open();
    let mut watch = session.watch::<Partial>(ROOT);
    host.run(watch.next()).unwrap();
    let mut change = next(&host, watch);
    host.run(async {
        writes(session.clone(), "all of it").await.unwrap();
        session.close().await.unwrap();
    });
    host.work();
    let (answer, mut watch) = change.answer().unwrap();
    assert_eq!(answer, Ok(partial("all of it")));
    assert_eq!(host.run(watch.next()), Err(SessionError::Closed));
}

fn next_changes(
    host: &Host,
    mut watch: ChangeWatch,
) -> Running<(Result<SessionChanges, SessionError>, ChangeWatch)> {
    host.start(async move { (watch.next().await, watch) })
}

fn next_entry(
    host: &Host,
    mut watch: EntryWatch,
) -> Running<(Result<(), SessionError>, EntryWatch)> {
    host.start(async move { (watch.next().await, watch) })
}

#[test]
fn change_watch_filters_document_kinds_and_tracks_conversations_entries_and_prune() {
    let host = Host::new();
    let session = host.open();
    assert_eq!(session.check_open(), Ok(()));

    let mut filtered = next_changes(&host, session.watch_changes(&[Title::KIND]));
    let mut entries_only = next_changes(&host, session.watch_changes(&[]));

    // Unwatched document writes and ephemeral `show` do not wake either watch.
    write(&host, &session, "unwatched");
    show(&host, &session, " live");
    assert!(filtered.answer().is_none());
    assert!(entries_only.answer().is_none());

    // Watched document kind wakes `filtered`, not `entries_only`.
    host.run(session.commit(async |tx| {
        tx.doc(ROOT, Title::default).await?.text = "hello".into();
        Ok::<_, SessionError>(())
    }))
    .unwrap();
    host.work();
    let (res, watch) = filtered.answer().unwrap();
    assert_eq!(
        res,
        Ok(SessionChanges {
            conversations: Default::default(),
            entries: Default::default(),
            documents: [(ROOT, Title::KIND.to_owned())].into_iter().collect(),
        })
    );
    assert!(entries_only.answer().is_none());
    let mut filtered = next_changes(&host, watch);

    // Appending an entry wakes both watches under `entries`.
    host.run(session.commit(async |tx| tx.append_entry(ROOT, NewEntry::default()).await))
        .unwrap();
    host.work();
    let (res, watch) = filtered.answer().unwrap();
    assert_eq!(
        res,
        Ok(SessionChanges {
            conversations: Default::default(),
            entries: [ROOT].into_iter().collect(),
            documents: Default::default(),
        })
    );
    let (res_eo, watch_eo) = entries_only.answer().unwrap();
    assert_eq!(
        res_eo,
        Ok(SessionChanges {
            conversations: Default::default(),
            entries: [ROOT].into_iter().collect(),
            documents: Default::default(),
        })
    );
    let mut filtered = next_changes(&host, watch);
    let mut entries_only = next_changes(&host, watch_eo);

    // Creating a new conversation reports it under `conversations`.
    let created = host
        .run(session.commit(async |tx| tx.create_conversation(None).await))
        .unwrap();
    host.work();
    let (res, watch) = filtered.answer().unwrap();
    assert_eq!(
        res,
        Ok(SessionChanges {
            conversations: [created].into_iter().collect(),
            entries: Default::default(),
            documents: Default::default(),
        })
    );
    let (res_eo, watch_eo) = entries_only.answer().unwrap();
    assert_eq!(
        res_eo,
        Ok(SessionChanges {
            conversations: [created].into_iter().collect(),
            entries: Default::default(),
            documents: Default::default(),
        })
    );
    let mut filtered = next_changes(&host, watch);
    drop(watch_eo);

    // Pruning the created conversation reports it under `conversations`.
    let outcome = host
        .run(session.prune(PruneRequest {
            conversations: vec![created],
            busy_conversations: Vec::new(),
            documents: Vec::new(),
        }))
        .unwrap();
    assert_eq!(outcome.deleted_conversations, vec![created]);
    host.work();
    let (res, _watch) = filtered.answer().unwrap();
    assert_eq!(
        res,
        Ok(SessionChanges {
            conversations: [created].into_iter().collect(),
            entries: Default::default(),
            documents: Default::default(),
        })
    );
}

#[test]
fn change_watch_and_entry_watch_wait_for_durability_and_report_close() {
    let host = Host::new();
    let session = host.open();
    let other = host
        .run(session.commit(async |tx| tx.create_conversation(None).await))
        .unwrap();

    let mut ch_watch = session.watch_changes(&[Title::KIND]);
    let mut root_entries = next_entry(&host, session.watch_entries(ROOT));
    let mut other_entries = next_entry(&host, session.watch_entries(other));

    // Entry on `other` wakes `other_entries`, not `root_entries`.
    host.run(session.commit(async |tx| tx.append_entry(other, NewEntry::default()).await))
        .unwrap();
    host.work();
    assert!(root_entries.answer().is_none());
    let (res, other_watch) = other_entries.answer().unwrap();
    assert_eq!(res, Ok(()));
    assert_eq!(
        host.run(ch_watch.next()),
        Ok(SessionChanges {
            conversations: Default::default(),
            entries: [other].into_iter().collect(),
            documents: Default::default(),
        })
    );

    // Neither watch resolves before storage commits durably, and dropping a pending poll loses
    // nothing.
    host.hold_disk();
    let _pending = host.start({
        let session = session.clone();
        async move {
            session
                .commit(async |tx| tx.append_entry(ROOT, NewEntry::default()).await)
                .await
        }
    });
    assert!(root_entries.answer().is_none());
    assert!(host.run(async { ch_watch.next().now_or_never() }).is_none());
    host.release_disk();
    let (res, root_watch) = root_entries.answer().unwrap();
    assert_eq!(res, Ok(()));
    assert_eq!(
        host.run(ch_watch.next()),
        Ok(SessionChanges {
            conversations: Default::default(),
            entries: [ROOT].into_iter().collect(),
            documents: Default::default(),
        })
    );

    // Closing ends `check_open` and wakes pending watchers with `SessionError::Closed`.
    let mut ch_pending = next_changes(&host, ch_watch);
    let mut root_pending = next_entry(&host, root_watch);
    let mut other_pending = next_entry(&host, other_watch);
    host.run(session.close()).unwrap();
    host.work();
    assert_eq!(session.check_open(), Err(SessionError::Closed));
    assert_eq!(ch_pending.answer().unwrap().0, Err(SessionError::Closed));
    assert_eq!(root_pending.answer().unwrap().0, Err(SessionError::Closed));
    assert_eq!(other_pending.answer().unwrap().0, Err(SessionError::Closed));
}
