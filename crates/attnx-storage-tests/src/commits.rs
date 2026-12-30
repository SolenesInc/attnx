use attnx_kernel::{
    ConversationId, DocumentId, EntryId, EntryQuery, MAX_NUMBER, Point, PruneRequest,
    ROOT_CONVERSATION, RawId, RecordKind, Refusal, ScanOrder, StorageError, SubmissionId, TaskId,
    TaskQuery, Write,
};
use serde_json::json;

use crate::probe::{
    Probe, base, conversation, copy, create, delta, entry, entry_of, pending_task, same,
    submission, task, with,
};

pub async fn the_root_conversation_has_id_1_and_is_written_once(p: Probe<'_>) {
    assert_eq!(p.id::<ConversationId>().await, ConversationId(2));
    p.root().await;
    let root = json!({"id": 1});
    same(p.0.conversation(ROOT_CONVERSATION).await.unwrap(), &root);
    assert_eq!(
        p.refused(vec![conversation(root)]).await,
        Refusal::IdTaken(RawId(1), RecordKind::Conversation)
    );
}

pub async fn a_refused_commit_stores_nothing_and_the_storage_goes_on(p: Probe<'_>) {
    let root = p.root().await;
    let [first, second] = p.ids().await;
    let stored = p.commit(vec![entry(first, root)]).await;
    let read = p.0.entry(first).await.unwrap().unwrap();
    assert_eq!(read.commit_seq, stored);
    p.refused(vec![entry(second, root), entry(first, root)])
        .await;
    assert_eq!(p.0.entry(second).await.unwrap(), None);
    assert!(p.commit(vec![entry(second, root)]).await > stored);
}

pub async fn a_batch_that_writes_many_kinds_of_record_is_atomic(p: Probe<'_>) {
    let root = p.root().await;
    let entry_id: EntryId = p.id().await;
    let task_id: TaskId = p.id().await;
    let submission_id: SubmissionId = p.id().await;
    let hello = json!({
        "id": entry_id, "conversationId": root, "kind": "user", "data": {"text": "hello"}
    });
    let pending = pending_task(task_id, root);
    let placed = json!({
        "id": submission_id, "conversationId": root, "requestId": "request-1",
        "type": "input", "status": "placed", "entry": entry_id,
    });
    let seq = p
        .commit(vec![
            entry_of(hello.clone()),
            task(&pending),
            submission(&placed),
        ])
        .await;
    let read = p.0.entry(entry_id).await.unwrap().unwrap();
    assert_eq!(read.commit_seq, seq);
    same(Some(read.entry), &hello);
    same(p.0.task(task_id).await.unwrap(), &pending);
    same(p.0.submission(submission_id).await.unwrap(), &placed);

    let answer: EntryId = p.id().await;
    let running = json!({"state": {"status": "running", "checkpoint": {"phase": "effect"}}});
    p.refused(vec![
        task(&with(&pending, running)),
        submission(&with(&placed, json!({"status": "done", "answer": answer}))),
        entry(answer, root),
        conversation(json!({"id": root})),
    ])
    .await;
    same(p.0.task(task_id).await.unwrap(), &pending);
    same(p.0.submission(submission_id).await.unwrap(), &placed);
    assert_eq!(p.0.entry(answer).await.unwrap(), None);
}

pub async fn batches_are_stored_in_order_each_checked_against_the_ones_before(p: Probe<'_>) {
    let root = p.root().await;
    let [first, last] = p.ids().await;
    let document: DocumentId = p.id().await;
    let notes = json!({
        "id": document, "kind": "batch.doc", "history": "latest", "fork": "initial",
        "scope": {"kind": "conversation", "conversationId": root},
    });
    let batches = [
        vec![entry(first, root), create(notes, 1, json!({"count": 1}))],
        vec![delta(document, 1, json!([["s", ["count"], 2]]))],
        vec![entry(last, root)],
    ];
    let stored = p.0.commit(&batches).await.unwrap();
    assert_eq!(stored.refused, None);
    assert!(stored.seqs.is_sorted_by(|a, b| a < b));
    let [first_seq, _, last_seq] = stored.seqs[..] else {
        panic!("three batches give three positions, not {:?}", stored.seqs)
    };
    assert_eq!(
        p.0.entry(first).await.unwrap().unwrap().commit_seq,
        first_seq
    );
    assert_eq!(p.0.entry(last).await.unwrap().unwrap().commit_seq, last_seq);
    assert_eq!(
        p.value(document, Point::Current).await,
        Some(json!({"count": 2}))
    );
    assert!(p.commit(vec![entry(p.id().await, root)]).await > last_seq);
}

pub async fn the_first_refusal_keeps_the_batches_before_it_and_none_after(p: Probe<'_>) {
    let root = p.root().await;
    let [first, after] = p.ids().await;
    let batches = [
        vec![entry(first, root)],
        vec![task(&pending_task(p.id().await, root)), entry(first, root)],
        vec![entry(after, root)],
    ];
    let stored = p.0.commit(&batches).await.unwrap();
    assert_eq!(stored.seqs.len(), 1);
    assert_eq!(
        stored.refused,
        Some(Refusal::IdTaken(first.into(), RecordKind::Entry))
    );
    assert!(p.0.entry(first).await.unwrap().is_some());
    assert_eq!(p.0.entry(after).await.unwrap(), None);
    let tasks =
        p.0.scan_tasks(TaskQuery::default(), 10, None)
            .await
            .unwrap();
    assert_eq!(tasks.items, []);
    p.commit(vec![entry(after, root)]).await;
}

pub async fn a_batch_that_is_wrong_in_itself_is_refused_like_any_other(p: Probe<'_>) {
    let root = p.root().await;
    let document: DocumentId = p.id().await;
    let staged = json!({"id": document, "kind": "staged", "scope": {"kind": "session"}});
    p.commit(vec![create(staged, 1, json!({"n": 1}))]).await;
    let [first, second, after] = p.ids().await;
    let retire = attnx_kernel::Write::RetireDocument(document);
    let batches = [
        vec![entry(first, root)],
        vec![entry(second, root), retire.clone(), retire],
        vec![entry(after, root)],
    ];
    let stored = p.0.commit(&batches).await.unwrap();
    assert_eq!(stored.seqs.len(), 1);
    assert_eq!(stored.refused, Some(Refusal::RetireRepeated(document)));
    assert!(p.0.entry(first).await.unwrap().is_some());
    assert_eq!(p.0.entry(second).await.unwrap(), None);
    assert_eq!(p.0.entry(after).await.unwrap(), None);
    assert_eq!(
        p.value(document, Point::Current).await,
        Some(json!({"n": 1}))
    );
}

pub async fn a_copy_reads_what_the_batches_before_it_left(p: Probe<'_>) {
    let root = p.root().await;
    let [child, later]: [ConversationId; 2] = p.ids().await;
    let [source, copied, refused]: [DocumentId; 3] = p.ids().await;
    let document = |id: DocumentId, conversation: ConversationId| {
        json!({
            "id": id, "kind": "batch.copy", "history": "rewindable", "fork": "asOf",
            "scope": {"kind": "conversation", "conversationId": conversation},
        })
    };
    let batches = [
        vec![create(document(source, root), 1, json!({"count": 1}))],
        vec![delta(source, 1, json!([["s", ["count"], 2]]))],
        vec![
            conversation(json!({"id": child})),
            copy(document(copied, child), source, Point::Current),
        ],
    ];
    let stored = p.0.commit(&batches).await.unwrap();
    assert_eq!((stored.seqs.len(), stored.refused), (3, None));
    assert_eq!(
        p.value(copied, Point::Current).await,
        Some(json!({"count": 2}))
    );
    let created = Point::At(stored.seqs[0]);
    assert_eq!(p.value(source, created).await, Some(json!({"count": 1})));

    let changes_its_source = vec![
        conversation(json!({"id": later})),
        copy(document(refused, later), source, Point::Current),
        base(source, 1, json!({"count": 3})),
    ];
    assert_eq!(
        p.refused(changes_its_source).await,
        Refusal::SourceChanged(source)
    );
    assert_eq!(p.0.conversation(later).await.unwrap(), None);
    assert_eq!(
        p.value(source, Point::Current).await,
        Some(json!({"count": 2}))
    );
}

pub async fn every_kind_of_record_shares_one_id_space(p: Probe<'_>) {
    let root = p.root().await;
    p.commit(vec![entry(EntryId(100), root)]).await;
    assert_eq!(p.id::<EntryId>().await, EntryId(101));
    assert_eq!(
        p.refused(vec![task(&pending_task(TaskId(100), root))])
            .await,
        Refusal::IdTaken(RawId(100), RecordKind::Entry)
    );
    p.commit(vec![entry(EntryId(MAX_NUMBER), root)]).await;
    for _ in 0..2 {
        assert!(matches!(p.0.mint_id().await, Err(StorageError::Failed(_))));
    }
}

pub async fn session_initialized_starts_false_and_turns_true_on_committed_conversation(
    p: Probe<'_>,
) {
    assert!(!p.0.session_initialized().await.unwrap());

    // A refused batch containing a conversation must not mark the session initialized.
    let refused = vec![
        conversation(json!({"id": ROOT_CONVERSATION})),
        Write::RetireDocument(DocumentId(99)),
    ];
    assert_eq!(
        p.refused(refused).await,
        Refusal::UnknownDocument(DocumentId(99))
    );
    assert!(!p.0.session_initialized().await.unwrap());

    // Committing a conversation marks the session initialized.
    p.root().await;
    assert!(p.0.session_initialized().await.unwrap());
}

pub async fn concurrent_reads_and_writes(p: Probe<'_>) {
    use futures::future::join;

    let root = p.root().await;
    let first: EntryId = p.id().await;
    p.commit(vec![entry(first, root)]).await;
    let fork: ConversationId = p.id().await;
    p.commit(vec![conversation(json!({
        "id": fork,
        "parent": {"conversationId": root, "at": first},
    }))])
    .await;

    let mut current_doc: DocumentId = p.id().await;
    let make_doc = |id: DocumentId| {
        json!({
            "id": id,
            "kind": "live.concurrent",
            "history": "latest",
            "fork": "initial",
            "scope": {"kind": "conversation", "conversationId": root},
        })
    };
    p.commit(vec![create(make_doc(current_doc), 1, json!({"round": 0}))])
        .await;

    let mut committed_entries = vec![first];
    for round in 1..=20u64 {
        let entry_id: EntryId = p.id().await;
        let next_doc: DocumentId = p.id().await;
        let batch = vec![
            entry(entry_id, fork),
            Write::RetireDocument(current_doc),
            create(make_doc(next_doc), 1, json!({"round": round})),
        ];
        let reading_doc = current_doc;
        let query = EntryQuery {
            conversation: fork,
            oldest: None,
            newest: None,
            order: Some(ScanOrder::Ascending),
        };
        let batches = [batch];
        let write = p.0.commit(&batches);
        let reads = async {
            assert!(p.0.session_initialized().await.unwrap());
            assert!(p.0.conversation(root).await.unwrap().is_some());
            assert!(p.0.conversation(fork).await.unwrap().is_some());
            let page = p.0.scan_entries(query, 100, None).await.unwrap();
            assert!(!page.items.is_empty());
            // Reading a non-history document concurrently with a commit that retires it must
            // either observe the pre-retirement snapshot or `None`, never a partial error.
            let _ = p.0.document(reading_doc, Point::Current).await.unwrap();
            let _ =
                p.0.visible_entry(fork, first)
                    .await
                    .unwrap()
                    .expect("inherited root entry stays visible");
            p.0.mint_id().await.unwrap()
        };
        let (stored, minted) = join(write, reads).await;
        let stored = stored.unwrap();
        assert_eq!((stored.seqs.len(), stored.refused), (1, None));
        assert!(minted.0 > next_doc.0);

        committed_entries.push(entry_id);
        current_doc = next_doc;

        // Immediately after `commit` resolves, the read path must observe the committed write.
        let latest = p.0.entry(entry_id).await.unwrap().unwrap();
        assert_eq!(latest.entry.id, entry_id);
        assert_eq!(
            p.value(current_doc, Point::Current).await,
            Some(json!({"round": round}))
        );
    }

    let page =
        p.0.scan_entries(
            EntryQuery {
                conversation: fork,
                oldest: None,
                newest: None,
                order: Some(ScanOrder::Ascending),
            },
            100,
            None,
        )
        .await
        .unwrap();
    let seen: Vec<EntryId> = page.items.into_iter().map(|e| e.id).collect();
    assert_eq!(seen, committed_entries);
}

pub async fn pruning_deletes_leaves_keeps_forked_ancestors_whole_and_cascades(p: Probe<'_>) {
    let root = p.root().await;
    let leaf: ConversationId = p.id().await;
    let leaf_entry: EntryId = p.id().await;
    let leaf_doc: DocumentId = p.id().await;
    let leaf_task: TaskId = p.id().await;
    let leaf_task_doc: DocumentId = p.id().await;
    let leaf_sub: SubmissionId = p.id().await;
    let terminal_leaf_task = with(
        &pending_task(leaf_task, leaf),
        json!({"state": {"status": "terminal", "outcome": {"status": "completed", "result": null}}}),
    );
    p.commit(vec![
        conversation(json!({"id": leaf})),
        entry(leaf_entry, leaf),
        create(
            json!({
                "id": leaf_doc, "kind": "test.doc", "history": "latest", "fork": "initial",
                "scope": {"kind": "conversation", "conversationId": leaf},
            }),
            1,
            json!({"v": 1}),
        ),
        task(&terminal_leaf_task),
        create(
            json!({
                "id": leaf_task_doc, "kind": "task.doc",
                "scope": {"kind": "task", "taskId": leaf_task},
            }),
            1,
            json!({"t": 1}),
        ),
        submission(&json!({
            "id": leaf_sub, "conversationId": leaf, "requestId": "req-leaf",
            "type": "input", "status": "done", "entry": leaf_entry, "answer": leaf_entry,
        })),
    ])
    .await;

    // A conversation with a live non-terminal task must not be deleted.
    let busy: ConversationId = p.id().await;
    let busy_task: TaskId = p.id().await;
    p.commit(vec![
        conversation(json!({"id": busy})),
        task(&pending_task(busy_task, busy)),
    ])
    .await;

    // Ancestor -> fork chain plus standalone document on root.
    let ancestor: ConversationId = p.id().await;
    let anc_entry: EntryId = p.id().await;
    let anc_doc: DocumentId = p.id().await;
    let fork_a: ConversationId = p.id().await;
    let fork_a_entry: EntryId = p.id().await;
    let fork_b: ConversationId = p.id().await;
    let standalone_doc: DocumentId = p.id().await;
    let anc_seq = p
        .commit(vec![
            conversation(json!({"id": ancestor})),
            entry(anc_entry, ancestor),
            create(
                json!({
                    "id": anc_doc, "kind": "settings", "history": "rewindable", "fork": "asOf",
                    "scope": {"kind": "conversation", "conversationId": ancestor},
                }),
                1,
                json!({"cwd": "/anc"}),
            ),
            create(
                json!({
                    "id": standalone_doc, "kind": "receipt", "key": "old", "history": "latest", "fork": "initial",
                    "scope": {"kind": "conversation", "conversationId": root},
                }),
                1,
                json!({"ok": true}),
            ),
        ])
        .await;
    p.commit(vec![
        conversation(
            json!({"id": fork_a, "parent": {"conversationId": ancestor, "at": anc_entry}}),
        ),
        entry(fork_a_entry, fork_a),
        conversation(
            json!({"id": fork_b, "parent": {"conversationId": ancestor, "at": anc_entry}}),
        ),
    ])
    .await;

    // Prune leaf, busy, ancestor (still needed by fork_a & fork_b), and standalone_doc.
    // Busy and ancestor are both marked prunable and reported in deferred_conversations.
    let first =
        p.0.prune(&PruneRequest {
            conversations: vec![leaf, busy, ancestor],
            busy_conversations: vec![],
            documents: vec![standalone_doc],
        })
        .await
        .unwrap();
    assert_eq!(first.deleted_conversations, vec![leaf]);
    assert_eq!(first.deferred_conversations, vec![busy, ancestor]);
    assert_eq!(first.deleted_documents, vec![standalone_doc]);

    // Leaf and its entries/tasks/submissions/documents are completely gone.
    assert_eq!(p.0.conversation(leaf).await.unwrap(), None);
    assert_eq!(p.0.entry(leaf_entry).await.unwrap(), None);
    assert_eq!(p.0.task(leaf_task).await.unwrap(), None);
    assert_eq!(p.0.submission(leaf_sub).await.unwrap(), None);
    assert_eq!(
        p.0.submission_by_request(leaf, "req-leaf").await.unwrap(),
        None
    );
    assert_eq!(p.stored(leaf_doc, Point::Current).await, None);
    assert_eq!(p.stored(leaf_task_doc, Point::Current).await, None);
    assert_eq!(p.stored(standalone_doc, Point::Current).await, None);

    // Busy conversation is untouched while its task is still pending.
    assert!(p.0.conversation(busy).await.unwrap().is_some());

    // Once busy's task ends, a later prune with an empty conversation list retries and deletes it
    // (unless explicitly guarded in busy_conversations).
    let done_busy_task = with(
        &pending_task(busy_task, busy),
        json!({"state": {"status": "terminal", "outcome": {"status": "completed", "result": null}}}),
    );
    p.commit(vec![task(&done_busy_task)]).await;
    let guarded =
        p.0.prune(&PruneRequest {
            conversations: vec![],
            busy_conversations: vec![busy],
            documents: vec![],
        })
        .await
        .unwrap();
    assert!(guarded.deleted_conversations.is_empty());
    assert_eq!(guarded.deferred_conversations, vec![busy, ancestor]);
    assert!(p.0.conversation(busy).await.unwrap().is_some());

    let retry = p.0.prune(&PruneRequest::default()).await.unwrap();
    assert_eq!(retry.deleted_conversations, vec![busy]);
    assert_eq!(retry.deferred_conversations, vec![ancestor]);
    assert_eq!(p.0.conversation(busy).await.unwrap(), None);

    // Ancestor stays whole (entries + AsOf rewindable docs readable) while fork_a and fork_b live.
    assert!(p.0.conversation(ancestor).await.unwrap().is_some());
    assert!(
        p.0.visible_entry(fork_a, anc_entry)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        p.value(anc_doc, Point::At(anc_seq)).await,
        Some(json!({"cwd": "/anc"}))
    );

    // Deleting fork_a still keeps ancestor whole because fork_b depends on it.
    let second =
        p.0.prune(&PruneRequest {
            conversations: vec![fork_a],
            busy_conversations: vec![],
            documents: vec![],
        })
        .await
        .unwrap();
    assert_eq!(second.deleted_conversations, vec![fork_a]);
    assert_eq!(second.deferred_conversations, vec![ancestor]);
    assert!(p.0.conversation(ancestor).await.unwrap().is_some());
    assert!(
        p.0.visible_entry(fork_b, anc_entry)
            .await
            .unwrap()
            .is_some()
    );

    // Deleting the last fork (fork_b) cascades and deletes ancestor too!
    let third =
        p.0.prune(&PruneRequest {
            conversations: vec![fork_b],
            busy_conversations: vec![],
            documents: vec![],
        })
        .await
        .unwrap();
    assert_eq!(third.deleted_conversations, vec![fork_b, ancestor]);
    assert_eq!(third.deferred_conversations, Vec::<ConversationId>::new());
    assert_eq!(p.0.conversation(fork_b).await.unwrap(), None);
    assert_eq!(p.0.conversation(ancestor).await.unwrap(), None);
    assert_eq!(p.0.entry(anc_entry).await.unwrap(), None);
    assert_eq!(p.stored(anc_doc, Point::Current).await, None);
}

pub async fn a_closed_storage_answers_nothing(p: Probe<'_>) {
    p.root().await;
    p.0.close().unwrap();
    assert!(p.0.session_initialized().await.is_err());
    assert!(p.0.conversation(ROOT_CONVERSATION).await.is_err());
    assert!(
        p.0.commit(&[vec![conversation(json!({"id": 2}))]])
            .await
            .is_err()
    );
    assert!(p.0.prune(&PruneRequest::default()).await.is_err());
    assert!(p.0.mint_id().await.is_err());
}
