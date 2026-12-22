use attnx_kernel::{
    ConversationId, ConversationQuery, Cursor, DocumentId, EntryId, EntryQuery, EntryRecord, Page,
    Point, ScanOrder, StorageError, SubmissionId, SubmissionQuery, SubmissionStatus, TaskId,
    TaskQuery, TaskStatus,
};
use serde_json::{Value, json};

use crate::probe::{
    Probe, conversation, create, entry, entry_of, pending_task, request_error, same, submission,
    task, with,
};

const NOWHERE: ConversationId = ConversationId(999_999);

fn all_of(conversation: ConversationId) -> EntryQuery {
    EntryQuery {
        conversation,
        oldest: None,
        newest: None,
        order: None,
    }
}

fn ids(page: &Page<EntryRecord>) -> Vec<EntryId> {
    page.items.iter().map(|entry| entry.id).collect()
}

/// A cursor survives being sent to a client and back.
fn sent(cursor: Option<Cursor>) -> Option<Cursor> {
    serde_json::from_value(json!(cursor)).unwrap()
}

pub async fn a_value_is_read_as_it_was_written(p: Probe<'_>) {
    let root = p.root().await;
    // The deepest value that serde_json reads by default, and so the deepest that a host can get.
    let nested = (0..127).fold(json!("deep"), |value, _| json!([value]));
    let data = json!({
        "costs": [0.907_303_832_202_868_9, 0.985_690_694_632_869_5, 1e-7, 5e-324, 1.0, -0.5],
        "counts": [u64::MAX, i64::MIN],
        "text": "é\u{0}\n🙂",
        "z": null,
        "a": nested,
    });
    let id: EntryId = p.id().await;
    let written = json!({"id": id, "conversationId": root, "kind": "message", "data": data});
    let document: DocumentId = p.id().await;
    let values = json!({"id": document, "kind": "values", "scope": {"kind": "session"}});
    p.commit(vec![
        entry_of(written.clone()),
        create(values, 1, data.clone()),
    ])
    .await;
    let read = p.0.entry(id).await.unwrap().unwrap().entry;
    assert_eq!(json!(read).to_string(), written.to_string());
    let read = p.value(document, Point::Current).await.unwrap();
    assert_eq!(read.to_string(), data.to_string());
}

pub async fn entries_are_ordered_by_id_not_by_commit(p: Probe<'_>) {
    let root = p.root().await;
    let marker = json!({"id": 20, "conversationId": root, "kind": "marker", "head": 10});
    p.commit(vec![
        entry(EntryId(30), root),
        entry(EntryId(10), root),
        entry_of(marker.clone()),
    ])
    .await;
    let page = p.0.scan_entries(all_of(root), 10, None).await.unwrap();
    assert_eq!(ids(&page), [EntryId(30), EntryId(20), EntryId(10)]);
    same(p.0.latest_head_marker(root, None).await.unwrap(), &marker);
}

pub async fn an_entry_scan_goes_on_below_its_last_item_after_a_new_commit(p: Probe<'_>) {
    let root = p.root().await;
    let [oldest, middle, newest] = p.ids().await;
    p.commit(vec![
        entry(oldest, root),
        entry(middle, root),
        entry(newest, root),
    ])
    .await;
    let first = p.0.scan_entries(all_of(root), 2, None).await.unwrap();
    assert_eq!(ids(&first), [newest, middle]);
    p.commit(vec![entry(p.id().await, root)]).await;
    let second = p.0.scan_entries(all_of(root), 2, first.next).await.unwrap();
    assert_eq!((ids(&second), second.next), (vec![oldest], None));
}

pub async fn conversations_are_paged_in_id_order(p: Probe<'_>) {
    let root = p.root().await;
    let [second, third]: [ConversationId; 2] = p.ids().await;
    p.commit(vec![
        conversation(json!({"id": third})),
        conversation(json!({"id": second})),
    ])
    .await;
    let query = ConversationQuery::default();
    let page = p.0.scan_conversations(query, 2, None).await.unwrap();
    assert_eq!(
        page.items.iter().map(|c| c.id).collect::<Vec<_>>(),
        [root, second]
    );
    let rest =
        p.0.scan_conversations(query, 2, sent(page.next))
            .await
            .unwrap();
    assert_eq!(rest.items.iter().map(|c| c.id).collect::<Vec<_>>(), [third]);
    assert_eq!(rest.next, None);
}

pub async fn conversations_are_found_by_their_owner(p: Probe<'_>) {
    let root = p.root().await;
    let [other, first, second, third]: [ConversationId; 4] = p.ids().await;
    let [one, two]: [TaskId; 2] = p.ids().await;
    let owned = |id: ConversationId, by: ConversationId, task: TaskId| {
        conversation(json!({"id": id, "owner": {"conversationId": by, "taskId": task}}))
    };
    p.commit(vec![
        conversation(json!({"id": other})),
        owned(first, root, one),
        owned(second, root, two),
        owned(third, other, one),
    ])
    .await;
    let find = async |by: Option<ConversationId>, task: Option<TaskId>| {
        let query = ConversationQuery {
            owner_conversation: by,
            owner_task: task,
            order: None,
        };
        let mut found = Vec::new();
        let mut cursor = None;
        loop {
            let page = p.0.scan_conversations(query, 1, cursor).await.unwrap();
            found.extend(page.items.iter().map(|conversation| conversation.id));
            cursor = page.next;
            if cursor.is_none() {
                return found;
            }
        }
    };
    assert_eq!(find(Some(root), None).await, [first, second]);
    assert_eq!(find(None, Some(one)).await, [first, third]);
    assert_eq!(find(Some(root), Some(one)).await, [first]);
}

pub async fn a_fork_shows_each_ancestor_up_to_its_fork_point(p: Probe<'_>) {
    let marker = |id: EntryId, conversation: ConversationId, head: EntryId| {
        entry_of(json!({
            "id": id, "conversationId": conversation, "kind": "marker", "head": head
        }))
    };
    let fork = |id: ConversationId, parent: ConversationId, at: EntryId| {
        conversation(json!({"id": id, "parent": {"conversationId": parent, "at": at}}))
    };
    let root = p.root().await;
    let [root_first, root_fork, root_same_commit] = p.ids().await;
    let root_seq = p
        .commit(vec![
            entry(root_first, root),
            marker(root_fork, root, root_first),
            entry(root_same_commit, root),
        ])
        .await;
    let child: ConversationId = p.id().await;
    p.commit(vec![fork(child, root, root_fork)]).await;
    let [child_fork, child_after] = p.ids().await;
    p.commit(vec![entry(child_fork, child), entry(child_after, child)])
        .await;
    let root_later = p.id().await;
    p.commit(vec![entry(root_later, root)]).await;
    let grandchild: ConversationId = p.id().await;
    p.commit(vec![fork(grandchild, child, child_fork)]).await;
    let [head, tail] = p.ids().await;
    p.commit(vec![
        marker(head, grandchild, head),
        entry(tail, grandchild),
    ])
    .await;
    let child_later = p.id().await;
    p.commit(vec![entry(child_later, child)]).await;

    let newest_first = all_of(grandchild);
    let oldest_first = EntryQuery {
        order: Some(ScanOrder::Ascending),
        ..newest_first
    };
    for (query, expected) in [
        (
            newest_first,
            [tail, head, child_fork, root_fork, root_first],
        ),
        (
            oldest_first,
            [root_first, root_fork, child_fork, head, tail],
        ),
    ] {
        let first = p.0.scan_entries(query, 2, None).await.unwrap();
        assert_eq!(ids(&first), expected[..2]);
        let second = p.0.scan_entries(query, 2, first.next).await.unwrap();
        assert_eq!(ids(&second), expected[2..4]);
        let without_order = all_of(grandchild);
        let third =
            p.0.scan_entries(without_order, 2, second.next)
                .await
                .unwrap();
        assert_eq!((ids(&third), third.next), (expected[4..].to_vec(), None));
    }
    let up = p.0.scan_entries(oldest_first, 2, None).await.unwrap();
    let down = EntryQuery {
        order: Some(ScanOrder::Descending),
        ..newest_first
    };
    request_error(p.0.scan_entries(down, 2, up.next).await, "cursor");

    let between = async |oldest, newest, order| {
        let query = EntryQuery {
            conversation: grandchild,
            oldest,
            newest,
            order,
        };
        let page = p.0.scan_entries(query, 10, None).await.unwrap();
        ids(&page)
    };
    let up = Some(ScanOrder::Ascending);
    assert_eq!(
        between(Some(root_fork), Some(child_fork), up).await,
        [root_fork, child_fork]
    );
    assert_eq!(between(Some(head), None, None).await, [tail, head]);
    assert_eq!(
        between(Some(root_first), Some(child_fork), None).await,
        [child_fork, root_fork, root_first]
    );

    let head_at = async |cutoff| {
        let marker = p.0.latest_head_marker(grandchild, cutoff).await.unwrap();
        marker.map(|marker| (marker.id, marker.head.unwrap()))
    };
    assert_eq!(head_at(None).await, Some((head, head)));
    assert_eq!(
        head_at(Some(child_fork)).await,
        Some((root_fork, root_first))
    );
    assert_eq!(head_at(Some(root_first)).await, None);

    let seen =
        p.0.visible_entry(grandchild, root_first)
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        (seen.entry.conversation_id, seen.commit_seq),
        (root, root_seq)
    );
    assert!(
        p.0.visible_entry(grandchild, child_fork)
            .await
            .unwrap()
            .is_some()
    );
    assert!(p.0.visible_entry(grandchild, tail).await.unwrap().is_some());
    for hidden in [
        root_same_commit,
        root_later,
        child_after,
        child_later,
        EntryId(999_999),
    ] {
        assert_eq!(p.0.visible_entry(grandchild, hidden).await.unwrap(), None);
    }
    assert_eq!(p.0.visible_entry(root, head).await.unwrap(), None);
    let unknown = "unknown conversation";
    request_error(p.0.visible_entry(NOWHERE, root_first).await, unknown);
    request_error(p.0.scan_entries(all_of(NOWHERE), 10, None).await, unknown);
}

pub async fn a_cursor_keeps_the_order_of_its_scan(p: Probe<'_>) {
    let root = p.root().await;
    let conversations: [ConversationId; 3] = p.ids().await;
    let tasks: [TaskId; 3] = p.ids().await;
    let submissions: [SubmissionId; 3] = p.ids().await;
    for id in conversations {
        p.commit(vec![conversation(json!({"id": id}))]).await;
    }
    for id in tasks {
        p.commit(vec![task(&pending_task(id, root))]).await;
    }
    for id in submissions {
        let queued = json!({"id": id, "conversationId": root, "type": "input", "status": "queued"});
        p.commit(vec![submission(&queued)]).await;
    }
    type Scanned = Result<(Vec<u64>, Option<Cursor>), StorageError>;
    let scan = async |table: usize, order: Option<ScanOrder>, cursor| -> Scanned {
        fn split<T>(page: Page<T>, id: impl Fn(&T) -> u64) -> (Vec<u64>, Option<Cursor>) {
            (page.items.iter().map(id).collect(), page.next)
        }
        Ok(match table {
            0 => {
                let query = ConversationQuery {
                    order,
                    ..Default::default()
                };
                split(p.0.scan_conversations(query, 2, cursor).await?, |c| c.id.0)
            }
            1 => {
                let query = TaskQuery {
                    order,
                    ..Default::default()
                };
                split(p.0.scan_tasks(query, 2, cursor).await?, |t| t.id.0)
            }
            _ => {
                let query = SubmissionQuery {
                    order,
                    ..Default::default()
                };
                split(p.0.scan_submissions(query, 2, cursor).await?, |s| s.id.0)
            }
        })
    };
    let mut with_root = vec![root.0];
    with_root.extend(conversations.map(|id| id.0));
    let expected = [
        with_root,
        tasks.map(|id| id.0).to_vec(),
        submissions.map(|id| id.0).to_vec(),
    ];
    for (table, oldest_first) in expected.into_iter().enumerate() {
        let newest_first: Vec<u64> = oldest_first.iter().rev().copied().collect();
        for (order, expected) in [
            (None, &oldest_first),
            (Some(ScanOrder::Ascending), &oldest_first),
            (Some(ScanOrder::Descending), &newest_first),
        ] {
            let (mut found, mut next) = scan(table, order, None).await.unwrap();
            while next.is_some() {
                let (more, after) = scan(table, None, sent(next)).await.unwrap();
                found.extend(more);
                next = after;
            }
            assert_eq!(found, *expected);
        }
        let (_, next) = scan(table, Some(ScanOrder::Descending), None)
            .await
            .unwrap();
        request_error(
            scan(table, Some(ScanOrder::Ascending), next).await,
            "cursor",
        );
    }
}

pub async fn a_task_is_replaced_whole_and_found_by_its_state(p: Probe<'_>) {
    let root = p.root().await;
    let [first, second, third]: [TaskId; 3] = p.ids().await;
    let with_memo = with(
        &pending_task(first, root),
        json!({"memos": {"winner": "first"}}),
    );
    p.commit(vec![
        task(&with_memo),
        task(&with(
            &pending_task(second, root),
            json!({"background": true}),
        )),
        task(&with(
            &pending_task(third, root),
            json!({"abortRequested": true}),
        )),
    ])
    .await;
    let running = with(
        &with_memo,
        json!({
            "state": {"status": "running", "checkpoint": {"phase": "effect", "attempt": 1}},
            "abortRequested": true,
        }),
    );
    p.commit(vec![task(&running)]).await;
    same(p.0.task(first).await.unwrap(), &running);
    let ended = with(
        &pending_task(first, root),
        json!({
            "state": {
                "status": "terminal",
                "outcome": {"status": "completed", "result": {"entryId": 99}},
            },
            "abortRequested": true,
        }),
    );
    p.commit(vec![task(&ended)]).await;
    same(p.0.task(first).await.unwrap(), &ended);

    let pending = TaskQuery {
        status: Some(TaskStatus::Pending),
        ..Default::default()
    };
    let page = p.0.scan_tasks(pending.clone(), 1, None).await.unwrap();
    assert_eq!(page.items[0].id, second);
    let rest = p.0.scan_tasks(pending, 1, page.next).await.unwrap();
    assert_eq!((rest.items[0].id, rest.next), (third, None));
    for (query, expected) in [
        (
            TaskQuery {
                status: Some(TaskStatus::Terminal),
                abort_requested: Some(true),
                ..Default::default()
            },
            first,
        ),
        (
            TaskQuery {
                background: Some(true),
                ..Default::default()
            },
            second,
        ),
    ] {
        let found = p.0.scan_tasks(query, 10, None).await.unwrap().items;
        assert_eq!(
            found.iter().map(|task| task.id).collect::<Vec<_>>(),
            [expected]
        );
    }
    let other_kind = TaskQuery {
        kind: Some("test.other".into()),
        ..Default::default()
    };
    assert_eq!(
        p.0.scan_tasks(other_kind, 10, None).await.unwrap().items,
        []
    );
}

async fn tasks_with(p: &Probe<'_>, status: TaskStatus) -> Vec<Value> {
    let query = TaskQuery {
        status: Some(status),
        ..Default::default()
    };
    let found = p.0.scan_tasks(query, 10, None).await.unwrap().items;
    found.iter().map(|task| json!(task)).collect()
}

pub async fn waiting_and_completing_tasks_are_found_by_status(p: Probe<'_>) {
    let root = p.root().await;
    let [owner, waiting, completing]: [TaskId; 3] = p.ids().await;
    let owning = pending_task(owner, root);
    let waiting = with(
        &pending_task(waiting, root),
        json!({
            "owner": owner,
            "state": {
                "status": "waiting", "checkpoint": {"phase": "next"},
                "on": [owner], "policy": "allSettled",
            },
            "memos": {"kept": true},
        }),
    );
    let outcome = json!({"status": "failed", "error": {"message": "held"}});
    let completing = with(
        &pending_task(completing, root),
        json!({"owner": owner, "state": {"status": "completing", "outcome": outcome}}),
    );
    p.commit(vec![task(&owning), task(&waiting), task(&completing)])
        .await;
    assert_eq!(tasks_with(&p, TaskStatus::Waiting).await, [waiting]);
    assert_eq!(
        tasks_with(&p, TaskStatus::Completing).await,
        std::slice::from_ref(&completing)
    );
    assert_eq!(tasks_with(&p, TaskStatus::Pending).await, [owning]);
    let ended = with(
        &completing,
        json!({"state": {"status": "terminal", "outcome": outcome}}),
    );
    p.commit(vec![task(&ended)]).await;
    assert_eq!(
        tasks_with(&p, TaskStatus::Completing).await,
        Vec::<Value>::new()
    );
    assert_eq!(tasks_with(&p, TaskStatus::Terminal).await, [ended]);
}

pub async fn a_sleeping_task_is_found_until_it_wakes(p: Probe<'_>) {
    let root = p.root().await;
    let sleeping = with(
        &pending_task(p.id().await, root),
        json!({
            "state": {"status": "sleeping", "checkpoint": {"phase": "next"}, "until": 61_000},
            "memos": {"kept": true},
        }),
    );
    p.commit(vec![task(&sleeping)]).await;
    assert_eq!(
        tasks_with(&p, TaskStatus::Sleeping).await,
        std::slice::from_ref(&sleeping)
    );
    let running = with(
        &sleeping,
        json!({"state": {"status": "running", "checkpoint": {"phase": "next"}}}),
    );
    p.commit(vec![task(&running)]).await;
    assert_eq!(
        tasks_with(&p, TaskStatus::Sleeping).await,
        Vec::<Value>::new()
    );
    assert_eq!(tasks_with(&p, TaskStatus::Running).await, [running]);
}

pub async fn signals_waits_and_wakes_are_stored_whole(p: Probe<'_>) {
    let root = p.root().await;
    let ids: [TaskId; 5] = p.ids().await;
    let signals = json!([{"signal": "app.answer", "key": "a"}]);
    let next = json!({"phase": "next"});
    let states = [
        json!({"status": "sleeping", "checkpoint": next, "signals": signals}),
        json!({"status": "sleeping", "checkpoint": next, "until": 61_000, "signals": signals}),
        json!({"status": "waiting", "checkpoint": next, "on": [ids[0], ids[1]], "policy": "any"}),
        json!({
            "status": "pending", "checkpoint": next,
            "wake": {"reason": "tasks", "ended": [ids[0]]},
        }),
        json!({
            "status": "running", "checkpoint": next,
            "wake": {"reason": "signal", "signal": "app.answer", "key": "a"},
        }),
    ];
    let mut tasks: Vec<Value> = ids
        .iter()
        .zip(states)
        .map(|(id, state)| with(&pending_task(*id, root), json!({"state": state})))
        .collect();
    let answered = json!({"signal.app.answer/a": {"version": 1, "value": {"text": "yes"}}});
    tasks[1] = with(&tasks[1], json!({"memos": answered}));
    p.commit(tasks.iter().map(task).collect()).await;
    for (id, expected) in ids.iter().zip(&tasks) {
        same(p.0.task(*id).await.unwrap(), expected);
    }
    assert_eq!(tasks_with(&p, TaskStatus::Sleeping).await, tasks[..2]);
    assert_eq!(tasks_with(&p, TaskStatus::Waiting).await, tasks[2..3]);
}

pub async fn a_request_id_belongs_to_one_conversation(p: Probe<'_>) {
    let root = p.root().await;
    let other: ConversationId = p.id().await;
    p.commit(vec![conversation(json!({"id": other}))]).await;
    let [first, second, third]: [SubmissionId; 3] = p.ids().await;
    let queued = |id: SubmissionId, conversation: ConversationId, request: &str| {
        json!({
            "id": id, "conversationId": conversation, "requestId": request,
            "type": "input", "status": "queued",
        })
    };
    let in_root = queued(first, root, "same");
    let in_other = queued(third, other, "same");
    let moved = queued(second, root, "other");
    p.commit(vec![
        submission(&in_root),
        submission(&moved),
        submission(&in_other),
    ])
    .await;
    same(
        p.0.submission_by_request(root, "same").await.unwrap(),
        &in_root,
    );
    same(
        p.0.submission_by_request(other, "same").await.unwrap(),
        &in_other,
    );
    assert_eq!(
        p.0.submission_by_request(other, "other").await.unwrap(),
        None
    );

    let entry: EntryId = p.id().await;
    let placed = with(&moved, json!({"status": "placed", "entry": entry}));
    p.commit(vec![submission(&placed)]).await;
    same(p.0.submission(second).await.unwrap(), &placed);
    same(
        p.0.submission_by_request(root, "other").await.unwrap(),
        &placed,
    );

    let find = async |conversation, status| {
        let query = SubmissionQuery {
            conversation,
            status,
            order: None,
        };
        let mut found = Vec::new();
        let mut cursor = None;
        loop {
            let page = p.0.scan_submissions(query, 1, cursor).await.unwrap();
            found.extend(page.items.iter().map(|submission| submission.id));
            cursor = page.next;
            if cursor.is_none() {
                return found;
            }
        }
    };
    let (queued, placed) = (
        Some(SubmissionStatus::Queued),
        Some(SubmissionStatus::Placed),
    );
    assert_eq!(find(None, None).await, [first, second, third]);
    assert_eq!(find(Some(root), None).await, [first, second]);
    assert_eq!(find(None, queued).await, [first, third]);
    assert_eq!(find(None, placed).await, [second]);
    assert_eq!(find(Some(other), queued).await, [third]);
    assert_eq!(find(Some(other), placed).await, []);
}

/// Stores each submission as it starts, then as it ends, and reads it back both ways.
async fn settle(p: &Probe<'_>, steps: [(Value, Value); 2]) {
    let root = p.root().await;
    for (number, (start, end)) in steps.into_iter().enumerate() {
        let id: SubmissionId = p.id().await;
        let request = format!("request-{number}");
        let started = with(
            &json!({"id": id, "conversationId": root, "requestId": request}),
            start,
        );
        let ended = with(&started, end);
        for record in [started, ended] {
            p.commit(vec![submission(&record)]).await;
            same(p.0.submission(id).await.unwrap(), &record);
            same(
                p.0.submission_by_request(root, &request).await.unwrap(),
                &record,
            );
        }
    }
}

pub async fn a_passive_write_goes_from_queued_to_its_end(p: Probe<'_>) {
    let queued = json!({"type": "write", "status": "queued"});
    let unanswered =
        json!({"status": "unanswered", "reason": "closed", "detail": {"retryable": false}});
    settle(
        &p,
        [
            (queued.clone(), json!({"status": "done", "entry": 50})),
            (queued, unanswered),
        ],
    )
    .await;
}

pub async fn a_continue_has_no_entry(p: Probe<'_>) {
    let placed = json!({"type": "continue", "status": "placed"});
    settle(
        &p,
        [
            (placed.clone(), json!({"status": "done", "answer": 50})),
            (
                placed,
                json!({"status": "unanswered", "reason": "nothing_to_answer"}),
            ),
        ],
    )
    .await;
}
