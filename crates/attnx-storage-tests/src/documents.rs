use attnx_kernel::{
    ConversationId, DocumentAddress, DocumentId, DocumentQuery, Point, Refusal, Scope,
    SubmissionId, TaskId, TaskQuery, TaskStatus, Write,
};
use serde_json::{Value, json};

use crate::probe::{
    Probe, base, conversation, copy, create, delta, entry, pending_task, request_error, same,
    submission, task, with,
};

fn rewindable(id: DocumentId, kind: &str, conversation: ConversationId) -> Value {
    json!({
        "id": id, "kind": kind, "history": "rewindable", "fork": "asOf",
        "scope": {"kind": "conversation", "conversationId": conversation},
    })
}

fn session(id: DocumentId, kind: &str) -> Value {
    json!({"id": id, "kind": kind, "scope": {"kind": "session"}})
}

fn address(kind: &str, scope: Scope, key: Option<&str>) -> DocumentAddress {
    DocumentAddress {
        kind: kind.into(),
        scope,
        key: key.map(Into::into),
    }
}

async fn found(p: &Probe<'_>, address: &DocumentAddress, at: Point) -> Option<DocumentId> {
    let record = p.0.find_document(address, at).await.unwrap();
    record.map(|record| record.document.id)
}

async fn alive(p: &Probe<'_>, scope: Scope, at: Point, kind: Option<&str>) -> Vec<DocumentId> {
    let query = DocumentQuery {
        scope,
        at,
        kind: kind.map(Into::into),
    };
    let mut found = Vec::new();
    let mut cursor = None;
    loop {
        let page = p.0.scan_documents(query.clone(), 1, cursor).await.unwrap();
        found.extend(page.items.iter().map(|record| record.document.id));
        cursor = page.next;
        if cursor.is_none() {
            return found;
        }
    }
}

pub async fn a_rewindable_document_is_read_at_any_point_of_its_life(p: Probe<'_>) {
    let root = p.root().await;
    let scope = Scope::Conversation {
        conversation_id: root,
    };
    let [first, second]: [DocumentId; 2] = p.ids().await;
    let notes = |id| rewindable(id, "conversation.notes", root);
    let start = json!({"items": ["a"], "nested": {"count": 1}});
    let created = p.commit(vec![create(notes(first), 1, start.clone())]).await;
    let ops = json!([["p", ["items"], 1, 0, ["b"]], ["s", ["nested", "count"], 2]]);
    let changed = p.commit(vec![delta(first, 1, ops)]).await;
    let checkpoint = json!({"items": ["checkpoint"], "nested": {"count": 3}});
    let based = p.commit(vec![base(first, 2, checkpoint.clone())]).await;
    let replacement = json!({"items": ["replacement"], "nested": {"count": 4}});
    let replaced = p
        .commit(vec![delta(first, 2, json!([["r", replacement]]))])
        .await;
    let after_change = json!({"items": ["a", "b"], "nested": {"count": 2}});
    for (at, version, value, deltas) in [
        (Point::At(created), 1, &start, 0),
        (Point::At(changed), 1, &after_change, 1),
        (Point::At(based), 2, &checkpoint, 0),
        (Point::At(replaced), 2, &replacement, 1),
        (Point::Current, 2, &replacement, 1),
    ] {
        let stored = p.stored(first, at).await.unwrap();
        assert_eq!(
            (stored.version, stored.deltas_since_base),
            (version, deltas)
        );
        assert_eq!(stored.value, *value);
    }

    let retired = p
        .commit(vec![
            create(notes(second), 1, json!({"items": ["new"]})),
            Write::RetireDocument(first),
            delta(first, 2, json!([["s", ["retiring"], true]])),
        ])
        .await;
    let at_address = address("conversation.notes", scope, None);
    assert_eq!(
        found(&p, &at_address, Point::At(changed)).await,
        Some(first)
    );
    assert_eq!(
        found(&p, &at_address, Point::At(retired)).await,
        Some(second)
    );
    assert_eq!(alive(&p, scope, Point::At(changed), None).await, [first]);
    assert_eq!(alive(&p, scope, Point::At(retired), None).await, [second]);
    assert_eq!(p.value(first, Point::At(retired)).await, None);
    assert_eq!(p.value(first, Point::At(replaced)).await, Some(replacement));
    assert_eq!(
        p.value(second, Point::Current).await,
        Some(json!({"items": ["new"]}))
    );
}

pub async fn a_long_run_of_changes_replays_over_a_replaced_root(p: Probe<'_>) {
    let root = p.root().await;
    let id: DocumentId = p.id().await;
    let rows = |offset: i64| -> Value {
        (0..512)
            .map(|row| json!({"value": offset + row, "stable": format!("row-{offset}-{row}")}))
            .collect()
    };
    let start = json!({"revision": 0, "rows": rows(0)});
    let document = rewindable(id, "conversation.long-tail", root);
    let created = p.commit(vec![create(document, 1, start.clone())]).await;
    let change = async |value: &mut Value, revision: i64| {
        let row = (revision * 17 % 512) as usize;
        value["rows"][row]["value"] = json!(-revision);
        value["revision"] = json!(revision);
        let ops = json!([
            ["s", ["rows", row, "value"], -revision],
            ["s", ["revision"], revision]
        ]);
        p.commit(vec![delta(id, 1, ops)]).await
    };
    let mut before = start.clone();
    let mut before_at = created;
    for revision in 1..=24 {
        before_at = change(&mut before, revision).await;
    }
    let replacement = json!({"revision": 100, "rows": rows(10_000)});
    let replaced_at = p
        .commit(vec![delta(id, 1, json!([["r", replacement]]))])
        .await;
    let mut now = replacement.clone();
    for revision in 101..=124 {
        change(&mut now, revision).await;
    }
    assert_eq!(p.value(id, Point::At(created)).await, Some(start));
    assert_eq!(p.value(id, Point::At(before_at)).await, Some(before));
    assert_eq!(p.value(id, Point::At(replaced_at)).await, Some(replacement));
    assert_eq!(p.value(id, Point::Current).await, Some(now));
}

pub async fn a_copy_does_not_follow_its_source(p: Probe<'_>) {
    let root = p.root().await;
    let [child, second]: [ConversationId; 2] = p.ids().await;
    p.commit(vec![
        conversation(json!({"id": child})),
        conversation(json!({"id": second})),
    ])
    .await;
    let [source, past, current, retired]: [DocumentId; 4] = p.ids().await;
    let document = |id, conversation| rewindable(id, "copy.source", conversation);
    let old = json!({"count": 1, "rows": ["base"]});
    let new = json!({"count": 2, "rows": ["base", "current"]});
    let created = p
        .commit(vec![create(document(source, root), 2, old.clone())])
        .await;
    let ops = json!([["s", ["count"], 2], ["p", ["rows"], 1, 0, ["current"]]]);
    p.commit(vec![delta(source, 2, ops)]).await;
    p.commit(vec![
        copy(document(past, child), source, Point::At(created)),
        copy(document(current, second), source, Point::Current),
        copy(document(retired, root), source, Point::Current),
        Write::RetireDocument(retired),
    ])
    .await;
    let copied = p.stored(past, Point::Current).await.unwrap();
    assert_eq!((copied.version, copied.value), (2, old));
    assert_eq!(p.value(current, Point::Current).await, Some(new.clone()));
    assert_eq!(p.value(retired, Point::Current).await, None);
    p.commit(vec![
        base(source, 2, json!({"count": 99, "rows": []})),
        Write::RetireDocument(source),
    ])
    .await;
    assert_eq!(p.value(current, Point::Current).await, Some(new.clone()));

    let [latest, of_latest]: [DocumentId; 2] = p.ids().await;
    let document_of = |id: DocumentId, conversation: ConversationId| {
        json!({
            "id": id, "kind": "copy.latest", "history": "latest", "fork": "current",
            "scope": {"kind": "conversation", "conversationId": conversation},
        })
    };
    p.commit(vec![create(
        document_of(latest, root),
        4,
        json!({"kept": "copy"}),
    )])
    .await;
    p.commit(vec![copy(
        document_of(of_latest, child),
        latest,
        Point::Current,
    )])
    .await;
    p.commit(vec![
        base(latest, 4, json!({"kept": "source"})),
        Write::RetireDocument(latest),
    ])
    .await;
    let copied = p.stored(of_latest, Point::Current).await.unwrap();
    assert_eq!((copied.version, copied.value), (4, json!({"kept": "copy"})));

    let [conflict, mismatch]: [DocumentId; 2] = p.ids().await;
    let retires_its_source = vec![
        copy(
            rewindable(conflict, "copy.conflict", child),
            current,
            Point::Current,
        ),
        Write::RetireDocument(current),
    ];
    assert_eq!(
        p.refused(retires_its_source).await,
        Refusal::SourceChanged(current)
    );
    assert_eq!(p.value(conflict, Point::Current).await, None);
    assert_eq!(p.value(current, Point::Current).await, Some(new));
    let of_another_kind = rewindable(mismatch, "copy.mismatch", child);
    let refused = p
        .refused(vec![copy(of_another_kind, current, Point::Current)])
        .await;
    assert_eq!(refused, Refusal::SourceMismatch(current));
    assert_eq!(p.value(mismatch, Point::Current).await, None);
}

pub async fn a_new_version_needs_a_base_and_a_latest_document_has_no_past(p: Probe<'_>) {
    p.root().await;
    let id: DocumentId = p.id().await;
    p.commit(vec![create(
        session(id, "session.settings"),
        1,
        json!({"count": 1}),
    )])
    .await;
    p.commit(vec![delta(id, 1, json!([["s", ["count"], 2]]))])
        .await;
    let migrated = p.commit(vec![base(id, 2, json!({"count": 3}))]).await;
    let stored = p.stored(id, Point::Current).await.unwrap();
    assert_eq!((stored.version, stored.value), (2, json!({"count": 3})));
    let past = p.0.document(id, Point::At(migrated)).await;
    request_error(past, "does not retain historical content");
    assert_eq!(
        p.refused(vec![delta(id, 1, json!([["s", ["count"], 4]]))])
            .await,
        Refusal::VersionWithoutBase(id)
    );
    assert_eq!(p.value(id, Point::Current).await, Some(json!({"count": 3})));
    p.commit(vec![Write::RetireDocument(id)]).await;
    assert_eq!(p.value(id, Point::Current).await, None);
    assert_eq!(
        p.refused(vec![base(id, 2, json!({}))]).await,
        Refusal::Retired(id)
    );
    let unknown = DocumentId(999_999);
    assert_eq!(
        p.refused(vec![Write::RetireDocument(unknown)]).await,
        Refusal::UnknownDocument(unknown)
    );
}

pub async fn documents_are_found_by_address_and_by_scope(p: Probe<'_>) {
    let root = p.root().await;
    let task_id: TaskId = p.id().await;
    let [first, second, of_root, alone, member, other]: [DocumentId; 6] = p.ids().await;
    let of_task = |id: DocumentId, kind: &str| json!({"id": id, "kind": kind, "scope": {"kind": "task", "taskId": task_id}});
    let created = p
        .commit(vec![
            task(&pending_task(task_id, root)),
            create(
                with(&session(first, "cache"), json!({"key": "a"})),
                1,
                json!({}),
            ),
            create(
                with(&session(second, "cache"), json!({"key": "b"})),
                1,
                json!({}),
            ),
            create(
                json!({
                    "id": of_root, "kind": "cache", "key": "a",
                    "history": "latest", "fork": "current",
                    "scope": {"kind": "conversation", "conversationId": root},
                }),
                1,
                json!({}),
            ),
            create(of_task(alone, "task.cache"), 1, json!({})),
            create(
                with(&of_task(member, "task.cache"), json!({"key": ""})),
                1,
                json!({}),
            ),
            create(of_task(other, "task.other"), 1, json!({})),
        ])
        .await;
    let in_root = Scope::Conversation {
        conversation_id: root,
    };
    let in_task = Scope::Task { task_id };
    for (address, expected) in [
        (address("cache", Scope::Session, Some("a")), Some(first)),
        (address("cache", Scope::Session, Some("b")), Some(second)),
        (address("cache", Scope::Session, None), None),
        (address("cache", in_root, Some("a")), Some(of_root)),
        (address("task.cache", in_task, None), Some(alone)),
        (address("task.cache", in_task, Some("")), Some(member)),
    ] {
        assert_eq!(
            found(&p, &address, Point::Current).await,
            expected,
            "{address:?}"
        );
    }
    let now = Point::Current;
    assert_eq!(alive(&p, Scope::Session, now, None).await, [first, second]);
    assert_eq!(alive(&p, in_root, now, None).await, [of_root]);
    assert_eq!(alive(&p, in_task, now, None).await, [alone, member, other]);
    assert_eq!(
        alive(&p, in_task, now, Some("task.cache")).await,
        [alone, member]
    );
    let past = p.0.document(alone, Point::At(created)).await;
    request_error(past, "does not retain historical content");
}

pub async fn one_address_has_one_current_document(p: Probe<'_>) {
    let root = p.root().await;
    let [first, second, empty]: [DocumentId; 3] = p.ids().await;
    p.commit(vec![create(
        session(first, "single"),
        1,
        json!({"value": 1}),
    )])
    .await;
    let refused = p
        .refused(vec![
            create(session(second, "single"), 1, json!({"value": 2})),
            delta(first, 1, json!([])),
        ])
        .await;
    assert_eq!(refused, Refusal::AddressTaken(second));
    assert_eq!(
        p.value(first, Point::Current).await,
        Some(json!({"value": 1}))
    );
    assert_eq!(p.value(second, Point::Current).await, None);

    let short_lived = with(&rewindable(empty, "single", root), json!({"key": "empty"}));
    let at = p
        .commit(vec![
            create(short_lived, 1, json!({})),
            Write::RetireDocument(empty),
        ])
        .await;
    let scope = Scope::Conversation {
        conversation_id: root,
    };
    let at_address = address("single", scope, Some("empty"));
    for point in [Point::Current, Point::At(at)] {
        assert_eq!(p.value(empty, point).await, None);
        assert_eq!(found(&p, &at_address, point).await, None);
    }
}

pub async fn one_document_is_created_or_changed_in_a_batch_not_both(p: Probe<'_>) {
    p.root().await;
    for create_first in [true, false] {
        let id: DocumentId = p.id().await;
        let mut batch = vec![
            create(session(id, "twice"), 1, json!({"x": 1})),
            delta(id, 1, json!([["s", ["x"], 2]])),
        ];
        if !create_first {
            batch.reverse();
        }
        assert_eq!(p.refused(batch).await, Refusal::ContentRepeated(id));
        assert_eq!(p.value(id, Point::Current).await, None);
    }
}

pub async fn a_refused_document_undoes_the_records_of_its_batch(p: Probe<'_>) {
    let root = p.root().await;
    let task_id: TaskId = p.id().await;
    let submission_id: SubmissionId = p.id().await;
    let [document, conflicting]: [DocumentId; 2] = p.ids().await;
    let pending = pending_task(task_id, root);
    let queued = json!({
        "id": submission_id, "conversationId": root, "requestId": "atomic",
        "type": "input", "status": "queued",
    });
    let stored = p
        .commit(vec![
            task(&pending),
            submission(&queued),
            create(session(document, "atomic"), 1, json!({"count": 1})),
        ])
        .await;
    let entry_id = p.id().await;
    let running = json!({"state": {"status": "running", "checkpoint": {"phase": "effect"}}});
    let failed = json!({"status": "unanswered", "reason": "failed"});
    let refused = p
        .refused(vec![
            task(&with(&pending, running)),
            submission(&with(&queued, failed)),
            entry(entry_id, root),
            create(session(conflicting, "atomic"), 1, json!({"count": 2})),
        ])
        .await;
    assert_eq!(refused, Refusal::AddressTaken(conflicting));
    same(p.0.task(task_id).await.unwrap(), &pending);
    let query = TaskQuery {
        status: Some(TaskStatus::Pending),
        ..Default::default()
    };
    assert_eq!(
        p.0.scan_tasks(query, 10, None).await.unwrap().items.len(),
        1
    );
    same(
        p.0.submission_by_request(root, "atomic").await.unwrap(),
        &queued,
    );
    assert_eq!(p.0.entry(entry_id).await.unwrap(), None);
    assert_eq!(p.value(conflicting, Point::Current).await, None);
    let at_address = address("atomic", Scope::Session, None);
    assert_eq!(found(&p, &at_address, Point::Current).await, Some(document));
    assert!(
        p.commit(vec![delta(document, 1, json!([["s", ["count"], 3]]))])
            .await
            > stored
    );
}
