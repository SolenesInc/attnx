use attnx_kernel::{
    Base, Batch, Content, ConversationId, DocumentId, EntryId, Point, ROOT_CONVERSATION, RawId,
    Refusal, Seq, Storage, StorageError, StoredDocument, TaskId, Write,
};
use serde_json::{Value, json};

pub struct Probe<'a>(pub &'a dyn Storage);

impl Probe<'_> {
    pub async fn root(&self) -> ConversationId {
        self.commit(vec![conversation(json!({"id": ROOT_CONVERSATION}))])
            .await;
        ROOT_CONVERSATION
    }

    pub async fn id<T: From<RawId>>(&self) -> T {
        self.0.mint_id().await.unwrap().into()
    }

    pub async fn ids<T: From<RawId>, const N: usize>(&self) -> [T; N] {
        let mut ids = Vec::with_capacity(N);
        for _ in 0..N {
            ids.push(self.id().await);
        }
        ids.try_into().unwrap_or_else(|_| unreachable!())
    }

    pub async fn commit(&self, batch: Batch) -> Seq {
        let stored = self.0.commit(&[batch]).await.unwrap();
        assert_eq!(stored.refused, None);
        assert_eq!(stored.seqs.len(), 1);
        stored.seqs[0]
    }

    pub async fn refused(&self, batch: Batch) -> Refusal {
        let stored = self.0.commit(&[batch]).await.unwrap();
        assert_eq!(stored.seqs, []);
        stored.refused.expect("the batch is refused")
    }

    pub async fn value(&self, id: DocumentId, at: Point) -> Option<Value> {
        self.stored(id, at).await.map(|stored| stored.value)
    }

    pub async fn stored(&self, id: DocumentId, at: Point) -> Option<StoredDocument> {
        self.0.document(id, at).await.unwrap()
    }
}

pub fn conversation(record: Value) -> Write {
    Write::Conversation(serde_json::from_value(record).unwrap())
}

pub fn entry(id: EntryId, conversation: ConversationId) -> Write {
    entry_of(json!({"id": id, "conversationId": conversation, "kind": "message"}))
}

pub fn entry_of(record: Value) -> Write {
    Write::Entry(serde_json::from_value(record).unwrap())
}

pub fn task(record: &Value) -> Write {
    Write::Task(Box::new(serde_json::from_value(record.clone()).unwrap()))
}

pub fn submission(record: &Value) -> Write {
    Write::Submission(serde_json::from_value(record.clone()).unwrap())
}

pub fn pending_task(id: TaskId, conversation: ConversationId) -> Value {
    json!({
        "id": id,
        "conversationId": conversation,
        "kind": "test.task",
        "version": 1,
        "input": {"value": id},
        "state": {"status": "pending", "checkpoint": {"phase": "ready"}},
        "background": false,
        "abortRequested": false,
    })
}

pub fn with(record: &Value, changes: Value) -> Value {
    let mut record = record.clone();
    let fields = record.as_object_mut().unwrap();
    for (key, value) in changes.as_object().unwrap() {
        fields.insert(key.clone(), value.clone());
    }
    record
}

pub fn create(document: Value, version: u32, value: Value) -> Write {
    Write::CreateDocument(
        serde_json::from_value(document).unwrap(),
        Base { version, value },
    )
}

pub fn copy(document: Value, source: DocumentId, at: Point) -> Write {
    Write::CopyDocument {
        document: serde_json::from_value(document).unwrap(),
        source,
        at,
    }
}

pub fn base(id: DocumentId, version: u32, value: Value) -> Write {
    Write::ChangeDocument(id, Content::Base(Base { version, value }))
}

pub fn delta(id: DocumentId, version: u32, ops: Value) -> Write {
    let ops = serde_json::from_value(ops).unwrap();
    Write::ChangeDocument(id, Content::Delta { version, ops })
}

/// A record equals the JSON that it was stored as, with nothing added or lost.
#[track_caller]
pub fn same(record: Option<impl serde::Serialize>, expected: &Value) {
    assert_eq!(record.map(|record| json!(record)).as_ref(), Some(expected));
}

#[track_caller]
pub fn request_error<T: std::fmt::Debug>(result: Result<T, StorageError>, expected: &str) {
    match result {
        Err(StorageError::Request(message)) if message.contains(expected) => {}
        other => panic!("expected a request error with {expected:?}, got {other:?}"),
    }
}
