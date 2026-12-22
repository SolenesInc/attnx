use indexmap::IndexMap;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::ids::{ConversationId, DocumentId, EntryId, Seq, SubmissionId, TaskId};

fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationRecord {
    pub id: ConversationId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ForkPoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<ConversationOwner>,
}

/// The newest entry of the parent conversation that a fork inherits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForkPoint {
    pub conversation_id: ConversationId,
    pub at: EntryId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationOwner {
    pub conversation_id: ConversationId,
    pub task_id: TaskId,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntryRecord {
    pub id: EntryId,
    pub conversation_id: ConversationId,
    pub kind: String,
    /// What the entry adds to a model's context. An entry without it is for people or bookkeeping.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<Vec<Value>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub data: Option<Value>,
    /// From this entry on, context starts at the entry that `head` names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<EntryId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edits: Option<Vec<ContextEdit>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by_task_id: Option<TaskId>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ContextEdit {
    pub target: EntryId,
    #[serde(flatten)]
    pub action: ContextAction,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "camelCase")]
pub enum ContextAction {
    Omit,
    Replace { messages: Vec<Value> },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionRecord {
    pub id: SubmissionId,
    pub conversation_id: ConversationId,
    /// Two submissions with one request ID in a conversation are the same submission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<SubmissionNotify>,
    #[serde(flatten)]
    pub progress: SubmissionProgress,
}

/// The task that is signalled, under this key, when the submission settles.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionNotify {
    pub task_id: TaskId,
    pub key: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum SubmissionProgress {
    /// A message that starts or steers a run.
    Input(InputProgress),
    /// An entry added without a run.
    Write(WriteProgress),
    /// A run without a message.
    Continue(ContinueProgress),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum InputProgress {
    Queued,
    Placed {
        entry: EntryId,
    },
    Done {
        entry: EntryId,
        answer: EntryId,
    },
    Unanswered {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry: Option<EntryId>,
        #[serde(flatten)]
        why: Unanswered,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum WriteProgress {
    Queued,
    Done { entry: EntryId },
    Unanswered(Unanswered),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum ContinueProgress {
    Placed,
    Done { answer: EntryId },
    Unanswered(Unanswered),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Unanswered {
    pub reason: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub detail: Option<Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SubmissionStatus {
    Queued,
    Placed,
    Done,
    Unanswered,
}

/// How a submission ends.
#[derive(Clone, Debug, PartialEq)]
pub enum Settlement {
    Answered(EntryId),
    Unanswered(Unanswered),
}

impl SubmissionProgress {
    /// The entry of a queued submission joined the conversation.
    pub(crate) fn placed(&self, entry: EntryId) -> Option<Self> {
        match self {
            Self::Input(InputProgress::Queued) => {
                Some(Self::Input(InputProgress::Placed { entry }))
            }
            Self::Write(WriteProgress::Queued) => Some(Self::Write(WriteProgress::Done { entry })),
            _ => None,
        }
    }

    pub(crate) fn settled(&self, settlement: Settlement) -> Option<Self> {
        use Settlement::{Answered, Unanswered};
        match (self, settlement) {
            (Self::Input(InputProgress::Placed { entry }), Answered(answer)) => {
                let entry = *entry;
                Some(Self::Input(InputProgress::Done { entry, answer }))
            }
            (Self::Continue(ContinueProgress::Placed), Answered(answer)) => {
                Some(Self::Continue(ContinueProgress::Done { answer }))
            }
            (Self::Input(InputProgress::Queued), Unanswered(why)) => {
                Some(Self::Input(InputProgress::Unanswered { entry: None, why }))
            }
            (Self::Input(InputProgress::Placed { entry }), Unanswered(why)) => {
                let entry = Some(*entry);
                Some(Self::Input(InputProgress::Unanswered { entry, why }))
            }
            (Self::Write(WriteProgress::Queued), Unanswered(why)) => {
                Some(Self::Write(WriteProgress::Unanswered(why)))
            }
            (Self::Continue(ContinueProgress::Placed), Unanswered(why)) => {
                Some(Self::Continue(ContinueProgress::Unanswered(why)))
            }
            _ => None,
        }
    }
}

impl SubmissionRecord {
    pub fn status(&self) -> SubmissionStatus {
        use SubmissionProgress::{Continue, Input, Write};
        match &self.progress {
            Input(InputProgress::Queued) | Write(WriteProgress::Queued) => SubmissionStatus::Queued,
            Input(InputProgress::Placed { .. }) | Continue(ContinueProgress::Placed) => {
                SubmissionStatus::Placed
            }
            Input(InputProgress::Done { .. })
            | Write(WriteProgress::Done { .. })
            | Continue(ContinueProgress::Done { .. }) => SubmissionStatus::Done,
            Input(InputProgress::Unanswered { .. })
            | Write(WriteProgress::Unanswered(_))
            | Continue(ContinueProgress::Unanswered(_)) => SubmissionStatus::Unanswered,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskRecord {
    pub id: TaskId,
    pub conversation_id: ConversationId,
    pub kind: String,
    /// The version of the definition that wrote `input` and the checkpoint.
    pub version: u32,
    pub input: Value,
    pub state: TaskState,
    /// The task that owns this one. Without it, the conversation owns the task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<TaskId>,
    pub background: bool,
    pub abort_requested: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort_reason: Option<AbortReason>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub abandon_on_restart: bool,
    /// Milliseconds on the host's clock when the task first ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<u64>,
    /// How many times in a row a crash cut the task off without a change to its state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restarts: Option<u32>,
    /// Values that the task computed once and keeps while it lives. The first write wins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memos: Option<IndexMap<String, Value>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AbortReason {
    Restart,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum TaskState {
    Pending {
        checkpoint: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<WakeReason>,
    },
    Running {
        checkpoint: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake: Option<WakeReason>,
    },
    Waiting {
        checkpoint: Value,
        on: Vec<TaskId>,
        policy: JoinPolicy,
    },
    Sleeping {
        checkpoint: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signals: Option<Vec<SignalKey>>,
    },
    /// The outcome is decided, and work below the task is still live.
    Completing {
        outcome: TaskOutcome,
    },
    Terminal {
        outcome: TaskOutcome,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TaskStatus {
    Pending,
    Running,
    Waiting,
    Sleeping,
    Completing,
    Terminal,
}

impl TaskState {
    pub fn status(&self) -> TaskStatus {
        match self {
            TaskState::Pending { .. } => TaskStatus::Pending,
            TaskState::Running { .. } => TaskStatus::Running,
            TaskState::Waiting { .. } => TaskStatus::Waiting,
            TaskState::Sleeping { .. } => TaskStatus::Sleeping,
            TaskState::Completing { .. } => TaskStatus::Completing,
            TaskState::Terminal { .. } => TaskStatus::Terminal,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum JoinPolicy {
    FailFast,
    AllSettled,
    Any,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SignalKey {
    pub signal: String,
    pub key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "camelCase")]
pub enum WakeReason {
    Time,
    Expired,
    Signal(SignalKey),
    Tasks { ended: Vec<TaskId> },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum TaskOutcome {
    Completed {
        result: Value,
    },
    /// The task reported its own failure.
    Failed {
        error: TaskError,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        result: Option<Value>,
    },
    Aborted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(
            default,
            deserialize_with = "present",
            skip_serializing_if = "Option::is_none"
        )]
        result: Option<Value>,
    },
    /// No definition can run the task any more.
    Orphaned {
        reason: String,
    },
    /// The task broke its contract, for example with an error that it did not handle.
    Faulted {
        error: TaskError,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskError {
    pub message: String,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub detail: Option<Value>,
}

/// One life of a document, from its creation to its retirement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DocumentRecord {
    #[serde(flatten)]
    pub document: NewDocument,
    pub created_at: Seq,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_at: Option<Seq>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewDocument {
    pub id: DocumentId,
    pub kind: String,
    /// The member's name in a family of documents. A document that is the only one of its kind has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(flatten)]
    pub lifetime: Lifetime,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "StoredLifetime", into = "StoredLifetime")]
pub enum Lifetime {
    Session,
    Conversation(ConversationId, History),
    Task(TaskId),
}

/// What a conversation's document keeps, and what a fork of the conversation starts it with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "history", content = "fork", rename_all = "camelCase")]
pub enum History {
    Latest(LatestFork),
    Rewindable(RewindableFork),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LatestFork {
    Current,
    Initial,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RewindableFork {
    AsOf,
    Current,
    Initial,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Scope {
    Session,
    Conversation { conversation_id: ConversationId },
    Task { task_id: TaskId },
}

#[derive(Serialize, Deserialize)]
struct StoredLifetime {
    scope: Scope,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    history: Option<History>,
}

impl TryFrom<StoredLifetime> for Lifetime {
    type Error = &'static str;

    fn try_from(stored: StoredLifetime) -> Result<Self, Self::Error> {
        match (stored.scope, stored.history) {
            (Scope::Session, None) => Ok(Lifetime::Session),
            (Scope::Task { task_id }, None) => Ok(Lifetime::Task(task_id)),
            (Scope::Conversation { conversation_id }, Some(history)) => {
                Ok(Lifetime::Conversation(conversation_id, history))
            }
            _ => Err("only a conversation's document has a history"),
        }
    }
}

impl From<Lifetime> for StoredLifetime {
    fn from(lifetime: Lifetime) -> Self {
        StoredLifetime {
            scope: lifetime.scope(),
            history: match lifetime {
                Lifetime::Conversation(_, history) => Some(history),
                Lifetime::Session | Lifetime::Task(_) => None,
            },
        }
    }
}

impl Lifetime {
    pub fn scope(self) -> Scope {
        match self {
            Lifetime::Session => Scope::Session,
            Lifetime::Conversation(conversation_id, _) => Scope::Conversation { conversation_id },
            Lifetime::Task(task_id) => Scope::Task { task_id },
        }
    }

    pub fn keeps_history(self) -> bool {
        matches!(self, Lifetime::Conversation(_, History::Rewindable(_)))
    }
}

/// What finds a document: at most one is current at an address.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DocumentAddress {
    pub kind: String,
    pub scope: Scope,
    pub key: Option<String>,
}

impl NewDocument {
    pub fn address(&self) -> DocumentAddress {
        DocumentAddress {
            kind: self.kind.clone(),
            scope: self.lifetime.scope(),
            key: self.key.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Point {
    Current,
    At(Seq),
}

impl DocumentRecord {
    pub fn alive_at(&self, point: Point) -> bool {
        match point {
            Point::Current => self.retired_at.is_none(),
            Point::At(seq) => {
                self.created_at <= seq && self.retired_at.is_none_or(|retired| seq < retired)
            }
        }
    }
}
