use attnx_agent::{
    AttemptUsage, CompactionEnd, CompactionReason, ConfirmedAgentStop, Decision, MainActor, Mode,
    ModelRef, Offer, RunReport, Skill, SlotStatus,
};
use attnx_kernel::{ConversationId, EntryId, InputProgress, TaskId};
use attnx_models::{Part, Usage};
use attnx_telemetry::{Event, ToolCallEnd};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

/// Goes up when a client or a server of the version before would misread a message. A new kind of
/// message or a new field is no such change, because both sides ignore what they do not know.
pub const VERSION: u32 = 2;

/// Target of a protocol 2 command, stream frame, or family entry.
///
/// Serializes as `{"main": true}`, `{"agent": id}`, or `{"program": id}`. Rejects
/// `{"main": false}` and objects with zero or more than one field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Subject {
    Main,
    Agent { agent: ConversationId },
    Program { program: TaskId },
}

impl Subject {
    pub fn agent(agent: ConversationId) -> Self {
        Self::Agent { agent }
    }

    pub fn program(program: TaskId) -> Self {
        Self::Program { program }
    }

    /// Stable receipt-key prefix for this subject.
    pub(crate) fn receipt_key(&self) -> String {
        match self {
            Subject::Main => "main".into(),
            Subject::Agent { agent } => format!("agent:{agent}"),
            Subject::Program { program } => format!("program:{program}"),
        }
    }
}

impl Serialize for Subject {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct MainWire {
            main: bool,
        }
        #[derive(Serialize)]
        struct AgentWire {
            agent: ConversationId,
        }
        #[derive(Serialize)]
        struct ProgramWire {
            program: TaskId,
        }
        match *self {
            Subject::Main => MainWire { main: true }.serialize(serializer),
            Subject::Agent { agent } => AgentWire { agent }.serialize(serializer),
            Subject::Program { program } => ProgramWire { program }.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Subject {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Raw {
            main: Option<bool>,
            agent: Option<ConversationId>,
            program: Option<TaskId>,
        }
        let raw = Raw::deserialize(deserializer)?;
        match (raw.main, raw.agent, raw.program) {
            (Some(true), None, None) => Ok(Subject::Main),
            (Some(false), None, None) => Err(serde::de::Error::custom(
                "subject.main must be true (use {\"main\": true} to target main)",
            )),
            (None, Some(agent), None) => Ok(Subject::Agent { agent }),
            (None, None, Some(program)) => Ok(Subject::Program { program }),
            _ => Err(serde::de::Error::custom(
                "subject must be exactly one of {\"main\": true}, {\"agent\": id}, or {\"program\": id}",
            )),
        }
    }
}

/// Last committed entry position stored by the client for a non-main subject.
/// Omit `after` (or pass `null`) to replay that subject from its start.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Cursor {
    pub subject: Subject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<EntryId>,
}

/// Scope for `Operation::PreviewStop` and `Operation::StopGroup`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PreviewScope {
    Turn,
    Family,
}

/// Expected live operation verified before `Operation::StopGroup` mutates state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExpectedStop {
    pub subject: Subject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<TaskId>,
}

/// What a client sends in protocol 2.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Command {
    /// The first message on a connection. Checks `protocol`, `conversation`, `after`, and every
    /// cursor in `resumeWork` before changing the session, stopping other root families, or
    /// starting tasks.
    Open {
        protocol: u32,
        /// Last `Position.after` stored by the client for `main`. Omit to replay `main` from its
        /// start.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<EntryId>,
        /// Root conversation ID from an earlier `Message::Opened`. Omit to open the initial root
        /// (`1`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        conversation: Option<ConversationId>,
        /// Starts a new root conversation forked at `after`. Requires `after` and an empty
        /// `resumeWork`.
        #[serde(default)]
        fork: bool,
        setup: Setup,
        /// External host identity (`session` and optional `anchor`) for `main`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        main_actor: Option<MainActor>,
        /// Stored `Position.after` cursors for subagents and programs under the opened root.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        resume_work: Vec<Cursor>,
    },
    /// Binds or refuses a spawned subagent waiting for host session identity (`phase: "binding"`).
    ///
    /// Pass either a non-empty `session` (with optional `anchor`) or a non-empty `refusal`, never
    /// both. `request` must match `Work.bindRequest` from `Message::Family`.
    Bind {
        root: ConversationId,
        agent: ConversationId,
        request: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        anchor: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refusal: Option<String>,
    },
    /// Target-addressed command for `main`, a subagent, or a program.
    ///
    /// Every mutating operation commits its effect and `Message::Receipt` atomically under
    /// `(root, subject, request)`. Replaying the same `(root, subject, request)` with the same
    /// operation returns the stored receipt without repeating the effect. Reusing `request` for a
    /// different operation is rejected.
    Work {
        root: ConversationId,
        subject: Subject,
        request: String,
        #[serde(flatten)]
        op: Operation,
    },
}

/// Flattened operation inside `Command::Work`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum Operation {
    /// Sends a message to `main` or a bound, active subagent.
    Submit {
        content: Vec<Part>,
        #[serde(default)]
        mode: Mode,
    },
    /// Takes back a queued message or compaction request on `main` or a subagent by its original
    /// `request` ID.
    Withdraw { original_request: String },
    /// Replaces a conversation's setup starting from its next model call (or next turn for a
    /// subagent).
    Configure { setup: Setup },
    /// Requests manual compaction of `main` or a bound, active subagent.
    Compact {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        instructions: Option<String>,
    },
    /// Asks the model a question beside `main` or a bound, active subagent without storing it or
    /// running tools.
    AskBeside { question: String },
    /// Starts a new run without a new message on `main` or a bound, active subagent when it is
    /// idle (for example, after a failed run).
    Continue,
    /// Allows or refuses a waiting tool call (`status: "asking"`) owned by `subject`.
    /// `call` and `task` come from `HoldRef` in `Message::Family` (`call` is `"{generation}/{call}"`).
    Decide {
        call: String,
        task: TaskId,
        #[serde(flatten)]
        decision: Decision,
    },
    /// Stops a conversation's active turn (and its foreground programs, withdrawing queued work)
    /// or stops a single program. When `expectedRun` is set, rejects if the live run or program ID
    /// no longer matches.
    Stop {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_run: Option<TaskId>,
    },
    /// Moves a foreground program (`Subject::Program`) into the background.
    Move,
    /// Archives a subagent (`Subject::Agent`), stopping its active turn, withdrawing queued work,
    /// and freeing its name.
    Archive,
    /// Restores an archived subagent (`Subject::Agent`), optionally assigning a new free name.
    Restore {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    /// Previews the exact live programs, subagent turns, and additional senders affected by
    /// stopping `subject`. Set `scope: "family"` (only on `main`) to preview stopping the whole
    /// root family.
    PreviewStop {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<PreviewScope>,
    },
    /// Atomically verifies `expected` live runs, stops `subject` (or the whole family when
    /// `scope: "family"` on `main`), and stops the confirmed agent operations in `selected` from a
    /// fresh `previewStop`. Returns any withdrawn queued messages in `Receipt.value.withdrawn`.
    StopGroup {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<PreviewScope>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        expected: Vec<ExpectedStop>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        selected: Vec<ConfirmedAgentStop>,
    },
}

/// How a conversation works. A new setup replaces all of the one before.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Setup {
    /// Where the tools work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// None takes the first one of the models in `Message::Opened`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelRef>,
    /// How hard the model thinks, in the words of its provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    /// What the client tells the model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// The tools that run without a decision. A call of any other one waits for `Operation::Decide`.
    /// `*` stands for every tool.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub free_tools: Vec<String>,
}

/// One live or registered work item in `Message::Family`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Work {
    pub subject: Subject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    pub owner: ConversationId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<WorkOrigin>,
    pub title: String,
    pub phase: WorkPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<TaskId>,
    #[serde(default)]
    pub archived: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub holds: Vec<HoldRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Present when `phase` is `WorkPhase::Binding`. Pass this exact token as
    /// `Command::Bind.request`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind_request: Option<String>,
}

/// Immutable origin link of a subagent or program.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkOrigin {
    pub generation: TaskId,
    /// Raw model tool-call ID (unqualified; combine with `generation` as `"{generation}/{call}"`
    /// to match `Frame::Item.id`).
    pub call: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<TaskId>,
}

/// Coarse lifecycle phase of a `Work` item in the family index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WorkPhase {
    Idle,
    Binding,
    Refused,
    Working,
    Asking,
    Failed,
    Archived,
    Foreground,
    Background,
}

/// Reference to an active approval hold (`SlotStatus::Asking`) on a subject.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HoldRef {
    /// Generation-qualified item ID (`"{generation}/{call}"`) matching `Frame::Item.id` and `Operation::Decide.call`.
    pub call: String,
    pub task: TaskId,
}

/// What a client gets in protocol 2.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Message {
    /// The agent lacks something, because an MCP server does not work as it should. These come before
    /// `Opened`.
    Problem { server: String, why: String },
    /// The session does not hold the conversation or position named in `Open`. `Refused` follows,
    /// and attnx ends without mutating the session.
    Lost {
        conversation: ConversationId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<EntryId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subject: Option<Subject>,
    },
    /// The answer to `Command::Open`.
    Opened {
        protocol: u32,
        conversation: ConversationId,
        models: Vec<Offer>,
    },
    /// Consistent family index snapshot (`full: true`) or incremental delta (`full: false`).
    Family {
        root: ConversationId,
        revision: u64,
        full: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        changed: Vec<Work>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        removed: Vec<Subject>,
    },
    /// Confirms that `Command::Bind` applied (or idempotently matched an earlier bind or refusal).
    Bound {
        root: ConversationId,
        agent: ConversationId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<String>,
        request: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refusal: Option<String>,
    },
    /// One per-subject stream frame for `main`, a subagent, or a program.
    Stream {
        root: ConversationId,
        subject: Subject,
        frame: Frame,
    },
    /// Result of one `Command::Work`, or a rejection of `Command::Bind`. For mutating commands,
    /// the receipt is stored atomically with the effect.
    Receipt {
        root: ConversationId,
        subject: Subject,
        request: String,
        accepted: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<Value>,
    },
    /// Diagnostic telemetry event. Holds no conversation text.
    Event { event: Event },
    /// Connection-level refusal (failed `Open`, malformed JSON line, or a second `Open`). A
    /// failed `Open` ends the connection. Other refusals leave it open.
    Refused { why: String },
}

/// One frame inside `Message::Stream`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Frame {
    /// The skills that the user can name, as in `/name`, scoped to this conversation.
    Skills { skills: Vec<Skill> },
    /// An item as it is now, new or changed.
    Item { id: String, item: Item },
    /// The text of an item goes on. A client whose text is longer than `at` replaces the rest.
    Text {
        id: String,
        /// The length in UTF-8 bytes of the text before when it goes on, and 0 when it starts again.
        at: usize,
        text: String,
    },
    /// How many texts and thoughts an answer has so far.
    Answer { answer: TaskId, texts: usize },
    /// The client has everything up to here for this subject, and can reopen after it.
    Position { after: EntryId },
    /// What happens now on this subject.
    Status {
        working: bool,
        /// The model's service failed, and is asked again at this time.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry: Option<Retry>,
    },
    /// The calls that go on in the background of this conversation, by the IDs of their items.
    Background { calls: Vec<String> },
    /// What became of a message that the client sent to this conversation.
    Submission {
        request: String,
        #[serde(flatten)]
        progress: InputProgress,
    },
    /// Durable usage and billing for one settled model call attempt, keyed by committed `id`.
    UsageRecord {
        id: EntryId,
        #[serde(flatten)]
        usage: AttemptUsage,
    },
    /// What became of an ephemeral `askBeside` question on this conversation.
    Beside {
        request: String,
        #[serde(flatten)]
        end: BesideEnd,
        /// What it used in all, also when it failed. No run counts it.
        usage: Usage,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum BesideEnd {
    Answered { text: String },
    Failed { why: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Retry {
    /// In milliseconds since 1970.
    pub at: u64,
    pub error: String,
}

/// A piece of a conversation or program stream, in the order in which a person reads it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Item {
    /// The model has got a message.
    User {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request: Option<String>,
        text: String,
        /// How many images came with it.
        images: usize,
    },
    /// What the model says.
    Text { text: String },
    /// What the model thinks before it says or does something.
    Thinking { text: String },
    Call {
        /// The ID of the item of the call that made this one, as a program does. None when the model
        /// made it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        by: Option<String>,
        tool: String,
        arguments: Map<String, Value>,
        status: SlotStatus,
        /// How the call ended, once its status is `done`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end: Option<ToolCallEnd>,
        /// What the model sees of the result. While the tool runs, the end of what it has put out.
        text: String,
        /// How many images the result has.
        images: usize,
        /// What the tool reports to programs, such as the `patch` of an edit.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
    },
    /// The model has heard that a call ended in the background.
    Background {
        /// The ID of the call's item.
        call: String,
        end: ToolCallEnd,
        text: String,
    },
    /// The model sees a summary in the place of the older part of the conversation. That part stays
    /// for people.
    Compaction {
        reason: CompactionReason,
        /// None while the model writes the summary.
        #[serde(flatten)]
        end: Option<CompactionEnd>,
    },
    /// The run is over.
    End(RunReport),
}

impl Item {
    pub(crate) fn text(&mut self) -> Option<&mut String> {
        match self {
            Item::User { text, .. }
            | Item::Background { text, .. }
            | Item::Text { text }
            | Item::Thinking { text }
            | Item::Call { text, .. } => Some(text),
            Item::Compaction { .. } | Item::End(_) => None,
        }
    }
}
