use std::collections::BTreeMap;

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

/// Exit code of `attnx serve` when the SQLite database is corrupt (at open or runtime).
/// A supervisor may set the corrupt database files aside and start fresh.
pub const EXIT_DATABASE_CORRUPT: u8 = 10;

/// Exit code of `attnx serve` when the database was written by a newer schema version.
/// A supervisor must never set a newer-schema database aside.
pub const EXIT_NEWER_SCHEMA: u8 = 11;

/// Exit code of `attnx serve` when storage fails at runtime and ends the session.
/// A supervisor should restart the server.
pub const EXIT_STORAGE_FAILED: u8 = 12;

/// Target of a protocol 2 command, stream frame, or registry entry.
///
/// Serializes as `{"conversation": id}` (symmetric for roots and spawned agents) or
/// `{"program": id}`. Rejects objects with zero or more than one field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Subject {
    Conversation { conversation: ConversationId },
    Program { program: TaskId },
}

impl Subject {
    pub fn conversation(conversation: ConversationId) -> Self {
        Self::Conversation { conversation }
    }

    pub fn program(program: TaskId) -> Self {
        Self::Program { program }
    }

    /// Stable receipt-key prefix for this subject.
    pub(crate) fn receipt_key(&self) -> String {
        match self {
            Subject::Conversation { conversation } => format!("conversation:{conversation}"),
            Subject::Program { program } => format!("program:{program}"),
        }
    }
}

impl Serialize for Subject {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct ConversationWire {
            conversation: ConversationId,
        }
        #[derive(Serialize)]
        struct ProgramWire {
            program: TaskId,
        }
        match *self {
            Subject::Conversation { conversation } => {
                ConversationWire { conversation }.serialize(serializer)
            }
            Subject::Program { program } => ProgramWire { program }.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Subject {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Raw {
            conversation: Option<ConversationId>,
            program: Option<TaskId>,
        }
        let raw = Raw::deserialize(deserializer)?;
        match (raw.conversation, raw.program) {
            (Some(conversation), None) => Ok(Subject::Conversation { conversation }),
            (None, Some(program)) => Ok(Subject::Program { program }),
            _ => Err(serde::de::Error::custom(
                "subject must be exactly one of {\"conversation\": id} or {\"program\": id}",
            )),
        }
    }
}

/// Branch point for `Command::Create { fork }`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForkSpec {
    pub from: ConversationId,
    pub after: EntryId,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn deserialize_key_patch<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<String>::deserialize(deserializer)?;
    Ok(Some(value.filter(|key| !key.is_empty())))
}

/// Live credential update sent on `Command::Hello` or `Command::UpdateConfig`.
///
/// Omitted fields leave the current credential unchanged; `null` or `""` clears a key; a non-empty
/// string sets it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthConfig {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_key_patch"
    )]
    pub openai_api_key: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_key_patch"
    )]
    pub anthropic_api_key: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_key_patch"
    )]
    pub opencode_api_key: Option<Option<String>>,
    /// Re-reads the ChatGPT sign-in file from disk and refreshes offered OpenAI models.
    #[serde(default, skip_serializing_if = "is_false")]
    pub reload_chatgpt: bool,
}

/// Full desired set of MCP servers keyed by server name, in the same JSON shape as `mcpServers`
/// (`ATTNX_MCP_SERVERS`). Unchanged servers keep their live connection; new or changed servers
/// connect asynchronously; removed servers stop cleanly.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpConfig {
    #[serde(default)]
    pub servers: BTreeMap<String, Value>,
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
    /// First command on a connection. Validates `protocol == VERSION`, optionally applies initial
    /// configuration (`auth`, `catalog`, `mcp`), and replies with `Message::Ready`.
    Hello {
        protocol: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth: Option<AuthConfig>,
        /// Either `"reload"` (reload from `$XDG_CACHE_HOME/attnx/catalog.json`) or a `Catalog` JSON
        /// object.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catalog: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mcp: Option<McpConfig>,
    },
    /// Creates a new independent root conversation (fresh or forked at `fork`), applies `setup`
    /// and optional durable `actor`, and records an idempotent session receipt under `request`.
    /// Never stops other conversations.
    Create {
        request: String,
        setup: Setup,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        actor: Option<MainActor>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fork: Option<ForkSpec>,
    },
    /// Subscribes this connection to a conversation's stream (replaying committed entries after
    /// `after`, then live updates). Optionally updates `setup` and/or `actor` (omitting `actor`
    /// preserves any stored actor identity).
    Follow {
        conversation: ConversationId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<EntryId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        setup: Option<Setup>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        actor: Option<MainActor>,
    },
    /// Subscribes this connection to a code-mode program's stream (replaying committed entries
    /// after `after`, then live updates).
    FollowProgram {
        program: TaskId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<EntryId>,
    },
    /// Detaches this connection's stream subscription for `subject` without stopping or archiving
    /// any work.
    Leave { subject: Subject },
    /// Subscribes this connection to the profile-wide `Message::Registry` stream (an immediate
    /// `full: true` snapshot followed by incremental deltas across all roots, agents, and
    /// programs).
    SubscribeProfile,
    /// Binds or refuses a spawned agent waiting for host session identity (`phase: "binding"`).
    ///
    /// Pass either a non-empty `session` (with optional `anchor`) or a non-empty `refusal`, never
    /// both. `request` must match `Work.bindRequest` from `Message::Registry`.
    Bind {
        conversation: ConversationId,
        request: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        anchor: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refusal: Option<String>,
    },
    /// Target-addressed command for any conversation (root or spawned agent) or program.
    ///
    /// Every mutating operation commits its effect and `Message::Receipt` atomically under
    /// `(subject, request)`. Replaying the same `(subject, request)` with the same operation
    /// returns the stored receipt without repeating the effect.
    Work {
        subject: Subject,
        request: String,
        #[serde(flatten)]
        op: Operation,
    },
    /// Updates credentials, model catalog, and/or MCP servers live without interrupting any active
    /// turn. Replies with `Message::ConfigUpdated`.
    UpdateConfig {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth: Option<AuthConfig>,
        /// Either `"reload"` or a `Catalog` JSON object.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catalog: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mcp: Option<McpConfig>,
    },
    /// Marks closed conversations `prunable`, retries previously deferred conversations, deletes
    /// every idle leafless one (cascading upward), prunes aged receipts, and reclaims disk space.
    /// Replies with `Message::Pruned`.
    Prune {
        #[serde(default)]
        conversations: Vec<ConversationId>,
    },
    /// Health probe answered on the `Session` event loop with `Message::Pong`.
    Ping { id: String },
}

/// Flattened operation inside `Command::Work`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum Operation {
    /// Sends a message to an active conversation (root or bound agent).
    Submit {
        content: Vec<Part>,
        #[serde(default)]
        mode: Mode,
    },
    /// Takes back a queued message or compaction request on a conversation by its original
    /// `request` ID.
    Withdraw { original_request: String },
    /// Replaces a conversation's setup starting from its next model call (or next turn for a
    /// spawned agent).
    Configure { setup: Setup },
    /// Requests manual compaction of an active conversation.
    Compact {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        instructions: Option<String>,
    },
    /// Asks the model a question beside an active conversation without storing it or running tools.
    AskBeside { question: String },
    /// Starts a new run without a new message on an active idle conversation (for example, after a
    /// failed run).
    Continue,
    /// Allows or refuses a waiting tool call (`status: "asking"`) owned by `subject`.
    /// `call` and `task` come from `HoldRef` in `Message::Registry` (`call` is `"{generation}/{call}"`).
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
    /// Archives any conversation (root or spawned agent), stopping only its active turn and
    /// withdrawing its queued work while leaving children and background programs running.
    Archive,
    /// Restores an archived conversation (root or spawned agent), optionally assigning a new free
    /// name for a spawned agent.
    Restore {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    /// Previews the exact live programs, agent turns, and additional senders affected by stopping
    /// `subject`. Set `scope: "family"` (only on a root conversation) to preview stopping the
    /// whole tree.
    PreviewStop {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<PreviewScope>,
    },
    /// Atomically verifies `expected` live runs, stops `subject` (or the whole tree when
    /// `scope: "family"` on a root), and stops the confirmed agent operations in `selected` from a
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
    /// None takes the first one of the models in `Message::Ready`.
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
    /// The withheld tools of MCP servers that this conversation gets, by the names that the model
    /// knows them by. An agent that it starts does not get them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_tools: Vec<String>,
}

/// One live or registered work item in `Message::Registry`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Work {
    pub subject: Subject,
    /// Root conversation of this item's tree.
    pub root: ConversationId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    /// Parent conversation (self for roots, spawning parent for agents, owning conversation for
    /// programs).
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
    /// Latest durable conversation-owned entry ID committed on this conversation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_entry: Option<EntryId>,
}

/// A chat in `Message::Registry` whose state cannot be read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Unreadable {
    pub subject: Subject,
    pub why: String,
}

/// Immutable origin link of a spawned agent or program.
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

/// Coarse lifecycle phase of a `Work` item in `Message::Registry`.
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
    /// Generation-qualified item ID (`"{generation}/{call}"`) matching `Frame::Item.id` and
    /// `Operation::Decide.call`.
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
    /// An MCP server failed to connect or has an unusable tool name.
    Problem { server: String, why: String },
    /// An MCP server connected (or refreshed after reconnect) with these exposed tool names.
    McpReady { server: String, tools: Vec<String> },
    /// Reply to `Command::Hello`.
    Ready { protocol: u32, models: Vec<Offer> },
    /// Reply to `Command::Create`.
    Created {
        request: String,
        conversation: ConversationId,
    },
    /// Reply to `Command::UpdateConfig` once applied (MCP server connects proceed asynchronously).
    ConfigUpdated { models: Vec<Offer> },
    /// Reply to `Command::Prune`.
    Pruned {
        deleted: Vec<ConversationId>,
        deferred: Vec<ConversationId>,
        pruned_receipts: usize,
    },
    /// Reply to `Command::Ping`, emitted by the `Session` event loop.
    Pong { id: String },
    /// The session does not hold the conversation, program, or position named in `Follow`,
    /// `FollowProgram`, or `Create { fork }`. `FollowEnded` follows, or `Refused` for `Create`; the
    /// connection stays open.
    Lost {
        conversation: ConversationId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<EntryId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subject: Option<Subject>,
    },
    /// Profile-wide registry snapshot (`full: true`) or incremental delta (`full: false`).
    Registry {
        revision: u64,
        full: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        changed: Vec<Work>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        removed: Vec<Subject>,
        /// Chats whose state cannot be read, each until it is in `changed` or `removed`.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        unreadable: Vec<Unreadable>,
    },
    /// This connection does not follow `subject` (any more): `Follow` or `FollowProgram` failed, or
    /// the stream could not go on. The subject's work is not affected, and it can be followed again.
    FollowEnded { subject: Subject, why: String },
    /// Confirms that `Command::Bind` applied (or idempotently matched an earlier bind or refusal).
    Bound {
        conversation: ConversationId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<String>,
        request: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refusal: Option<String>,
    },
    /// One per-subject stream frame for a followed conversation or program.
    Stream { subject: Subject, frame: Frame },
    /// Result of one `Command::Work`, or a rejection of `Command::Bind`. For mutating commands,
    /// the receipt is stored atomically with the effect.
    Receipt {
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
    /// Command-level or connection-level refusal. A failed `Hello` ends the connection; other
    /// refusals leave it open.
    Refused {
        why: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request: Option<String>,
    },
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
