use attnx_agent::{
    CompactionEnd, CompactionReason, Decision, Mode, ModelRef, Offer, RunReport, Skill, SlotStatus,
};
use attnx_kernel::{ConversationId, EntryId, InputProgress, TaskId};
use attnx_models::{Part, Usage};
use attnx_telemetry::{Event, ToolCallEnd};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Goes up when a client or a server of the version before would misread a message. A new kind of
/// message or a new field is no such change, because both sides ignore what they do not know.
pub const VERSION: u32 = 1;

/// What a client sends.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Command {
    /// The first message. Work that the last process left in the conversation goes on after it, and
    /// work in the session's other conversations stops.
    Open {
        protocol: u32,
        /// The last position that the client has stored. None shows the conversation from its start.
        after: Option<EntryId>,
        /// The one from `Message::Opened`. None is the conversation that every session starts with.
        conversation: Option<ConversationId>,
        /// Opens a new conversation, in the same session, that goes on from `after` and knows
        /// nothing of what came later. The other one stays as it is, and can be opened again.
        #[serde(default)]
        fork: bool,
        setup: Setup,
    },
    /// Changes how the conversation works, from the next model call on.
    Configure { setup: Setup },
    /// Sends a message to the model. Two with one request ID are the same message, so a client that
    /// does not know whether one arrived sends it again. Each gets a `Message::Submission`.
    Submit {
        request: String,
        content: Vec<Part>,
        #[serde(default)]
        mode: Mode,
    },
    /// Has a summary written that takes the place of the older part of the conversation, once the run
    /// and the messages before it are done. It has a request ID as a message has.
    Compact {
        request: String,
        /// What the summary should pay attention to.
        instructions: Option<String>,
    },
    /// Asks the model something that stays out of the conversation: no other answer knows of it, and
    /// nothing of it is stored. No tool runs for it. `Message::Beside` answers it, unless attnx ends
    /// first.
    AskBeside { request: String, question: String },
    /// Takes back a message that still waits.
    Withdraw { request: String },
    /// Decides whether a call runs whose status is `asking`. Only the first decision counts, and
    /// another one is refused.
    Decide {
        /// The ID of the call's item.
        call: String,
        #[serde(flatten)]
        decision: Decision,
    },
    /// Stops the run, and takes back the messages that wait.
    Stop,
    /// Starts a run without a new message, after one that failed. The first message that waits
    /// joins it.
    Continue,
}

/// How a conversation works. A new setup replaces all of the one before.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Setup {
    /// Where the tools work.
    pub cwd: Option<String>,
    /// None takes the first one of the models in `Message::Opened`.
    pub model: Option<ModelRef>,
    /// How hard the model thinks, in the words of its provider.
    pub effort: Option<String>,
    /// What the client tells the model.
    pub instructions: Option<String>,
    /// The tools that run without a decision. A call of any other one waits for `Command::Decide`.
    /// `*` stands for every tool.
    #[serde(default)]
    pub free_tools: Vec<String>,
}

/// What a client gets.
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
    /// The session does not hold the conversation, or the position in it, that the client opens, so it
    /// is not the one that the client knows. `Refused` follows, and attnx ends.
    Lost {
        /// An older attnx does not say it, and has looked in the first conversation whatever the
        /// client named.
        conversation: ConversationId,
        #[serde(skip_serializing_if = "Option::is_none")]
        after: Option<EntryId>,
    },
    /// The answer to `Command::Open`.
    Opened {
        protocol: u32,
        /// What to open next time. An older attnx does not say it: it knows neither `Open::fork` nor
        /// `Command::AskBeside`, and has opened the first conversation whatever the client named.
        conversation: ConversationId,
        models: Vec<Offer>,
    },
    /// The skills that the user can name, as in `/name`. It comes after `Opened`, and again when
    /// the list changes.
    Skills { skills: Vec<Skill> },
    /// An item as it is now, new or changed. Its ID starts with a number, which is higher than that of
    /// every item of an earlier run.
    Item { id: String, item: Item },
    /// The text of an item goes on. A client whose text is longer than `at` replaces the rest.
    Text {
        id: String,
        /// The length in UTF-8 bytes of the text before when it goes on, and 0 when it starts again.
        at: usize,
        text: String,
    },
    /// How many texts and thoughts an answer has so far. They are the items `{answer}.0`,
    /// `{answer}.1` and so on. Items of the answer after these are gone: they come from an attempt
    /// that failed or was cut off, and another has taken its place.
    Answer { answer: TaskId, texts: usize },
    /// The client has everything up to here, and can open the conversation after it. The last one
    /// before a message of the user is where a fork leaves that message out.
    Position { after: EntryId },
    /// What happens now.
    Status {
        working: bool,
        /// The model's service failed, and is asked again at this time.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry: Option<Retry>,
    },
    /// The calls that go on in the background, by the IDs of their items. It comes when that changes.
    Background { calls: Vec<String> },
    /// What became of a message that the client sent.
    Submission {
        request: String,
        #[serde(flatten)]
        progress: InputProgress,
    },
    /// What became of a question beside the conversation.
    Beside {
        request: String,
        #[serde(flatten)]
        end: BesideEnd,
        /// What it used in all, also when it failed. No run counts it.
        usage: Usage,
    },
    /// What a program can count. It holds no text of the conversation.
    Event { event: Event },
    /// A command that has no effect, and why.
    Refused { why: String },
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

/// A piece of a conversation, in the order in which a person reads it.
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
        /// made it. The calls of one maker come in any order. The number at the end of the ID says
        /// which of them this is.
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
