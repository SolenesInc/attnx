//! What an agent keeps beside the entries of a conversation.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use attnx_kernel::delta::Op;
use attnx_kernel::{
    ConversationId, Document, EntryId, EntryRecord, History, LatestFork, Place, RewindableFork,
    Signal, SubmissionId, TaskId,
};
use attnx_models::{AssistantMessage, Billing, Part, Usage};
use attnx_telemetry::{ModelCallEnd, RunEnd, ToolCallEnd};
use indexmap::IndexMap;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::tail::Tail;

/// After how many stored changes a document is stored whole again. The live document changes once a
/// second while work runs, so it never replays more than about a minute of changes.
const CHANGES: usize = 60;

/// Maximum serialized UTF-8 bytes of one kept value. pi-durable draws the line here too.
pub const MAX_STORE_VALUE_BYTES: usize = 256 * 1024;
/// Maximum serialized UTF-8 bytes across all kept values in a conversation. pi-durable draws the
/// line here too.
pub const MAX_STORE_BYTES: usize = 1024 * 1024;
/// Maximum serialized UTF-8 bytes of one current value included directly in a store conflict note.
const CONFLICT_VALUE_BUDGET: usize = 4 * 1024;
/// Maximum total serialized UTF-8 bytes of current values across all keys in one conflict payload.
const CONFLICT_TOTAL_BUDGET: usize = 16 * 1024;

/// Preserves an explicit `"current": null` as `Some(Value::Null)` instead of `None`.
fn some_value<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

/// One conflicting key reported when a program's atomic store save is rejected.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoreConflict {
    pub key: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "some_value"
    )]
    pub current: Option<Value>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub missing: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub too_large: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

/// Values kept across tool calls in a conversation. A fork starts with the values as of its entry.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Store {
    #[serde(default)]
    pub values: BTreeMap<String, Value>,
}

impl Store {
    pub(crate) fn value_bytes(value: &Value) -> usize {
        serde_json::to_string(value)
            .expect("serde_json::Value serializes to JSON")
            .len()
    }

    /// Checks whether any updated or deleted key changed since `expected` to a value different from
    /// both `expected` and the proposed value. JSON `null` differs from absence (`None`).
    pub(crate) fn conflicts(
        current_values: &BTreeMap<String, Value>,
        expected: &BTreeMap<String, Option<Value>>,
        updates: &BTreeMap<String, Option<Value>>,
    ) -> Vec<StoreConflict> {
        let mut out = Vec::new();
        let mut budget_used = 0usize;
        for (key, want) in updates {
            let live = current_values.get(key);
            let base = expected.get(key).and_then(Option::as_ref);
            if live != base && live != want.as_ref() {
                match live {
                    None => out.push(StoreConflict {
                        key: key.clone(),
                        current: None,
                        missing: true,
                        too_large: false,
                        bytes: None,
                        hint: None,
                    }),
                    Some(value) => {
                        let bytes = Self::value_bytes(value);
                        if bytes <= CONFLICT_VALUE_BUDGET
                            && budget_used.saturating_add(bytes) <= CONFLICT_TOTAL_BUDGET
                        {
                            budget_used += bytes;
                            out.push(StoreConflict {
                                key: key.clone(),
                                current: Some(value.clone()),
                                missing: false,
                                too_large: false,
                                bytes: None,
                                hint: None,
                            });
                        } else {
                            out.push(StoreConflict {
                                key: key.clone(),
                                current: None,
                                missing: false,
                                too_large: true,
                                bytes: Some(bytes),
                                hint: Some(format!(
                                    "Value omitted for size. Call load({key:?}) in a fresh program to read it."
                                )),
                            });
                        }
                    }
                }
            }
        }
        out
    }

    fn entry_bytes(key: &str, value: &Value) -> usize {
        key.len() + Self::value_bytes(value)
    }

    fn total_bytes(&self) -> usize {
        self.values
            .iter()
            .map(|(key, value)| Self::entry_bytes(key, value))
            .sum()
    }

    /// Applies per-key insertions and deletions atomically, leaving `self` unchanged on error.
    pub fn apply(&mut self, updates: BTreeMap<String, Option<Value>>) -> Result<(), String> {
        let mut added = 0usize;
        let mut removed = 0usize;
        for (key, value) in &updates {
            if let Some(old) = self.values.get(key) {
                removed += Self::entry_bytes(key, old);
            }
            if let Some(value) = value {
                if key.is_empty() {
                    return Err("Stored key cannot be empty.".into());
                }
                let bytes = Self::value_bytes(value);
                if bytes > MAX_STORE_VALUE_BYTES {
                    return Err(format!(
                        "Stored value for {key:?} is {bytes} bytes, over the {} KiB limit.",
                        MAX_STORE_VALUE_BYTES / 1024
                    ));
                }
                added += key.len() + bytes;
            }
        }
        let total = self.total_bytes() - removed + added;
        if total > MAX_STORE_BYTES {
            return Err(format!(
                "The store would hold {total} bytes, over the {} KiB limit.",
                MAX_STORE_BYTES / 1024
            ));
        }
        for (key, value) in updates {
            match value {
                Some(value) => {
                    self.values.insert(key, value);
                }
                None => {
                    self.values.remove(&key);
                }
            }
        }
        Ok(())
    }
}

impl Document for Store {
    const KIND: &'static str = "store";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Rewindable(RewindableFork::AsOf))
    }

    fn checkpoint(&self, _: &[Op], changes_since_whole: usize) -> bool {
        self.values.is_empty() || changes_since_whole >= CHANGES
    }
}

/// How a conversation works. A fork starts with the settings that its parent had at that entry.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelRef>,
    /// How hard the model thinks, in the words of its provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    /// Where the tools work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// The tools that run without a person's word. None means that every tool does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free_tools: Option<Vec<String>>,
    /// The withheld tools (`Tool::is_withheld`) that this conversation has. An agent that it starts
    /// does not get them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_tools: Vec<String>,
    /// What the model is told beside the host's sections. It can change at any time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// Names the conversation to the provider's cache. Forks share it, because they start with the
    /// same messages.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) cache_key: String,
}

/// Written `provider/model`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelRef {
    pub provider: String,
    pub model: String,
}

impl fmt::Display for ModelRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.provider, self.model)
    }
}

impl FromStr for ModelRef {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text.split_once('/') {
            Some((provider, model)) if !provider.is_empty() && !model.is_empty() => Ok(ModelRef {
                provider: provider.into(),
                model: model.into(),
            }),
            _ => Err(format!("{text:?} is not of the form provider/model")),
        }
    }
}

impl Document for Settings {
    const KIND: &'static str = "agent";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Rewindable(RewindableFork::AsOf))
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        true
    }
}

/// The messages that wait for their turn, oldest first.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Inbox {
    pub items: Vec<Queued>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Queued {
    pub id: SubmissionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(flatten)]
    pub ask: Ask,
}

/// What a person or a program asks of a conversation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Ask {
    /// To answer a message.
    Answer { mode: Mode, content: Vec<Part> },
    /// To hear how a call ended in the background. It joins a run as a message that steers does.
    Hear {
        background: BackgroundCall,
        end: ToolCallEnd,
        content: Vec<Part>,
    },
    /// A message or report sent by another agent in the same family. Joins a run as a steer.
    Agent {
        from: ConversationId,
        from_name: String,
        #[serde(default)]
        report: bool,
        content: Vec<Part>,
    },
    /// To put a summary in the place of the older part of the conversation. It waits as a message
    /// that follows up does.
    Compact {
        /// What the summary should pay attention to.
        instructions: Option<String>,
    },
}

/// When a message that comes during a run joins the conversation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Mode {
    /// Once the tools that run now are done, so the model takes it into account.
    Steer,
    /// Once the model has answered. Each such message gets an answer of its own.
    #[default]
    FollowUp,
}

impl Document for Inbox {
    const KIND: &'static str = "inbox";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], changes_since_whole: usize) -> bool {
        self.items.is_empty() || changes_since_whole >= CHANGES
    }
}

/// What happens in a conversation right now. It is empty while nothing does.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Live {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<LiveRun>,
    /// The model call that goes on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<Attempt>,
    /// The run waits for a summary. `attempt` is the call of the model that writes it, unless the
    /// writing began beside the run: then nothing says how often it was tried.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<LiveCompaction>,
    /// The tool calls of the last answer, in its order, until the model is asked again. After them the
    /// calls that these made themselves, each until it ends.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<Slot>,
    /// Why the last run has no answer. It goes when the next run starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<RunFailure>,
    /// The calls that go on in the background, oldest first, also while no run does.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub background: Vec<BackgroundCall>,
    /// Active whole-program hosts on this conversation (foreground and moved/background),
    /// preserved across `runs::clear` until each program finishes or stops.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub programs: Vec<LiveProgram>,
}

/// Whether a whole-program host is attached to its foreground launcher or detached in the background.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ProgramState {
    Foreground,
    Background,
}

/// One active whole-program host on a conversation, owning its nested tool slots and output tail
/// beyond `runs::clear`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveProgram {
    /// The program host task ID (`TaskOwner::Background(conversation)`).
    pub task: TaskId,
    /// The foreground launcher `ToolTask` ID that started this program.
    pub launcher: TaskId,
    /// The generation `TaskId` that made this call.
    pub generation: TaskId,
    /// The model's tool call ID.
    pub call: String,
    /// Tool name (for example `"codemode"`).
    pub name: String,
    /// Short description from the call or fallback.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Whether the program is currently foreground or detached in the background.
    pub state: ProgramState,
    /// Current status of the program host (`Pending`, `Asking`, `Running`, `Done`).
    pub status: SlotStatus,
    /// The end of what the program has put out so far.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Tail>,
    /// Active nested tool calls owned by this program host.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slots: Vec<Slot>,
}

/// A call that has given its result, and goes on beside the conversation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundCall {
    /// What the model knows it by, which is `Call::id`.
    pub id: TaskId,
    /// The task of the run at the time of the call.
    pub generation: TaskId,
    pub call: String,
    pub name: String,
    pub(crate) task: TaskId,
}

/// Model and effort frozen when a subagent turn begins, so `agent(action: "update")`
/// applies at the next turn boundary rather than mid-turn.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnModel {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
}

/// From a message to the model's answer, with every tool call in between.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveRun {
    /// The task that carries the run on now.
    pub task: TaskId,
    /// The first generation task of this run, stable across tool rounds (`Generation::go_on`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<TaskId>,
    /// The submissions that the answer settles.
    pub inputs: Vec<SubmissionId>,
    /// The first entry ID placed by this run, used as the `first - 1` cut point for context forks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first: Option<EntryId>,
    /// Frozen model and effort for a subagent turn (`None` on root conversations).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frozen: Option<TurnModel>,
    /// How many times the model called tools.
    pub rounds: u32,
    pub started_at: u64,
    /// The tokens of the model calls so far, and those of the last one.
    #[serde(default)]
    pub usage: Usage,
    #[serde(default)]
    pub context: Usage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveCompaction {
    pub task: TaskId,
    pub reason: CompactionReason,
}

/// Why a summary takes the place of the older part of a conversation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CompactionReason {
    /// Someone asked for it.
    Manual,
    /// The conversation takes up more than `Model::compact_at`.
    Threshold,
    /// The model's provider said that the conversation is too long.
    Overflow,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Attempt {
    /// Counts from 1.
    pub number: u32,
    /// What the model has said so far.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<AssistantMessage>,
    /// The attempt failed, and the next one is on its way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<Retry>,
}

impl Attempt {
    pub(crate) fn first() -> Self {
        Attempt::number(1)
    }

    pub(crate) fn number(number: u32) -> Self {
        Attempt {
            number,
            message: None,
            retry: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Retry {
    /// When the next attempt was put off.
    pub from: u64,
    pub at: u64,
    pub error: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Slot {
    pub call: String,
    pub name: String,
    /// The ID of the call that made this one. None when the model did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    pub task: TaskId,
    pub status: SlotStatus,
    /// The end of what the tool has put out so far. The entry has the rest once the call is done.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Tail>,
    /// The result, once the call is done.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<EntryId>,
    /// The subagent conversation this call is waiting on, used to detect wait cycles.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_for: Option<ConversationId>,
    /// The whole-program host task launched by this foreground tool slot, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<TaskId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SlotStatus {
    Pending,
    /// The call waits until `Conversation::decide` says whether it runs.
    Asking,
    Running,
    Done,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunFailure {
    pub reason: RunEnd,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "known"
    )]
    pub model_failure: Option<ModelFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Why the model gave no answer, as far as a person can do something about it or wait for it. A release
/// that is taken back leaves its sessions to the one before it, so a new kind comes only after a release
/// that has `known`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ModelFailure {
    KeyRefused,
    Limit {
        /// Milliseconds since 1970, only when the provider gave a time.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resets_at: Option<u64>,
    },
    NoCredit,
    NotOffered,
    /// The provider could not be reached, or gave no whole answer. The same message can work later.
    Unavailable,
}

/// When a release is taken back, the one before it goes on with sessions that can hold a newer kind of
/// failure. That one is left out, because the rest still says that the run failed, and why.
fn known<'de, D: Deserializer<'de>>(stored: D) -> Result<Option<ModelFailure>, D::Error> {
    let stored = Value::deserialize(stored)?;
    Ok(serde_json::from_value(stored).ok())
}

impl Slot {
    pub(crate) fn pending(task: TaskId, call: String, name: String, by: Option<String>) -> Self {
        Slot {
            call,
            name,
            by,
            task,
            status: SlotStatus::Pending,
            output: None,
            entry: None,
            waiting_for: None,
            program: None,
        }
    }
}

impl Live {
    pub(crate) fn slot(&mut self, task: TaskId) -> Option<&mut Slot> {
        if let Some(slot) = self.tools.iter_mut().find(|slot| slot.task == task) {
            return Some(slot);
        }
        self.programs
            .iter_mut()
            .flat_map(|program| program.slots.iter_mut())
            .find(|slot| slot.task == task)
    }

    pub(crate) fn program(&mut self, task: TaskId) -> Option<&mut LiveProgram> {
        self.programs
            .iter_mut()
            .find(|program| program.task == task)
    }

    pub(crate) fn remove_slot(&mut self, task: TaskId) {
        self.tools.retain(|slot| slot.task != task);
        for program in &mut self.programs {
            program.slots.retain(|slot| slot.task != task);
        }
    }
}

impl Document for Live {
    const KIND: &'static str = "live";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], changes_since_whole: usize) -> bool {
        let running = |slot: &Slot| slot.status == SlotStatus::Running;
        let program_running = |program: &LiveProgram| {
            program.status == SlotStatus::Running || program.slots.iter().any(running)
        };
        let quiet = self.attempt.is_none()
            && !self.tools.iter().any(running)
            && !self.programs.iter().any(program_running);
        quiet || changes_since_whole >= CHANGES
    }
}

/// The tokens that a conversation used, by model. A fork starts at zero.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Totals {
    pub models: IndexMap<String, Usage>,
}

impl Document for Totals {
    const KIND: &'static str = "usage";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        true
    }
}

/// Whether a call runs that waits for a person's word.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "camelCase")]
pub enum Decision {
    Allow,
    /// The model gets these words as the result of its call.
    Refuse {
        words: String,
    },
}

impl Decision {
    /// Each call asks once.
    pub(crate) const KEY: &str = "call";
}

impl Signal for Decision {
    const NAME: &'static str = "decision";
    const VERSION: u32 = 1;
}

/// What an entry says beside its messages, for those who show the conversation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Note {
    /// A message that joined the conversation.
    Input {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
    },
    /// The model answered, or began to. Attempts of one generation follow each other until one is
    /// whole.
    Answer { generation: TaskId },
    /// A call of the generation's answer ended.
    Result {
        generation: TaskId,
        end: ToolCallEnd,
    },
    /// A call ended that another call made. The model does not see it. `Conversation::nested` says
    /// what it was and what it found.
    Nested {
        generation: TaskId,
        task: TaskId,
        /// Present when this nested call belongs to a `ToolInput::Program` host.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        program: Option<TaskId>,
        /// Zero-based journal index inside the owning program host.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        index: Option<usize>,
    },
    /// A whole-program host started under this conversation. Invisible to the model and outer view.
    ProgramStart {
        program: TaskId,
        generation: TaskId,
        call: String,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        #[serde(default)]
        background: bool,
    },
    /// A foreground whole-program host moved into the background.
    ProgramMoved { program: TaskId },
    /// A whole-program host ended (completed, failed, or aborted). Invisible to the model and outer view.
    ProgramEnd {
        program: TaskId,
        generation: TaskId,
        call: String,
        name: String,
        end: ToolCallEnd,
        text: String,
        images: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
    },
    /// Durable usage and billing for one settled model call attempt on this conversation.
    Usage(AttemptUsage),
    /// The model hears how a call ended in the background.
    Background {
        background: BackgroundCall,
        end: ToolCallEnd,
    },
    /// A message or report sent by another agent in the same family.
    AgentMessage {
        from: ConversationId,
        from_name: String,
        #[serde(default)]
        report: bool,
    },
    /// A compaction ended. When it did what it should, the entry holds the summary, and the model
    /// sees none of the entries before the one that `head` names.
    Compaction {
        task: TaskId,
        #[serde(flatten)]
        report: CompactionReport,
    },
    RunEnd {
        /// The last one of the run.
        generation: TaskId,
        #[serde(flatten)]
        report: RunReport,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionReport {
    pub reason: CompactionReason,
    #[serde(flatten)]
    pub end: CompactionEnd,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "end", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum CompactionEnd {
    /// About how many tokens the conversation took up before and after it.
    Compacted {
        before: u64,
        after: u64,
    },
    Failed {
        why: String,
    },
    Aborted,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunReport {
    pub end: RunEnd,
    /// More about a modelError or a signedOut. Clients can still use `end` alone.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "known"
    )]
    pub failure: Option<ModelFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// How many times the model called tools.
    pub rounds: u32,
    pub milliseconds: u64,
    /// The tokens of all model calls that ended during the run. A summary that is written beside a run
    /// can end after it, and then counts in the next run or only in `Conversation::usage`.
    pub usage: Usage,
    /// The tokens of the last model call, which are what the conversation takes up in the model's
    /// context. After a compaction it is an estimate, with all of them as `input`.
    pub context: Usage,
}

/// Which kind of durable model call produced a `Note::Usage` entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum UsageKind {
    Generation,
    Compaction,
    Summary,
}

/// Durable billing and token accounting for one settled model call attempt.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttemptUsage {
    pub provider: String,
    pub model: String,
    pub kind: UsageKind,
    pub attempt: u32,
    pub end: ModelCallEnd,
    pub milliseconds: u64,
    pub usage: Usage,
    pub billing: Billing,
}

impl Note {
    /// What the entry of an agent's conversation says. None for an entry of another author.
    pub fn of(entry: &EntryRecord) -> Option<Self> {
        serde_json::from_value(entry.data.clone()?).ok()
    }

    pub(crate) fn json(&self) -> Value {
        serde_json::to_value(self).expect("names and numbers are plain JSON")
    }
}
