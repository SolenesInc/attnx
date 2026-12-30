use std::rc::Rc;

use attnx_kernel::{ConversationId, StorageCall};
use attnx_models::{Billing, Usage};
use serde::{Deserialize, Serialize};

/// What happened in an agent. It holds numbers, closed lists and names that the host chose, so no
/// text of a conversation has a place to go. Keep it so.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "event",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Event {
    RunStarted {
        conversation: ConversationId,
    },
    RunEnded {
        conversation: ConversationId,
        end: RunEnd,
        /// How many times the model called tools.
        rounds: u32,
        milliseconds: u64,
    },
    ModelCalled {
        conversation: ConversationId,
        provider: String,
        model: String,
        /// Counts from 1 for each answer that the run needs.
        attempt: u32,
        end: ModelCallEnd,
        milliseconds: u64,
        /// Until the first piece of the answer came. None when none did.
        first_piece_milliseconds: Option<u64>,
        usage: Usage,
        #[serde(flatten)]
        billing: Billing,
    },
    ToolCalled {
        conversation: ConversationId,
        /// None when the model asked for a tool that the host does not have.
        tool: Option<String>,
        end: ToolCallEnd,
        milliseconds: u64,
        output_bytes: usize,
    },
    /// A new process found work that the last one was cut off in.
    Resumed {
        conversation: ConversationId,
        what: Resumed,
    },
    Stored {
        commits: usize,
        milliseconds: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RunEnd {
    Answered,
    /// The model's provider failed, after every retry that could help.
    ModelError,
    /// The model's provider does not know who asks: someone has to sign in, or to give another key.
    SignedOut,
    /// The conversation names no model, or one that the host has no provider for.
    NoModel,
    Aborted,
    /// Crashes cut the model's answer off as often as it may be tried.
    Interrupted,
    /// The conversation does not end in something that a model answers.
    NothingToAnswer,
    /// A summary took the place of the older part of the conversation, as someone had asked.
    Compacted,
    /// Someone asked for that, and the conversation is too short for it.
    NothingToCompact,
    /// attnx failed.
    Faulted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ModelCallEnd {
    Answered,
    Failed,
    Aborted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolCallEnd {
    Done,
    /// The tool reported an error.
    Failed,
    /// There is no such tool.
    Unavailable,
    InvalidArguments,
    /// A crash cut the call off. It may have done a part of its work.
    Interrupted,
    Aborted,
    /// A person said that it must not run.
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Resumed {
    ModelCall,
    ToolCall,
}

/// Where events go. Without a listener none is built.
#[derive(Clone, Default)]
pub struct Telemetry(Option<Rc<dyn Fn(Event)>>);

impl Telemetry {
    /// `listen` runs between two steps of the agent, so it must be quick.
    pub fn to(listen: impl Fn(Event) + 'static) -> Self {
        Telemetry(Some(Rc::new(listen)))
    }

    pub fn emit(&self, event: impl FnOnce() -> Event) {
        if let Some(listen) = &self.0 {
            listen(event());
        }
    }
}

impl From<StorageCall> for Event {
    fn from(call: StorageCall) -> Self {
        Event::Stored {
            commits: call.commits,
            milliseconds: call.milliseconds,
        }
    }
}
