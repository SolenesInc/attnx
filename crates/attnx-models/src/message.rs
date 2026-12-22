//! What a conversation holds, in the JSON that pi-ai gives it.

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "camelCase")]
pub enum Message {
    System(SystemMessage),
    User(UserMessage),
    Assistant(AssistantMessage),
    ToolResult(ToolResultMessage),
}

/// Changes to what the model is told and to the tools that it has, from this message on.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SystemMessage {
    /// The named parts of the instructions that change. None removes a part.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub sections: IndexMap<String, Option<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools_added: Vec<ToolSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools_removed: Vec<ToolName>,
    pub timestamp: u64,
}

/// A tool as the model sees it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    /// The JSON Schema of the arguments.
    pub parameters: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolName {
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UserMessage {
    pub content: Vec<Part>,
    pub timestamp: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Part {
    Text {
        text: String,
    },
    Image {
        /// Base64.
        data: String,
        mime_type: String,
    },
}

impl Part {
    pub fn text(text: impl Into<String>) -> Self {
        Part::Text { text: text.into() }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssistantMessage {
    pub content: Vec<Block>,
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_id: Option<String>,
    pub usage: Usage,
    pub stop_reason: StopReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    pub timestamp: u64,
}

/// A signature is what the provider needs to read its own words again. Only the provider that
/// wrote it knows its form.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Block {
    Text {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text_signature: Option<String>,
    },
    Thinking {
        thinking: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thinking_signature: Option<String>,
    },
    ToolCall(ToolCall),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub arguments: Map<String, Value>,
    /// Why the arguments are empty: what the model wrote is no JSON object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments_error: Option<String>,
}

/// Tokens. The kinds do not overlap, except `reasoning`, which `output` includes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Usage {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub reasoning: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StopReason {
    /// The answer is still coming.
    Pending,
    Stop,
    /// The answer reached the most tokens that it may have.
    Length,
    ToolUse,
    Error,
    Aborted,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolResultMessage {
    pub tool_call_id: String,
    pub tool_name: String,
    pub content: Vec<Part>,
    /// What the tool reports to people and programs. The model does not see it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
    pub is_error: bool,
    pub timestamp: u64,
}

impl SystemMessage {
    /// What a model reads of the setup, or of a change in it. None when only the tools change.
    pub(crate) fn words(&self, is_first: bool) -> Option<String> {
        let sections = self.sections.iter().map(|(name, text)| match text {
            Some(text) if is_first => format!("<{name}>\n{text}\n</{name}>"),
            Some(text) => {
                format!("From here on, this is <{name}>:\n\n<{name}>\n{text}\n</{name}>")
            }
            None => format!("From here on, there is no <{name}>."),
        });
        let words = sections.collect::<Vec<_>>().join("\n\n");
        (!words.is_empty()).then_some(words)
    }
}

impl ToolCall {
    /// The call with the arguments that the model wrote.
    pub(crate) fn written(id: String, name: String, arguments: &str) -> Self {
        let parsed = match arguments {
            "" => Ok(Map::new()),
            text => serde_json::from_str(text),
        };
        let why = |error| format!("the arguments are no JSON object ({error}): {arguments}");
        let (arguments, arguments_error) = match parsed {
            Ok(arguments) => (arguments, None),
            Err(error) => (Map::new(), Some(why(error))),
        };
        ToolCall {
            id,
            name,
            arguments,
            arguments_error,
        }
    }
}

impl AssistantMessage {
    /// The blocks without the thinking that nothing follows, as an answer that was cut short can
    /// have. Providers refuse it.
    pub(crate) fn finished_blocks(&self) -> &[Block] {
        let is_thinking = |block: &Block| matches!(block, Block::Thinking { .. });
        let last = self.content.iter().rposition(|block| !is_thinking(block));
        &self.content[..last.map_or(0, |last| last + 1)]
    }

    /// An answer that has not begun.
    pub fn pending(provider: &str, model: &str, timestamp: u64) -> Self {
        AssistantMessage {
            content: Vec::new(),
            provider: provider.into(),
            model: model.into(),
            response_id: None,
            usage: Usage::default(),
            stop_reason: StopReason::Pending,
            error_message: None,
            timestamp,
        }
    }

    pub fn tool_calls(&self) -> impl Iterator<Item = &ToolCall> {
        self.content.iter().filter_map(|block| match block {
            Block::ToolCall(call) => Some(call),
            _ => None,
        })
    }

    /// Marks the answer as whole. One that is cut short reached the most tokens that it may have.
    pub(crate) fn finish(&mut self, cut_short: bool) {
        let calls = self.tool_calls().next().is_some();
        self.stop_reason = match (cut_short, calls) {
            (true, _) => StopReason::Length,
            (false, true) => StopReason::ToolUse,
            (false, false) => StopReason::Stop,
        };
    }

    /// What the model says, without its thinking.
    pub fn text(&self) -> String {
        let texts = self.content.iter().filter_map(|block| match block {
            Block::Text { text, .. } => Some(text.as_str()),
            _ => None,
        });
        texts.collect::<Vec<_>>().join("\n\n")
    }
}

impl Usage {
    /// What the request and the answer take up in the model's context.
    pub fn total(&self) -> u64 {
        self.input + self.output + self.cache_read + self.cache_write
    }
}

impl std::ops::AddAssign for Usage {
    fn add_assign(&mut self, more: Usage) {
        self.input += more.input;
        self.output += more.output;
        self.cache_read += more.cache_read;
        self.cache_write += more.cache_write;
        self.reasoning += more.reasoning;
    }
}
