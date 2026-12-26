//! A conversation as the messages that Claude reads.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::Source;
use crate::message::{AssistantMessage, Block, Message, Part, SystemMessage, ToolSpec};

/// What a thinking block needs to be read again.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum Seal {
    Signature(String),
    /// Thinking that nobody but Claude gets to read.
    Redacted(String),
}

#[derive(Default)]
pub(super) struct Conversation {
    pub system: Option<String>,
    pub tools: Vec<Value>,
    pub messages: Vec<Value>,
}

impl Conversation {
    pub fn of(messages: &[Message], source: Source, model: &str) -> Self {
        let mut conversation = Conversation::default();
        let is_setup = |message: &Message| matches!(message, Message::System(_));
        let setup = messages.iter().position(is_setup);
        // What changes later in the setup stays where it is, because Anthropic's cache and Claude's
        // thinking hold only while nothing before them changes. It has to stand right before an
        // answer or at the end.
        let mut changes = Vec::new();
        for (at, message) in messages.iter().enumerate() {
            match message {
                Message::System(first) if Some(at) == setup => {
                    conversation.system = first.words(true);
                    conversation.tools = first.tools_added.iter().map(tool).collect();
                }
                Message::System(change) => changes.extend(told(change)),
                Message::User(user) => conversation.add("user", parts(&user.content)),
                Message::ToolResult(result) => {
                    let content = parts(&result.content);
                    // Anthropic refuses an error that is empty or has more than text.
                    let can_be_error =
                        !content.is_empty() && content.iter().all(|part| part["type"] == "text");
                    let result = json!({
                        "type": "tool_result",
                        "tool_use_id": call_id(&result.tool_call_id),
                        "content": content,
                        "is_error": result.is_error && can_be_error,
                    });
                    conversation.add("user", vec![result]);
                }
                Message::Assistant(answer) => {
                    let own = answer.provider == source.name()
                        && (source == Source::Anthropic || answer.model == model);
                    let blocks = blocks(answer, own);
                    if !blocks.is_empty() {
                        conversation.add("system", std::mem::take(&mut changes));
                        conversation.add("assistant", blocks);
                    }
                }
            }
        }
        conversation.add("system", changes);
        conversation
    }

    /// Adds to the last message when it has the same role, so that all results of an answer's calls
    /// are in one message. Anthropic asks for that.
    fn add(&mut self, role: &str, content: Vec<Value>) {
        if content.is_empty() {
            return;
        }
        match self.messages.last_mut() {
            Some(last) if last["role"] == role => {
                let blocks = last["content"].as_array_mut();
                blocks.expect("each message has blocks").extend(content);
            }
            _ => self
                .messages
                .push(json!({"role": role, "content": content})),
        }
    }
}

fn tool(tool: &ToolSpec) -> Value {
    json!({
        "name": tool.name,
        "description": tool.description,
        "input_schema": tool.parameters,
    })
}

fn told(change: &SystemMessage) -> impl Iterator<Item = Value> {
    let words = change.words(false);
    let words = words.map(|text| json!({"type": "text", "text": text}));
    let removed = change.tools_removed.iter().map(|tool| {
        json!({
            "type": "tool_removal",
            "tool": {"type": "tool_reference", "name": tool.name},
        })
    });
    let added = change.tools_added.iter().map(|added| {
        json!({
            "type": "tool_addition",
            "tool": {"type": "tool_definition", "definition": tool(added)},
        })
    });
    words.into_iter().chain(removed).chain(added)
}

fn blocks(answer: &AssistantMessage, own: bool) -> Vec<Value> {
    let blocks = answer.finished_blocks().iter();
    let blocks = blocks.filter_map(|block| match block {
        Block::Thinking {
            thinking,
            thinking_signature,
        } => {
            let seal = thinking_signature.as_ref().filter(|_| own)?;
            Some(match serde_json::from_str(seal).ok()? {
                Seal::Signature(signature) => {
                    json!({"type": "thinking", "thinking": thinking, "signature": signature})
                }
                Seal::Redacted(data) => json!({"type": "redacted_thinking", "data": data}),
            })
        }
        Block::Text { text, .. } => words(text),
        Block::ToolCall(call) => Some(json!({
            "type": "tool_use",
            "id": call_id(&call.id),
            "name": call.name,
            "input": call.arguments,
        })),
    });
    blocks.collect()
}

/// Drop the Responses item ID. Other providers use punctuation, as in `functions.read:0`.
/// Messages has the same restricted alphabet for a call and for its result.
fn call_id(id: &str) -> String {
    let call = id.split_once('|').map_or(id, |(call, _)| call);
    call.replace(
        |c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | '-'),
        "_",
    )
}

fn parts(content: &[Part]) -> Vec<Value> {
    let part = |part: &Part| match part {
        Part::Text { text } => words(text),
        Part::Image { data, mime_type } => Some(json!({
            "type": "image",
            "source": {"type": "base64", "media_type": mime_type, "data": data},
        })),
    };
    content.iter().filter_map(part).collect()
}

/// Anthropic refuses a text that has nothing to read.
fn words(text: &str) -> Option<Value> {
    (!text.trim().is_empty()).then(|| json!({"type": "text", "text": text}))
}
