//! A conversation as the items that OpenAI reads.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::OpenAi;
use crate::message::{AssistantMessage, Block, Message, Part, SystemMessage, ToolCall};

/// What a text block keeps of the message that it came in. OpenAI needs both back to know its own
/// words again.
#[derive(Serialize, Deserialize)]
pub(super) struct TextSignature {
    pub id: String,
    /// Tells a remark between tool calls from the final answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
}

/// The name of a call and of the item that it came in, in one ID.
pub(super) fn call_id(call: &str, item: Option<&str>) -> String {
    match item {
        Some(item) => format!("{call}|{item}"),
        None => call.into(),
    }
}

fn split_call_id(id: &str) -> (&str, Option<&str>) {
    match id.split_once('|') {
        Some((call, item)) => (call, Some(item)),
        None => (id, None),
    }
}

pub(super) fn items(messages: &[Message], model: &str) -> Vec<Value> {
    let mut items = Vec::new();
    // The conversation starts with what the model has to know. What changes later stays where it is,
    // because OpenAI's cache holds a request up to the first difference.
    let is_setup = |message: &Message| matches!(message, Message::System(_));
    let setup = messages.iter().position(is_setup);
    let first = setup.map(|at| &messages[at]).into_iter();
    let rest = messages.iter().enumerate();
    let rest = rest.filter_map(|(at, message)| (Some(at) != setup).then_some(message));
    for (at, message) in first.chain(rest).enumerate() {
        match message {
            Message::System(change) => items.extend(told(change, at == 0)),
            Message::User(user) => items.push(json!({
                "type": "message",
                "role": "user",
                "content": parts(&user.content),
            })),
            Message::Assistant(answer) => {
                // Another model cannot read this one's reasoning, or items that refer to it.
                let own = answer.provider == OpenAi::NAME && answer.model == model;
                items.extend(blocks(answer, own));
            }
            Message::ToolResult(result) => items.push(json!({
                "type": "function_call_output",
                "call_id": split_call_id(&result.tool_call_id).0,
                "output": output(&result.content),
            })),
        }
    }
    items
}

/// The setup, or what has changed in it. None when only the tools have, which the request holds.
fn told(change: &SystemMessage, is_first: bool) -> Option<Value> {
    let sections = change.sections.iter().map(|(name, text)| match text {
        Some(text) if is_first => format!("<{name}>\n{text}\n</{name}>"),
        Some(text) => format!("From here on, this is <{name}>:\n\n<{name}>\n{text}\n</{name}>"),
        None => format!("From here on, there is no <{name}>."),
    });
    let text = sections.collect::<Vec<_>>().join("\n\n");
    (!text.is_empty()).then(|| {
        json!({
            "type": "message",
            "role": "developer",
            "content": [{"type": "input_text", "text": text}],
        })
    })
}

fn blocks(answer: &AssistantMessage, own: bool) -> impl Iterator<Item = Value> {
    // OpenAI refuses reasoning that nothing follows, as an answer that was cut short can have.
    let is_reasoning = |block: &Block| matches!(block, Block::Thinking { .. });
    let last = answer
        .content
        .iter()
        .rposition(|block| !is_reasoning(block));
    let blocks = answer.content.iter().take(last.map_or(0, |last| last + 1));
    blocks.filter_map(move |block| match block {
        Block::Thinking {
            thinking_signature, ..
        } => {
            let item = thinking_signature.as_ref().filter(|_| own)?;
            serde_json::from_str(item).ok()
        }
        Block::Text {
            text,
            text_signature,
        } => {
            let mut item = json!({
                "type": "message",
                "role": "assistant",
                "status": "completed",
                "content": [{"type": "output_text", "text": text, "annotations": []}],
            });
            let signature = text_signature.as_ref().filter(|_| own);
            if let Some(signature) = signature.and_then(|text| serde_json::from_str(text).ok()) {
                let TextSignature { id, phase } = signature;
                item["id"] = json!(id);
                if let Some(phase) = phase {
                    item["phase"] = json!(phase);
                }
            }
            Some(item)
        }
        Block::ToolCall(ToolCall {
            id,
            name,
            arguments,
            ..
        }) => {
            let (call, id) = split_call_id(id);
            let mut item = json!({
                "type": "function_call",
                "status": "completed",
                "call_id": call,
                "name": name,
                "arguments": Value::Object(arguments.clone()).to_string(),
            });
            if let Some(id) = id.filter(|_| own) {
                item["id"] = json!(id);
            }
            Some(item)
        }
    })
}

fn parts(content: &[Part]) -> Vec<Value> {
    let part = |part: &Part| match part {
        Part::Text { text } => json!({"type": "input_text", "text": text}),
        Part::Image { data, mime_type } => json!({
            "type": "input_image",
            "detail": "auto",
            "image_url": format!("data:{mime_type};base64,{data}"),
        }),
    };
    content.iter().map(part).collect()
}

fn output(content: &[Part]) -> Value {
    match content {
        [Part::Text { text }] => json!(text),
        _ => json!(parts(content)),
    }
}
