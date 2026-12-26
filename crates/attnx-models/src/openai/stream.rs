//! The answer that OpenAI streams.

use std::collections::HashMap;

use serde::Deserialize;
use serde_json::{Map, Value};

use super::input::{TextSignature, call_id};
use crate::billing::Billing;
use crate::message::{AssistantMessage, Block, ToolCall, Usage};
use crate::provider::{Answer, CallError};
use crate::refusal::{Report, Service};

#[derive(Deserialize)]
#[serde(tag = "type")]
pub(super) enum Event {
    #[serde(rename = "response.output_item.added")]
    Added(ItemAt),
    #[serde(
        rename = "response.output_text.delta",
        alias = "response.refusal.delta"
    )]
    Text(Delta),
    #[serde(
        rename = "response.reasoning_summary_text.delta",
        alias = "response.reasoning_text.delta"
    )]
    Thinking(Delta),
    #[serde(rename = "response.reasoning_summary_part.done")]
    ThinkingPart {
        #[serde(default)]
        output_index: usize,
    },
    #[serde(rename = "response.output_item.done")]
    Done(ItemAt),
    #[serde(rename = "response.completed", alias = "response.incomplete")]
    Completed { response: Response },
    #[serde(rename = "response.failed")]
    Failed { response: Box<Report> },
    #[serde(rename = "error")]
    Error(Box<Report>),
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
pub(super) struct ItemAt {
    #[serde(default)]
    output_index: usize,
    item: Item,
}

#[derive(Deserialize)]
pub(super) struct Delta {
    #[serde(default)]
    output_index: usize,
    delta: String,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Item {
    Message {
        id: Option<String>,
        phase: Option<String>,
        #[serde(default)]
        content: Vec<Said>,
    },
    Reasoning(Map<String, Value>),
    FunctionCall {
        id: Option<String>,
        call_id: String,
        name: String,
        #[serde(default)]
        arguments: String,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Said {
    Text { text: String },
    Refusal { refusal: String },
}

#[derive(Deserialize)]
pub(super) struct Response {
    id: Option<String>,
    status: Option<String>,
    usage: Option<Tokens>,
    incomplete_details: Option<Incomplete>,
}

#[derive(Deserialize)]
struct Incomplete {
    reason: Option<String>,
}

#[derive(Deserialize)]
struct Tokens {
    #[serde(default)]
    cost: Value,
    #[serde(default)]
    opencode: Value,
    input_tokens: u64,
    output_tokens: u64,
    input_tokens_details: Option<InputDetails>,
    output_tokens_details: Option<OutputDetails>,
}

#[derive(Default, Deserialize)]
struct InputDetails {
    #[serde(default)]
    cached_tokens: u64,
    #[serde(default)]
    cache_write_tokens: u64,
}

#[derive(Default, Deserialize)]
struct OutputDetails {
    #[serde(default)]
    reasoning_tokens: u64,
}

impl From<Tokens> for Usage {
    fn from(tokens: Tokens) -> Self {
        let input = tokens.input_tokens_details.unwrap_or_default();
        let output = tokens.output_tokens_details.unwrap_or_default();
        let cached = input.cached_tokens + input.cache_write_tokens;
        Usage {
            input: tokens.input_tokens.saturating_sub(cached),
            output: tokens.output_tokens,
            cache_read: input.cached_tokens,
            cache_write: input.cache_write_tokens,
            reasoning: output.reasoning_tokens,
        }
    }
}

/// Knows which block of the answer each unfinished item is.
#[derive(Default)]
pub(super) struct Reader {
    open: HashMap<usize, usize>,
}

impl Reader {
    /// Adds the event to the answer. Returns whether the answer is whole.
    pub fn read(
        &mut self,
        event: Event,
        answer: &Answer,
        service: Service,
    ) -> Result<bool, CallError> {
        match event {
            Event::Added(ItemAt { output_index, item }) => {
                if let Some(block) = block(item) {
                    self.open.insert(output_index, add(answer, block));
                }
            }
            Event::Text(Delta {
                output_index,
                delta,
            }) => self.extend(output_index, answer, |block| {
                if let Block::Text { text, .. } = block {
                    text.push_str(&delta);
                }
            }),
            Event::Thinking(Delta {
                output_index,
                delta,
            }) => self.extend(output_index, answer, |block| {
                if let Block::Thinking { thinking, .. } = block {
                    thinking.push_str(&delta);
                }
            }),
            Event::ThinkingPart { output_index } => self.extend(output_index, answer, |block| {
                if let Block::Thinking { thinking, .. } = block {
                    thinking.push_str("\n\n");
                }
            }),
            Event::Done(ItemAt { output_index, item }) => {
                let Some(mut whole) = block(item) else {
                    return Ok(false);
                };
                match self.open.remove(&output_index) {
                    Some(at) => answer.message.change(|message| {
                        let previous = &mut message.content[at];
                        // Some gateways send the text only in deltas and the seal only at the end.
                        if let Block::Thinking { thinking, .. } = &mut whole
                            && thinking.is_empty()
                            && let Block::Thinking {
                                thinking: streamed, ..
                            } = previous
                        {
                            *thinking = std::mem::take(streamed);
                        }
                        *previous = whole;
                    }),
                    None => drop(add(answer, whole)),
                }
            }
            Event::Completed { response } => return self.complete(response, answer, service),
            Event::Failed { response } | Event::Error(response) => {
                return Err(response.in_stream(service));
            }
            Event::Other => {}
        }
        Ok(false)
    }

    fn extend(&self, output_index: usize, answer: &Answer, change: impl FnOnce(&mut Block)) {
        if let Some(&at) = self.open.get(&output_index) {
            answer
                .message
                .change(|message| change(&mut message.content[at]));
        }
    }

    fn complete(
        &self,
        response: Response,
        answer: &Answer,
        service: Service,
    ) -> Result<bool, CallError> {
        if service == Service::OpenCode
            && let Some(usage) = &response.usage
        {
            answer
                .billing
                .set(Billing::opencode(&usage.cost, &usage.opencode));
        }
        let reason = response.incomplete_details.and_then(|why| why.reason);
        let incomplete = response.status.as_deref() == Some("incomplete");
        let cut_short = incomplete && reason.as_deref() == Some("max_output_tokens");
        if incomplete && !cut_short {
            let reason = reason.unwrap_or_else(|| "it gave no reason".into());
            let message = format!("{} ended the answer early: {reason}", service.name());
            return Err(CallError::lasting(message));
        }
        answer.message.change(|message| {
            let is_call = |at: &usize| matches!(message.content[*at], Block::ToolCall(_));
            if !cut_short && self.open.values().any(is_call) {
                let cut = format!("{}'s answer ended inside a tool call", service.name());
                return Err(CallError::passing(cut));
            }
            message.response_id = response.id;
            message.usage = response.usage.map(Usage::from).unwrap_or_default();
            message.finish(cut_short);
            Ok(true)
        })
    }
}

fn add(answer: &Answer, block: Block) -> usize {
    answer.message.change(|message: &mut AssistantMessage| {
        message.content.push(block);
        message.content.len() - 1
    })
}

fn block(item: Item) -> Option<Block> {
    Some(match item {
        Item::Message { id, phase, content } => Block::Text {
            text: content.into_iter().map(Said::words).collect(),
            text_signature: id.map(|id| signature(&TextSignature { id, phase })),
        },
        Item::Reasoning(mut item) => {
            let thinking = summary(&item);
            item.insert("type".into(), "reasoning".into());
            Block::Thinking {
                thinking,
                thinking_signature: Some(Value::Object(item).to_string()),
            }
        }
        Item::FunctionCall {
            id,
            call_id: call,
            name,
            arguments,
        } => {
            let id = call_id(&call, id.as_deref());
            Block::ToolCall(ToolCall::written(id, name, &arguments))
        }
        Item::Other => return None,
    })
}

impl Said {
    fn words(self) -> String {
        match self {
            Said::Text { text } => text,
            Said::Refusal { refusal } => refusal,
        }
    }
}

fn signature(signature: &TextSignature) -> String {
    serde_json::to_string(signature).expect("two strings are plain JSON")
}

fn summary(reasoning: &Map<String, Value>) -> String {
    // Translated Responses can carry reasoning_text in content and an empty summary.
    let parts = ["summary", "content"]
        .into_iter()
        .filter_map(|field| reasoning.get(field)?.as_array())
        .find(|parts| !parts.is_empty());
    let texts = parts
        .into_iter()
        .flatten()
        .filter_map(|part| part["text"].as_str());
    texts.collect::<Vec<_>>().join("\n\n")
}
