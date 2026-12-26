//! The answer that Anthropic streams.

use std::collections::HashMap;

use serde::Deserialize;
use serde_json::Value;

use super::input::Seal;
use crate::billing::Billing;
use crate::message::{AssistantMessage, Block, ToolCall, Usage};
use crate::provider::{Answer, CallError};
use crate::refusal::{Report, Service};

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Event {
    MessageStart {
        message: Started,
    },
    ContentBlockStart {
        index: usize,
        content_block: Opened,
    },
    ContentBlockDelta {
        index: usize,
        delta: Delta,
    },
    ContentBlockStop {
        index: usize,
    },
    MessageDelta {
        delta: Ending,
        #[serde(default)]
        usage: Tokens,
    },
    MessageStop,
    Error(Box<Report>),
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
pub(super) struct Started {
    id: Option<String>,
    #[serde(default)]
    usage: Tokens,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Opened {
    Text {
        text: String,
    },
    Thinking {
        thinking: String,
    },
    RedactedThinking {
        data: String,
    },
    ToolUse {
        id: String,
        name: String,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(tag = "type")]
pub(super) enum Delta {
    #[serde(rename = "text_delta")]
    Text { text: String },
    #[serde(rename = "thinking_delta")]
    Thinking { thinking: String },
    #[serde(rename = "signature_delta")]
    Signature { signature: String },
    #[serde(rename = "input_json_delta")]
    Arguments { partial_json: String },
    #[serde(other)]
    Other,
}

#[derive(Default, Deserialize)]
pub(super) struct Ending {
    stop_reason: Option<String>,
    stop_details: Option<StopDetails>,
}

#[derive(Default, Deserialize)]
struct StopDetails {
    category: Option<String>,
    explanation: Option<String>,
}

/// Each event has the whole counts until then, or leaves out those that did not change.
#[derive(Default, Deserialize)]
pub(super) struct Tokens {
    #[serde(default)]
    cost: Value,
    #[serde(default)]
    opencode: Value,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cache_read_input_tokens: Option<u64>,
    cache_creation_input_tokens: Option<u64>,
    output_tokens_details: Option<OutputDetails>,
}

#[derive(Deserialize)]
struct OutputDetails {
    thinking_tokens: Option<u64>,
}

impl Tokens {
    fn count(self, usage: &mut Usage) {
        let thinking = self.output_tokens_details;
        let counts = [
            (self.input_tokens, &mut usage.input),
            (self.output_tokens, &mut usage.output),
            (self.cache_read_input_tokens, &mut usage.cache_read),
            (self.cache_creation_input_tokens, &mut usage.cache_write),
            (
                thinking.and_then(|output| output.thinking_tokens),
                &mut usage.reasoning,
            ),
        ];
        for (count, known) in counts {
            if let Some(count) = count {
                *known = count;
            }
        }
    }
}

/// A block that is still coming.
struct Open {
    /// Its place in the answer.
    at: usize,
    /// What came of a call's arguments.
    arguments: String,
}

#[derive(Default)]
pub(super) struct Reader {
    /// By their places in Anthropic's answer.
    open: HashMap<usize, Open>,
    ending: Ending,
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
            Event::MessageStart { message } => answer.message.change(|answer| {
                answer.response_id = message.id;
                message.usage.count(&mut answer.usage);
            }),
            Event::ContentBlockStart {
                index,
                content_block,
            } => {
                if let Some(block) = block(content_block) {
                    let at = answer.message.change(|answer| {
                        answer.content.push(block);
                        answer.content.len() - 1
                    });
                    let arguments = String::new();
                    self.open.insert(index, Open { at, arguments });
                }
            }
            Event::ContentBlockDelta { index, delta } => {
                if let Some(open) = self.open.get_mut(&index) {
                    open.extend(delta, answer);
                }
            }
            Event::ContentBlockStop { index } => {
                if let Some(open) = self.open.remove(&index) {
                    open.close(answer);
                }
            }
            Event::MessageDelta { delta, usage } => {
                self.ending = delta;
                if service == Service::OpenCode {
                    answer
                        .billing
                        .set(Billing::opencode(&usage.cost, &usage.opencode));
                }
                answer
                    .message
                    .change(|answer| usage.count(&mut answer.usage));
            }
            Event::MessageStop => return self.end(answer, service),
            Event::Error(report) => return Err(report.in_stream(service)),
            Event::Other => {}
        }
        Ok(false)
    }

    fn end(&self, answer: &Answer, service: Service) -> Result<bool, CallError> {
        let reason = self.ending.stop_reason.as_deref();
        if reason == Some("refusal") {
            let details = self.ending.stop_details.as_ref();
            let category = details.and_then(|details| details.category.as_deref());
            let explanation = details.and_then(|details| details.explanation.as_deref());
            return Err(CallError::lasting(format!(
                "{}: {} ({})",
                service.name(),
                explanation.unwrap_or("the model refused to answer"),
                category.unwrap_or("refusal"),
            )));
        }
        let cut_short = ["max_tokens", "model_context_window_exceeded"];
        let cut_short = reason.is_some_and(|reason| cut_short.contains(&reason));
        answer.message.change(|answer| answer.finish(cut_short));
        Ok(true)
    }
}

impl Open {
    fn extend(&mut self, delta: Delta, answer: &Answer) {
        if let Delta::Arguments { partial_json } = &delta {
            self.arguments.push_str(partial_json);
            return;
        }
        self.change(answer, |block| match (block, delta) {
            (Block::Text { text, .. }, Delta::Text { text: more }) => text.push_str(&more),
            (Block::Thinking { thinking, .. }, Delta::Thinking { thinking: more }) => {
                thinking.push_str(&more);
            }
            (
                Block::Thinking {
                    thinking_signature, ..
                },
                Delta::Signature { signature },
            ) => *thinking_signature = Some(seal(&Seal::Signature(signature))),
            _ => {}
        });
    }

    fn close(self, answer: &Answer) {
        self.change(answer, |block| {
            if let Block::ToolCall(call) = block {
                let (id, name) = (call.id.clone(), call.name.clone());
                *call = ToolCall::written(id, name, &self.arguments);
            }
        });
    }

    fn change(&self, answer: &Answer, change: impl FnOnce(&mut Block)) {
        answer
            .message
            .change(|answer: &mut AssistantMessage| change(&mut answer.content[self.at]));
    }
}

fn block(opened: Opened) -> Option<Block> {
    Some(match opened {
        Opened::Text { text } => Block::Text {
            text,
            text_signature: None,
        },
        Opened::Thinking { thinking } => Block::Thinking {
            thinking,
            thinking_signature: None,
        },
        Opened::RedactedThinking { data } => Block::Thinking {
            thinking: String::new(),
            thinking_signature: Some(seal(&Seal::Redacted(data))),
        },
        Opened::ToolUse { id, name } => Block::ToolCall(ToolCall::written(id, name, "")),
        Opened::Other => return None,
    })
}

fn seal(seal: &Seal) -> String {
    serde_json::to_string(seal).expect("a string is plain JSON")
}
