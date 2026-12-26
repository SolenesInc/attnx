use std::cell::{Ref, RefCell};
use std::collections::VecDeque;
use std::future::pending;

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde_json::Value;

use crate::message::{Block, ToolCall, Usage};
use crate::provider::{Answer, CallError, Model, Provider, Request};

/// A provider for tests that answers from a list.
#[derive(Default)]
pub struct Scripted {
    turns: RefCell<VecDeque<Turn>>,
    requests: RefCell<Vec<Request>>,
}

/// One answer of a script, and how it ends.
#[derive(Clone, Debug, Default)]
pub struct Turn {
    blocks: Vec<Block>,
    usage: Usage,
    end: End,
}

#[derive(Clone, Debug, Default)]
enum End {
    #[default]
    Whole,
    CutShort,
    Never,
    Failed(CallError),
}

impl Scripted {
    pub const NAME: &'static str = "scripted";

    pub fn new(turns: impl IntoIterator<Item = Turn>) -> Self {
        Scripted {
            turns: RefCell::new(turns.into_iter().collect()),
            requests: RefCell::default(),
        }
    }

    /// Makes the script longer, for a turn that depends on what came before.
    pub fn add(&self, turns: impl IntoIterator<Item = Turn>) {
        self.turns.borrow_mut().extend(turns);
    }

    /// The requests that came in, oldest first.
    pub fn requests(&self) -> Ref<'_, Vec<Request>> {
        self.requests.borrow()
    }
}

impl Turn {
    pub fn say(text: &str) -> Self {
        Turn::default().and_say(text)
    }

    pub fn call(id: &str, tool: &str, arguments: Value) -> Self {
        Turn::default().and_call(id, tool, arguments)
    }

    pub fn think(text: &str) -> Self {
        Turn::default().and(Block::Thinking {
            thinking: text.into(),
            thinking_signature: None,
        })
    }

    pub fn and_say(self, text: &str) -> Self {
        self.and(Block::Text {
            text: text.into(),
            text_signature: None,
        })
    }

    /// Arguments that are no object count as ones that the provider could not read.
    pub fn and_call(self, id: &str, tool: &str, arguments: Value) -> Self {
        let (arguments, arguments_error) = match arguments {
            Value::Object(arguments) => (arguments, None),
            other => (Default::default(), Some(format!("no JSON object: {other}"))),
        };
        self.and(Block::ToolCall(ToolCall {
            id: id.into(),
            name: tool.into(),
            arguments,
            arguments_error,
        }))
    }

    fn and(mut self, block: Block) -> Self {
        self.blocks.push(block);
        self
    }

    pub fn using(self, usage: Usage) -> Self {
        Turn { usage, ..self }
    }

    /// The answer reaches the most tokens that it may have.
    pub fn cut_short(self) -> Self {
        let end = End::CutShort;
        Turn { end, ..self }
    }

    /// The answer stops coming, and the call goes on.
    pub fn and_hang(self) -> Self {
        let end = End::Never;
        Turn { end, ..self }
    }

    pub fn and_fail(self, error: CallError) -> Self {
        let end = End::Failed(error);
        Turn { end, ..self }
    }
}

impl Provider for Scripted {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn models(&self) -> Vec<Model> {
        vec![Model {
            id: "one".into(),
            name: "One".into(),
            price: None,
            more: false,
            context_window: 100_000,
            compact_at: 50_000,
            efforts: vec!["low".into(), "high".into()],
        }]
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        async move {
            self.requests.borrow_mut().push(request);
            let turn = self.turns.borrow_mut().pop_front();
            let Turn { blocks, usage, end } =
                turn.ok_or_else(|| CallError::lasting("the script has ended"))?;
            for block in blocks {
                answer.message.change(|message| message.content.push(block));
            }
            match end {
                End::Never => pending().await,
                End::Failed(error) => Err(error),
                End::Whole | End::CutShort => {
                    answer.message.change(|message| {
                        message.usage = usage;
                        message.finish(matches!(end, End::CutShort));
                    });
                    Ok(())
                }
            }
        }
        .boxed_local()
    }
}
