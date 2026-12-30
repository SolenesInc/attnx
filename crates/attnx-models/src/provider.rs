use std::cell::Cell;
use std::rc::Rc;

use futures::StreamExt;
use futures::future::LocalBoxFuture;
use futures::stream::LocalBoxStream;
use serde::{Deserialize, Serialize};

use crate::billing::Billing;
use crate::catalog::{Api, Facts};
use crate::growing::Growing;
use crate::message::{AssistantMessage, Message};
use crate::setup::Setup;

/// A service whose models answer conversations.
pub trait Provider {
    /// Names the provider in stored messages, so it can never change.
    fn name(&self) -> &str;

    /// The models that a person can choose from, first the one to start with. A request can name
    /// another one.
    fn models(&self) -> Vec<Model>;

    /// Whether this provider currently has credentials configured to answer requests.
    fn available(&self) -> Result<(), String> {
        Ok(())
    }

    /// Also for a model in a saved conversation that is no longer offered.
    fn compact_at(&self, id: &str) -> Option<u64> {
        self.models()
            .into_iter()
            .filter(|model| model.id == id)
            .map(|model| model.compact_at)
            .min()
    }

    /// Writes the model's answer into `answer` while it streams in, and returns once it is whole.
    /// Dropping the future ends the call.
    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>>;
}

impl<P: Provider + ?Sized> Provider for Rc<P> {
    fn name(&self) -> &str {
        (**self).name()
    }

    fn models(&self) -> Vec<Model> {
        (**self).models()
    }

    fn available(&self) -> Result<(), String> {
        (**self).available()
    }

    fn compact_at(&self, id: &str) -> Option<u64> {
        (**self).compact_at(id)
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        (**self).answer(request, answer)
    }
}

/// US dollars for a million tokens.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Price {
    pub input: f64,
    pub output: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Model {
    pub id: String,
    pub name: String,
    /// The most tokens that a request and its answer have together.
    pub context_window: u64,
    /// A conversation that takes up more tokens is compacted before the model is asked again.
    pub compact_at: u64,
    /// How hard the model can think, from the least to the most, in the provider's own words.
    pub efforts: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<Price>,
    /// Whether to show this model behind “More models”.
    #[serde(default)]
    pub more: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    pub model: String,
    /// How hard the model thinks, in the provider's own words. Without it the provider decides.
    pub effort: Option<String>,
    pub messages: Vec<Message>,
    /// Identifies the conversation, also on a request to compact it.
    pub session: String,
    /// Whether a later request can start as this one does.
    pub cache: bool,
}

impl Request {
    pub fn cache_key(&self) -> Option<&str> {
        self.cache.then_some(&self.session)
    }

    /// Some APIs take one setup at the front. Others accept new words but no new tools inline.
    /// Change the request, never the history that another model may see later.
    pub(crate) fn adapt(&mut self, facts: &Facts) {
        if facts.efforts.is_empty() {
            self.effort = None;
        }
        if !facts.system_updates {
            let setup = Setup::of(&self.messages);
            self.messages
                .retain(|message| !matches!(message, Message::System(_)));
            if let Some(first) = Setup::default().change_to(&setup, 0) {
                self.messages.insert(0, Message::System(first));
            }
        } else if facts.api == Api::Messages && !facts.tool_updates {
            let tools = Setup::of(&self.messages).tools.into_values().collect();
            let mut first = Some(tools);
            for message in &mut self.messages {
                if let Message::System(change) = message {
                    change.tools_added = first.take().unwrap_or_default();
                    change.tools_removed.clear();
                }
            }
        }
    }
}

/// Why a call has no whole answer.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct CallError {
    pub message: String,
    pub remedy: Remedy,
}

/// What can make a call succeed that failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Remedy {
    /// The same call would fail again.
    None,
    /// To make the same call again, after at least so many milliseconds.
    Wait(u64),
    /// A rate limit that may pass after this many milliseconds.
    RateLimit(u64),
    /// To send less. The conversation is longer than the model can read.
    Shorten,
    /// To sign in, or to give another key. The provider does not know who asks.
    SignIn,
    /// To give a different API key. A missing key is not a refused one.
    KeyRefused,
    /// To wait for a plan or budget to reset, not to retry this request.
    Limit(Option<Reset>),
    /// To add credit.
    NoCredit,
    /// To choose another model.
    NotOffered,
}

/// When a spending or usage limit resets, in milliseconds since 1970 or from the refusal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reset {
    At(u64),
    After(u64),
}

impl CallError {
    /// The same call would fail again.
    pub fn lasting(message: impl Into<String>) -> Self {
        CallError::new(message, Remedy::None)
    }

    /// Someone has to sign in first.
    pub fn signed_out(message: impl Into<String>) -> Self {
        CallError::new(message, Remedy::SignIn)
    }

    /// The same call can succeed later.
    pub fn passing(message: impl Into<String>) -> Self {
        CallError::new(message, Remedy::Wait(0))
    }

    pub fn new(message: impl Into<String>, remedy: Remedy) -> Self {
        let message = message.into();
        CallError { message, remedy }
    }
}

/// An answer that streams in. The provider writes it, and the host looks at it meanwhile.
pub struct Answer {
    pub message: Growing<AssistantMessage>,
    /// A change here is not a new piece of the answer and does not wake the reader.
    pub billing: Cell<Billing>,
}

impl Answer {
    pub fn new(message: AssistantMessage) -> Self {
        Answer {
            message: Growing::new(message),
            billing: Cell::default(),
        }
    }
}

/// Sends requests for the providers.
pub trait Http {
    /// Returns once the status and the headers are there. An error says why there are none.
    fn send(&self, request: HttpRequest) -> LocalBoxFuture<'_, Result<HttpResponse, String>>;
}

pub struct HttpRequest {
    pub url: String,
    pub headers: Vec<(&'static str, String)>,
    /// Goes with POST. A request without one is a GET.
    pub body: Option<Vec<u8>>,
}

pub struct HttpResponse {
    pub status: u16,
    /// With names in lower case.
    pub headers: Vec<(String, String)>,
    pub body: LocalBoxStream<'static, Result<Vec<u8>, String>>,
}

impl HttpResponse {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        let mut headers = self.headers.iter();
        let (_, value) = headers.find(|(known, _)| known == name)?;
        Some(value.trim())
    }

    /// The milliseconds that the headers ask to wait.
    pub(crate) fn retry_after(&self) -> u64 {
        let number = |name| self.header(name)?.parse::<f64>().ok();
        let milliseconds = number("retry-after-ms");
        let milliseconds = milliseconds.or_else(|| Some(number("retry-after")? * 1000.0));
        milliseconds.unwrap_or(0.0) as u64
    }

    /// The body, or what came of it.
    pub(crate) async fn whole_body(&mut self) -> Vec<u8> {
        let mut body = Vec::new();
        while let Some(Ok(more)) = self.body.next().await {
            body.extend(more);
        }
        body
    }
}
