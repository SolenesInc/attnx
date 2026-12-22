use std::rc::Rc;

use futures::future::LocalBoxFuture;
use futures::stream::LocalBoxStream;
use serde::{Deserialize, Serialize};

use crate::growing::Growing;
use crate::message::{AssistantMessage, Message};

/// A service whose models answer conversations.
pub trait Provider {
    /// Names the provider in stored messages, so it can never change.
    fn name(&self) -> &str;

    /// The models that a person can choose from, first the one to start with. A request can name
    /// another one.
    fn models(&self) -> Vec<Model>;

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

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        (**self).answer(request, answer)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Model {
    pub id: String,
    pub name: String,
    /// The most tokens that a request and its answer have together.
    pub context_window: u64,
    /// How hard the model can think, from the least to the most, in the provider's own words.
    pub efforts: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    pub model: String,
    /// How hard the model thinks, in the provider's own words. Without it the provider decides.
    pub effort: Option<String>,
    pub messages: Vec<Message>,
    /// Is the same for all requests of a conversation, so that the provider can find the work that
    /// it did for the ones before.
    pub cache_key: String,
}

/// Why a call has no whole answer.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct CallError {
    pub message: String,
    /// The milliseconds to wait at least before the same call can succeed. None when it cannot.
    pub retry_after: Option<u64>,
}

impl CallError {
    /// The same call would fail again.
    pub fn lasting(message: impl Into<String>) -> Self {
        CallError {
            message: message.into(),
            retry_after: None,
        }
    }

    /// The same call can succeed later.
    pub fn passing(message: impl Into<String>) -> Self {
        CallError {
            message: message.into(),
            retry_after: Some(0),
        }
    }
}

/// An answer that streams in. The provider writes it, and the host looks at it meanwhile.
pub type Answer = Growing<AssistantMessage>;

/// Sends requests for the providers.
pub trait Http {
    /// Returns once the status and the headers are there. An error says why there are none.
    fn post(&self, request: HttpRequest) -> LocalBoxFuture<'_, Result<HttpResponse, String>>;
}

pub struct HttpRequest {
    pub url: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
}

pub struct HttpResponse {
    pub status: u16,
    /// With names in lower case.
    pub headers: Vec<(String, String)>,
    pub body: LocalBoxStream<'static, Result<Vec<u8>, String>>,
}
