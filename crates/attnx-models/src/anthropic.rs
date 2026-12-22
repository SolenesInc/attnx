//! Anthropic's Messages API.

mod input;
mod stream;

use std::rc::Rc;

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::events::Events;
use crate::provider::{
    Answer, CallError, Http, HttpRequest, HttpResponse, Model, Provider, Remedy, Request,
};
use input::Conversation;

const VERSION: &str = "2026-10-21";
/// Tools that change in the middle of a conversation, and what happens to thinking that no longer
/// fits what came before it.
const BETAS: &str = "inline-tools-2026-09-15,thinking-binding-controls-2026-08-01";

/// The most tokens that an answer has together with its thinking, which is the same for each model
/// here. Anthropic advises to ask for all of it when a model writes code.
const LONGEST_ANSWER: u64 = 128_000;
/// The same for each model here.
const CONTEXT_WINDOW: u64 = 1_000_000;
/// Each token costs the same up to the end of the window, so only the longest answer has to fit.
const COMPACT_AT: u64 = CONTEXT_WINDOW - LONGEST_ANSWER;
/// A longer request to Claude Haiku 5.5 costs five times as much, and so does its answer.
const COMPACT_HAIKU_AT: u64 = 100_000;
/// As https://platform.claude.com/docs/en/models/overview and its pages on prices and effort have
/// them on 2026-12-22.
const MODELS: [(&str, &str, u64); 4] = [
    ("claude-opus-5-6", "Claude Opus 5.6", COMPACT_AT),
    ("claude-fable-5-2", "Claude Fable 5.2", COMPACT_AT),
    ("claude-sonnet-5-6", "Claude Sonnet 5.6", COMPACT_AT),
    ("claude-haiku-5-5", "Claude Haiku 5.5", COMPACT_HAIKU_AT),
];
const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

#[derive(Clone)]
pub struct Anthropic {
    http: Rc<dyn Http>,
    key: String,
    base: String,
}

impl Anthropic {
    pub const NAME: &'static str = "anthropic";

    pub fn new(http: Rc<dyn Http>, key: impl Into<String>) -> Self {
        Anthropic {
            http,
            key: key.into(),
            base: "https://api.anthropic.com".into(),
        }
    }

    /// Calls another service that speaks the same API.
    pub fn at(self, base: impl Into<String>) -> Self {
        Anthropic {
            base: base.into(),
            ..self
        }
    }

    async fn call(&self, request: Request, answer: &Answer) -> Result<(), CallError> {
        let sent = self.http.send(HttpRequest {
            url: format!("{}/v1/messages", self.base.trim_end_matches('/')),
            headers: vec![
                ("x-api-key", self.key.clone()),
                ("anthropic-version", VERSION.into()),
                ("anthropic-beta", BETAS.into()),
                ("content-type", "application/json".into()),
                ("accept", "text/event-stream".into()),
            ],
            body: Some(body(&request).to_string().into_bytes()),
        });
        let response = sent.await.map_err(CallError::passing)?;
        if response.status != 200 {
            return Err(refused(response).await);
        }
        let mut events = Events::new(response.body);
        let mut stream = stream::Reader::default();
        while let Some(event) = events.next().await.map_err(CallError::passing)? {
            let event = serde_json::from_str(&event)
                .map_err(|error| CallError::passing(format!("Anthropic sent no event: {error}")))?;
            if stream.read(event, answer)? {
                return Ok(());
            }
        }
        let cut = "Anthropic's stream ended before the answer did";
        Err(CallError::passing(cut))
    }
}

impl Provider for Anthropic {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn models(&self) -> Vec<Model> {
        let models = MODELS.iter().map(|(id, name, compact_at)| Model {
            id: (*id).into(),
            name: (*name).into(),
            context_window: CONTEXT_WINDOW,
            compact_at: *compact_at,
            efforts: EFFORTS.into_iter().map(Into::into).collect(),
        });
        models.collect()
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        self.call(request, answer).boxed_local()
    }
}

fn body(request: &Request) -> Value {
    let Conversation {
        system,
        tools,
        messages,
    } = Conversation::of(&request.messages);
    let mut body = json!({
        "model": request.model,
        "max_tokens": LONGEST_ANSWER,
        "stream": true,
        "messages": messages,
        "thinking": {
            "type": "adaptive",
            "display": "summarized",
            // Claude's thinking is bound to all that came before it, and a compaction replaces that.
            "block_binding": {"prefix_mismatch_behavior": "drop_block"},
        },
    });
    let mut system = system.map(|text| json!([{"type": "text", "text": text}]));
    if request.cache_key.is_some() {
        let kept = json!({"type": "ephemeral"});
        // Conversations that start in the same way share what is kept up to here.
        if let Some(system) = &mut system {
            system[0]["cache_control"] = kept.clone();
        }
        body["cache_control"] = kept;
    }
    if let Some(system) = system {
        body["system"] = system;
    }
    if !tools.is_empty() {
        body["tools"] = json!(tools);
    }
    if let Some(effort) = &request.effort {
        body["output_config"] = json!({"effort": effort});
    }
    body
}

/// An error as Anthropic describes it, in the body of a response or in its stream.
#[derive(Debug, Default, Deserialize)]
struct Reported {
    #[serde(rename = "type")]
    kind: Option<String>,
    message: Option<String>,
    details: Option<Details>,
}

#[derive(Debug, Deserialize)]
struct Details {
    error_code: Option<String>,
}

impl Reported {
    /// What helps, when `otherwise` helps against an error that attnx does not know.
    fn remedy(&self, otherwise: Remedy) -> Remedy {
        let code = self
            .details
            .as_ref()
            .and_then(|more| more.error_code.as_ref());
        // Nothing but its words tells this error from other bad requests. Were they to change, the
        // person would read them, and could still have the conversation compacted.
        let is_too_long = |words: &String| words.contains("prompt is too long");
        match () {
            () if self.message.as_ref().is_some_and(is_too_long) => Remedy::Shorten,
            () if self.kind.as_deref() == Some("request_too_large") => Remedy::Shorten,
            () if code.is_some_and(|code| code == "enforced_spend_limit_reached") => Remedy::None,
            () => otherwise,
        }
    }

    fn describe(&self, otherwise: &str) -> String {
        let message = self.message.as_deref().unwrap_or(otherwise);
        match &self.kind {
            Some(kind) => format!("Anthropic: {message} ({kind})"),
            None => format!("Anthropic: {message}"),
        }
    }

    /// The error of a stream that had begun.
    fn in_stream(&self) -> CallError {
        let message = self.describe("the answer failed");
        CallError::new(message, self.remedy(Remedy::Wait(0)))
    }
}

async fn refused(mut response: HttpResponse) -> CallError {
    #[derive(Deserialize)]
    struct Body {
        error: Reported,
    }
    let body = response.whole_body().await;
    let reported =
        serde_json::from_slice(&body).map_or_else(|_| Reported::default(), |body: Body| body.error);
    let status = response.status;
    let can_pass = match response.header("x-should-retry") {
        Some("true") => true,
        Some("false") => false,
        _ => matches!(status, 408 | 409 | 429 | 500..),
    };
    let otherwise = match can_pass {
        true => Remedy::Wait(response.retry_after()),
        false if status == 401 => Remedy::SignIn,
        false => Remedy::None,
    };
    let message = reported.describe(&format!("the request was refused with status {status}"));
    CallError::new(message, reported.remedy(otherwise))
}
