//! Anthropic's Messages API.

mod input;
mod stream;

use std::rc::Rc;

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::catalog::{Catalog, Facts, Source};
use crate::events::Events;
use crate::provider::{
    Answer, CallError, Http, HttpRequest, HttpResponse, Model, Provider, Remedy, Request,
};
use input::Conversation;

/// Tools that change in the middle of a conversation, and what happens to thinking that no longer
/// fits what came before it.
const BETAS: &str = "inline-tools-2026-09-15,thinking-binding-controls-2026-08-01";

/// Anthropic advises to ask for the longest answer when a model writes code. The Claude models
/// attnx started with all allow 128,000. Some models on OpenCode allow less.
pub(crate) const LONGEST_ANSWER: u64 = 128_000;

#[derive(Clone)]
pub struct Anthropic {
    http: Rc<dyn Http>,
    key: String,
    catalog: Rc<Catalog>,
    base: String,
}

impl Anthropic {
    pub const VERSION: &'static str = "2026-10-21";
    pub const NAME: &'static str = Source::Anthropic.name();
    pub const BASE: &'static str = "https://api.anthropic.com";

    pub fn new(http: Rc<dyn Http>, key: impl Into<String>, catalog: Rc<Catalog>) -> Self {
        Anthropic {
            http,
            key: key.into(),
            catalog,
            base: Self::BASE.into(),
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
        let source = Source::Anthropic;
        let facts = self.catalog.facts(source, &request.model);
        let url = format!("{}/v1/messages", self.base.trim_end_matches('/'));
        let post = messages(url, &self.key, source, request, facts);
        let response = self.http.send(post).await.map_err(CallError::passing)?;
        read(response, answer).await
    }
}

pub(crate) fn messages(
    url: String,
    key: &str,
    source: Source,
    mut request: Request,
    facts: Option<&Facts>,
) -> HttpRequest {
    if let Some(facts) = facts {
        request.adapt(facts);
    }
    HttpRequest {
        url,
        headers: vec![
            ("x-api-key", key.to_owned()),
            ("anthropic-version", Anthropic::VERSION.into()),
            ("anthropic-beta", BETAS.into()),
            ("content-type", "application/json".into()),
            ("accept", "text/event-stream".into()),
        ],
        body: Some(body(&request, source, facts).to_string().into_bytes()),
    }
}

pub(crate) async fn read(response: HttpResponse, answer: &Answer) -> Result<(), CallError> {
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

impl Provider for Anthropic {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn models(&self) -> Vec<Model> {
        self.catalog.models(Source::Anthropic)
    }

    fn compact_at(&self, id: &str) -> Option<u64> {
        Some(self.catalog.facts(Source::Anthropic, id)?.compact_at())
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        self.call(request, answer).boxed_local()
    }
}

fn body(request: &Request, source: Source, facts: Option<&Facts>) -> Value {
    let Conversation {
        system,
        tools,
        messages,
    } = Conversation::of(&request.messages, source, &request.model);
    let max_tokens = facts.map_or(LONGEST_ANSWER, Facts::max_tokens);
    let mut body = json!({
        "model": request.model,
        "max_tokens": max_tokens,
        "stream": true,
        "messages": messages,
    });
    // Opus 4.5 accepts an effort, but only a budget for thinking, not adaptive thinking.
    // https://platform.claude.com/docs/en/build-with-claude/effort
    if !request.model.starts_with("claude-opus-4-5")
        && facts.is_none_or(|facts| !facts.efforts.is_empty())
    {
        body["thinking"] = json!({
            "type": "adaptive",
            "display": "summarized",
            // Claude's thinking is bound to all that came before it, and a compaction replaces that.
            "block_binding": {"prefix_mismatch_behavior": "drop_block"},
        });
    }
    let mut system = system.map(|text| json!([{"type": "text", "text": text}]));
    if request.cache && facts.is_none_or(|facts| facts.explicit_cache) {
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
