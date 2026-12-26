//! Anthropic's Messages API.

mod input;
mod stream;

use std::rc::Rc;

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde_json::{Value, json};

use crate::billing::{Billing, Payer};
use crate::catalog::{Catalog, Facts, Source};
use crate::events::Events;
use crate::provider::{
    Answer, CallError, Http, HttpRequest, HttpResponse, Model, Provider, Request,
};
use crate::refusal::Service;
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
        answer.billing.set(Billing {
            payer: Payer::Key,
            ..Billing::default()
        });
        let source = Source::Anthropic;
        let facts = self.catalog.facts(source, &request.model);
        let url = format!("{}/v1/messages", self.base.trim_end_matches('/'));
        let post = messages(url, &self.key, source, request, facts);
        let response = self.http.send(post).await.map_err(CallError::passing)?;
        read(response, answer, Service::Anthropic).await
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

pub(crate) async fn read(
    response: HttpResponse,
    answer: &Answer,
    service: Service,
) -> Result<(), CallError> {
    if response.status != 200 {
        return Err(service.refused(response).await);
    }
    let mut events = Events::new(response.body);
    let mut stream = stream::Reader::default();
    while let Some(event) = events.next().await.map_err(CallError::passing)? {
        let event = serde_json::from_str(&event).map_err(|error| {
            CallError::passing(format!("{} sent no event: {error}", service.name()))
        })?;
        if stream.read(event, answer, service)? {
            return Ok(());
        }
    }
    let cut = format!("{}'s stream ended before the answer did", service.name());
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
