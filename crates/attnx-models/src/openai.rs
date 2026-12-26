//! OpenAI's Responses API.

pub mod chatgpt;
mod input;
mod stream;

use std::rc::Rc;

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use ruzstd::encoding::{CompressionLevel, compress_to_vec};
use serde_json::{Map, Value, json};

use crate::billing::{Billing, Payer};
use crate::catalog::{Catalog, Facts, Source};
use crate::events::Events;
use crate::provider::{
    Answer, CallError, Http, HttpRequest, HttpResponse, Model, Provider, Request,
};
use crate::refusal::Service;
use crate::setup::Setup;

/// The status for a request with a key or a token that OpenAI does not know.
const UNKNOWN: u16 = 401;

/// Has GPT-6.3 Astra work for as long as a task asks for. Only a plan offers it here: on a key it needs
/// OpenAI's own clock (https://developers.openai.com/api/docs/guides/persistent-reasoning), which a plan
/// refuses.
pub const PERSISTENT: &str = "persistent";

/// The ChatGPT plan of a person who has signed in with `chatgpt::ChatGpt`.
pub trait Plan {
    /// An access token that is good for the next request. It is another one than `refused`, which
    /// OpenAI did not take.
    fn token<'a>(
        &'a self,
        refused: Option<&'a str>,
    ) -> LocalBoxFuture<'a, Result<String, CallError>>;

    /// The models that the account can use. When it is empty, attnx offers those it knows.
    fn models(&self) -> Vec<Model>;
}

#[derive(Clone)]
enum Access {
    Key(String),
    Plan(Rc<dyn Plan>),
}

#[derive(Clone)]
pub struct OpenAi {
    http: Rc<dyn Http>,
    payer: Access,
    catalog: Rc<Catalog>,
    base: String,
}

impl OpenAi {
    pub const NAME: &'static str = Source::OpenAi.name();
    pub const BASE: &'static str = "https://api.openai.com/v1";

    pub fn new(http: Rc<dyn Http>, key: impl Into<String>, catalog: Rc<Catalog>) -> Self {
        OpenAi::paid_by(Access::Key(key.into()), http, catalog)
    }

    /// Has the models answer on a person's ChatGPT plan.
    pub fn on_plan(http: Rc<dyn Http>, plan: Rc<dyn Plan>, catalog: Rc<Catalog>) -> Self {
        OpenAi::paid_by(Access::Plan(plan), http, catalog)
    }

    fn paid_by(payer: Access, http: Rc<dyn Http>, catalog: Rc<Catalog>) -> Self {
        OpenAi {
            http,
            payer,
            catalog,
            base: Self::BASE.into(),
        }
    }

    /// Calls another service that speaks the same API.
    pub fn at(self, base: impl Into<String>) -> Self {
        OpenAi {
            base: base.into(),
            ..self
        }
    }

    async fn call(&self, request: Request, answer: &Answer) -> Result<(), CallError> {
        let (service, payer) = match self.payer {
            Access::Key(_) => (Service::OpenAi, Payer::Key),
            Access::Plan(_) => (Service::ChatGpt, Payer::Plan),
        };
        answer.billing.set(Billing {
            payer,
            ..Billing::default()
        });
        let response = match &self.payer {
            Access::Key(key) => {
                let facts = self.catalog.facts(Source::OpenAi, &request.model);
                let url = format!("{}/responses", self.base.trim_end_matches('/'));
                let post = responses(url, key, Source::OpenAi, request, facts);
                self.http.send(post).await.map_err(CallError::passing)?
            }
            Access::Plan(plan) => {
                // A plan takes no more than 1 MiB as it is, and compressed it takes more
                // (`chatgpt.ts` in opencode).
                let mut headers = vec![("content-encoding", "zstd".into())];
                // The plan's cache goes by it (`responses_session_id` in Codex's `client.rs`).
                headers.extend(
                    request
                        .cache_key()
                        .map(|key| ("session-id", key.to_owned())),
                );
                let body = body_on_plan(&request).to_string();
                let body = compress_to_vec(body.as_bytes(), CompressionLevel::Fastest);
                let send = |token: &str, headers, body| {
                    let url = format!("{}/responses", self.base.trim_end_matches('/'));
                    self.http.send(post(url, token, headers, body))
                };
                let token = plan.token(None).await?;
                let response = send(&token, headers.clone(), body.clone())
                    .await
                    .map_err(CallError::passing)?;
                if response.status == UNKNOWN {
                    let another = plan.token(Some(&token)).await?;
                    send(&another, headers, body)
                        .await
                        .map_err(CallError::passing)?
                } else {
                    response
                }
            }
        };
        read(response, answer, service).await
    }
}

pub(crate) fn responses(
    url: String,
    key: &str,
    source: Source,
    mut request: Request,
    facts: Option<&Facts>,
) -> HttpRequest {
    if let Some(facts) = facts {
        request.adapt(facts);
    }
    let explicit = source == Source::OpenAi && facts.is_some_and(|facts| facts.explicit_cache);
    let body = body(&request, source, explicit).to_string().into_bytes();
    post(url, key, vec![], body)
}

fn post(
    url: String,
    key: &str,
    mut headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
) -> HttpRequest {
    headers.extend([
        ("authorization", format!("Bearer {key}")),
        ("content-type", "application/json".into()),
        ("accept", "text/event-stream".into()),
    ]);
    HttpRequest {
        url,
        headers,
        body: Some(body),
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

impl Provider for OpenAi {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn models(&self) -> Vec<Model> {
        let Access::Plan(plan) = &self.payer else {
            return self.catalog.models(Source::OpenAi);
        };
        let models = plan.models();
        if !models.is_empty() {
            return models;
        }
        // If the account's list failed, keep the four known plan models of attnx 0.1.6.
        // A key's list neither grants nor takes away access on a plan.
        let mut shipped = Catalog::shipped().models(Source::OpenAi);
        let known = [
            "gpt-6.1-terra",
            "gpt-6.3-astra",
            "gpt-6.2-sol",
            "gpt-6-luna",
        ];
        shipped.retain(|model| known.contains(&model.id.as_str()));
        for model in &mut shipped {
            model.price = None;
        }
        shipped
    }

    fn compact_at(&self, id: &str) -> Option<u64> {
        if matches!(self.payer, Access::Plan(_))
            && let Some(model) = self.models().iter().find(|model| model.id == id)
        {
            return Some(model.compact_at);
        }
        Some(self.catalog.facts(Source::OpenAi, id)?.compact_at())
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        self.call(request, answer).boxed_local()
    }
}

/// A plan takes tools only as part of the input, and knows no options for its cache.
/// https://developers.openai.com/siwc/token-sharing-open-source/preview-limitations
fn body_on_plan(request: &Request) -> Value {
    let mut body = body(request, Source::OpenAi, false);
    let fields = body.as_object_mut().expect("the body is an object");
    let tools = fields.shift_remove("tools").unwrap_or_default();
    if tools.as_array().is_some_and(|tools| !tools.is_empty()) {
        let tools = json!({"type": "additional_tools", "role": "developer", "tools": tools});
        let input = body["input"].as_array_mut().expect("the input is a list");
        input.insert(0, tools);
    }
    if request.effort.as_deref() == Some(PERSISTENT) {
        // The word for it in a request (`reasoning_effort.rs` in Codex).
        body["reasoning"]["effort"] = json!("disabled");
    }
    body
}

fn body(request: &Request, source: Source, explicit_cache: bool) -> Value {
    let tools = Setup::of(&request.messages)
        .tools
        .into_values()
        .map(|mut tool| {
            complete(&mut tool.parameters);
            json!({
                "type": "function",
                "name": tool.name,
                "description": tool.description,
                "parameters": tool.parameters,
                "strict": false,
            })
        });
    let mut body = json!({
        "model": request.model,
        "input": input::items(&request.messages, source, &request.model),
        "tools": tools.collect::<Vec<_>>(),
        "tool_choice": "auto",
        "parallel_tool_calls": true,
        "reasoning": {"summary": "auto"},
        "include": ["reasoning.encrypted_content"],
        "store": false,
        "stream": true,
    });
    match request.cache_key() {
        Some(key) => body["prompt_cache_key"] = json!(key),
        // OpenAI asks a quarter more for input that it keeps. Models before GPT-5.6 do not, and
        // know no such option.
        None if explicit_cache => body["prompt_cache_options"] = json!({"mode": "explicit"}),
        None => {}
    }
    if let Some(effort) = &request.effort {
        body["reasoning"]["effort"] = json!(effort);
    }
    body
}

/// Adds what OpenAI asks of every JSON Schema, and the standard does not. OpenAI refuses the whole
/// request when one tool lacks it. Codex adds the same (`sanitize_json_schema`).
fn complete(schema: &mut Value) {
    match schema {
        Value::Object(map) => {
            let is = |map: &Map<String, Value>, kind: &str| match map.get("type") {
                Some(Value::Array(kinds)) => kinds.iter().any(|other| other == kind),
                Some(other) => other == kind,
                None => false,
            };
            for (kind, member) in [("object", "properties"), ("array", "items")] {
                if is(map, kind) && !map.contains_key(member) {
                    map.insert(member.into(), json!({}));
                }
            }
            for (keyword, value) in map {
                match keyword.as_str() {
                    "properties" | "patternProperties" | "dependentSchemas" | "$defs"
                    | "definitions" => {
                        let named = value.as_object_mut().into_iter();
                        named.flat_map(Map::values_mut).for_each(complete);
                    }
                    "items"
                    | "prefixItems"
                    | "additionalItems"
                    | "additionalProperties"
                    | "unevaluatedItems"
                    | "unevaluatedProperties"
                    | "contains"
                    | "propertyNames"
                    | "anyOf"
                    | "oneOf"
                    | "allOf"
                    | "not"
                    | "if"
                    | "then"
                    | "else" => complete(value),
                    // Any other holds values, which stay as they are.
                    _ => {}
                }
            }
        }
        Value::Array(schemas) => schemas.iter_mut().for_each(complete),
        _ => {}
    }
}
