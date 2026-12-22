//! OpenAI's Responses API.

mod input;
mod stream;

use std::rc::Rc;

use futures::future::LocalBoxFuture;
use futures::{FutureExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::events::Events;
use crate::provider::{
    Answer, CallError, Http, HttpRequest, HttpResponse, Model, Provider, Request,
};
use crate::setup::Setup;

/// Codes of errors that the same request would meet again.
const LASTING: [&str; 6] = [
    "context_length_exceeded",
    "insufficient_quota",
    "usage_limit_reached",
    "usage_not_included",
    "invalid_prompt",
    "cyber_policy",
];

/// As https://developers.openai.com/api/docs/models has them on 2026-12-22. OpenAI's list of models
/// for programs has only their IDs.
const MODELS: [(&str, &str, &[&str]); 4] = [
    ("gpt-6.3-astra", "GPT-6.3 Astra", &ALWAYS_THINKS),
    ("gpt-6.2-sol", "GPT-6.2 Sol", &ALWAYS_THINKS),
    ("gpt-6.1-terra", "GPT-6.1 Terra", &CAN_SKIP_THINKING),
    ("gpt-6-luna", "GPT-6 Luna", &CAN_SKIP_THINKING),
];
const ALWAYS_THINKS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];
const CAN_SKIP_THINKING: [&str; 6] = ["none", "low", "medium", "high", "xhigh", "max"];
/// The same for each of them.
const CONTEXT_WINDOW: u64 = 1_050_000;

#[derive(Clone)]
pub struct OpenAi {
    http: Rc<dyn Http>,
    key: String,
    base: String,
}

impl OpenAi {
    pub const NAME: &'static str = "openai";

    pub fn new(http: Rc<dyn Http>, key: impl Into<String>) -> Self {
        OpenAi {
            http,
            key: key.into(),
            base: "https://api.openai.com/v1".into(),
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
        let sent = self.http.post(HttpRequest {
            url: format!("{}/responses", self.base.trim_end_matches('/')),
            headers: vec![
                ("authorization", format!("Bearer {}", self.key)),
                ("content-type", "application/json".into()),
                ("accept", "text/event-stream".into()),
            ],
            body: body(&request).to_string().into_bytes(),
        });
        let response = sent.await.map_err(CallError::passing)?;
        if response.status != 200 {
            return Err(refused(response).await);
        }
        let mut events = Events::new(response.body);
        let mut stream = stream::Reader::default();
        while let Some(event) = events.next().await.map_err(CallError::passing)? {
            let event = serde_json::from_str(&event)
                .map_err(|error| CallError::passing(format!("OpenAI sent no event: {error}")))?;
            if stream.read(event, answer)? {
                return Ok(());
            }
        }
        let cut = "OpenAI's stream ended before the answer did";
        Err(CallError::passing(cut))
    }
}

impl Provider for OpenAi {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn models(&self) -> Vec<Model> {
        let models = MODELS.iter().map(|(id, name, efforts)| Model {
            id: (*id).into(),
            name: (*name).into(),
            context_window: CONTEXT_WINDOW,
            efforts: efforts.iter().copied().map(Into::into).collect(),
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
    let setup = Setup::of(&request.messages);
    let tools = setup.tools.values().map(|tool| {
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
        "instructions": setup.instructions(),
        "input": input::items(&request.messages, &request.model),
        "tools": tools.collect::<Vec<_>>(),
        "tool_choice": "auto",
        "parallel_tool_calls": true,
        "reasoning": {"summary": "auto"},
        "include": ["reasoning.encrypted_content"],
        "prompt_cache_key": request.cache_key,
        "store": false,
        "stream": true,
    });
    if let Some(effort) = &request.effort {
        body["reasoning"]["effort"] = json!(effort);
    }
    body
}

/// An error as OpenAI describes it, in the body of a response or in its stream.
#[derive(Debug, Default, Deserialize)]
struct Reported {
    code: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    message: Option<String>,
}

impl Reported {
    fn lasting(&self) -> bool {
        let names = [&self.code, &self.kind];
        let mut names = names.into_iter().flatten();
        names.any(|name| LASTING.contains(&name.as_str()))
    }

    fn describe(&self, otherwise: &str) -> String {
        let message = self.message.as_deref().unwrap_or(otherwise);
        match self.code.as_ref().or(self.kind.as_ref()) {
            Some(code) => format!("OpenAI: {message} ({code})"),
            None => format!("OpenAI: {message}"),
        }
    }

    /// The error of a stream that had begun.
    fn in_stream(&self) -> CallError {
        let message = self.describe("the answer failed");
        match self.lasting() {
            true => CallError::lasting(message),
            false => CallError::passing(message),
        }
    }
}

async fn refused(mut response: HttpResponse) -> CallError {
    #[derive(Deserialize)]
    struct Body {
        error: Reported,
    }
    let mut body = Vec::new();
    while let Some(Ok(more)) = response.body.next().await {
        body.extend(more);
    }
    let status = response.status;
    let reported =
        serde_json::from_slice(&body).map_or_else(|_| Reported::default(), |body: Body| body.error);
    let can_pass = matches!(status, 408 | 409 | 429 | 500..) && !reported.lasting();
    CallError {
        message: reported.describe(&format!("the request was refused with status {status}")),
        retry_after: can_pass.then(|| retry_after(&response.headers)),
    }
}

/// The milliseconds that the headers ask to wait.
fn retry_after(headers: &[(String, String)]) -> u64 {
    let number = |name: &str| {
        let (_, value) = headers.iter().find(|(known, _)| known == name)?;
        value.trim().parse::<f64>().ok()
    };
    let milliseconds = number("retry-after-ms");
    let milliseconds = milliseconds.or_else(|| Some(number("retry-after")? * 1000.0));
    milliseconds.unwrap_or(0.0) as u64
}
