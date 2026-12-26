//! One OpenCode key. The stored prefix chooses which plan pays and which facts apply.

use std::rc::Rc;

use futures::FutureExt;
use futures::future::LocalBoxFuture;

use crate::catalog::{Api, Catalog, Source};
use crate::provider::{Answer, CallError, Http, Model, Provider, Request};
use crate::refusal::Service;
use crate::{Remedy, anthropic, openai};

#[derive(Clone)]
pub struct OpenCode {
    http: Rc<dyn Http>,
    key: String,
    catalog: Rc<Catalog>,
    source: Source,
    root: String,
}

impl OpenCode {
    pub const ROOT: &'static str = "https://opencode.ai";
    pub const USER_AGENT: &'static str = concat!("attnx/", env!("CARGO_PKG_VERSION"));

    /// Pay as you go, from the OpenCode balance.
    pub fn new(http: Rc<dyn Http>, key: impl Into<String>, catalog: Rc<Catalog>) -> Self {
        Self {
            http,
            key: key.into(),
            catalog,
            source: Source::OpenCode,
            root: Self::ROOT.into(),
        }
    }

    /// The same key on OpenCode Go.
    pub fn go(self) -> Self {
        Self {
            source: Source::OpenCodeGo,
            ..self
        }
    }

    pub fn at(self, root: impl Into<String>) -> Self {
        Self {
            root: root.into(),
            ..self
        }
    }

    pub fn base(root: &str, source: Source) -> String {
        let go = if source == Source::OpenCodeGo {
            "/go"
        } else {
            ""
        };
        format!("{}/inference{go}", root.trim_end_matches('/'))
    }

    async fn call(&self, request: Request, answer: &Answer) -> Result<(), CallError> {
        let source = self.source;
        let Some(facts) = self.catalog.facts(source, &request.model) else {
            return Err(CallError::new(
                format!("OpenCode does not offer {}/{}.", self.name(), request.model),
                Remedy::NotOffered,
            ));
        };
        let base = Self::base(&self.root, source);
        let session = request.session.clone();
        let mut post = match facts.api {
            Api::Responses => {
                let url = format!("{base}/openai/v1/responses");
                openai::responses(url, &self.key, source, request, Some(facts))
            }
            Api::Messages => {
                let url = format!("{base}/anthropic/v1/messages");
                let mut post = anthropic::messages(url, &self.key, source, request, Some(facts));
                post.headers
                    .push(("authorization", format!("Bearer {}", self.key)));
                post
            }
        };
        post.headers.extend([
            ("user-agent", Self::USER_AGENT.into()),
            ("x-opencode-session", session),
        ]);
        let response = self.http.send(post).await.map_err(CallError::passing)?;
        match facts.api {
            Api::Responses => openai::read(response, answer, Service::OpenCode).await,
            Api::Messages => anthropic::read(response, answer, Service::OpenCode).await,
        }
    }
}

impl Provider for OpenCode {
    fn name(&self) -> &str {
        self.source.name()
    }

    fn models(&self) -> Vec<Model> {
        self.catalog.models(self.source)
    }

    fn compact_at(&self, id: &str) -> Option<u64> {
        Some(self.catalog.facts(self.source, id)?.compact_at())
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        self.call(request, answer).boxed_local()
    }
}
