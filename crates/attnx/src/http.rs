use std::error::Error;
use std::time::Duration;

use attnx_models::{Http, HttpRequest, HttpResponse, Source};
use futures::future::LocalBoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt, stream};

/// How long a provider may stay silent. Codex waits as long for the next event of an answer
/// (`DEFAULT_STREAM_IDLE_TIMEOUT_MS` in its `model-provider-info`).
const LONGEST_SILENCE: Duration = Duration::from_secs(300);

/// How long to wait for account or catalog data. OpenAI refused a wrong token within 0.2 s on
/// 2026-12-23.
const LONGEST_METADATA: Duration = Duration::from_secs(30);

pub struct Client(reqwest::Client);

impl Client {
    pub fn new() -> Result<Self, String> {
        Client::build(reqwest::Client::builder().read_timeout(LONGEST_SILENCE))
    }

    pub fn for_metadata() -> Result<Self, String> {
        Client::build(reqwest::Client::builder().timeout(LONGEST_METADATA))
    }

    /// One public models.dev shard. No provider credentials go in this request.
    pub async fn model_facts(
        &self,
        source: Source,
        etag: Option<&str>,
    ) -> Result<Option<(Vec<u8>, Option<String>)>, String> {
        const MODELS_DEV: &str = "https://models.dev/experimental/v2.0/providers";
        let base = std::env::var("ATTNX_MODELS_URL").unwrap_or_else(|_| MODELS_DEV.into());
        let request = HttpRequest {
            url: format!("{}/{}.json", base.trim_end_matches('/'), source.name()),
            headers: etag
                .map(|tag| ("if-none-match", tag.to_owned()))
                .into_iter()
                .collect(),
            body: None,
        };
        let response = self.send(request).await?;
        match response.status {
            304 if etag.is_some() => Ok(None),
            200 => {
                let tag = response
                    .headers
                    .into_iter()
                    .find(|(name, _)| name == "etag");
                let bytes = response.body.try_concat().await?;
                Ok(Some((bytes, tag.map(|(_, tag)| tag))))
            }
            status => Err(format!("models.dev answered {status}")),
        }
    }

    fn build(client: reqwest::ClientBuilder) -> Result<Self, String> {
        // In particular, never forward x-api-key to the destination of a redirect.
        client
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map(Client)
            .map_err(whole)
    }
}

impl Http for Client {
    fn send(&self, request: HttpRequest) -> LocalBoxFuture<'_, Result<HttpResponse, String>> {
        async move {
            let mut sent = match request.body {
                Some(body) => self.0.post(request.url).body(body),
                None => self.0.get(request.url),
            };
            for (name, value) in request.headers {
                sent = sent.header(name, value);
            }
            let response = sent.send().await.map_err(whole)?;
            let headers = response.headers().iter().map(|(name, value)| {
                let value = String::from_utf8_lossy(value.as_bytes());
                (name.to_string(), value.into_owned())
            });
            Ok(HttpResponse {
                status: response.status().as_u16(),
                headers: headers.collect(),
                body: stream::try_unfold(response, |mut response| async move {
                    let piece = response.chunk().await.map_err(whole)?;
                    Ok(piece.map(|piece| (piece.to_vec(), response)))
                })
                .boxed_local(),
            })
        }
        .boxed_local()
    }
}

/// The error with its causes. The outermost one alone says only that a request failed.
pub(crate) fn whole(error: impl Error) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        text += &format!(": {error}");
        cause = error.source();
    }
    text
}
