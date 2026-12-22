use std::error::Error;
use std::time::Duration;

use attnx_models::{Http, HttpRequest, HttpResponse};
use futures::future::LocalBoxFuture;
use futures::{FutureExt, StreamExt, stream};

/// How long a provider may stay silent. Codex waits as long for the next event of an answer
/// (`DEFAULT_STREAM_IDLE_TIMEOUT_MS` in its `model-provider-info`).
const LONGEST_SILENCE: Duration = Duration::from_secs(300);

/// How long OpenAI may take over a request about a sign-in. It refused a wrong token within 0.2 s on
/// 2026-12-23.
const LONGEST_SIGN_IN: Duration = Duration::from_secs(30);

pub struct Client(reqwest::Client);

impl Client {
    pub fn new() -> Result<Self, String> {
        Client::build(reqwest::Client::builder().read_timeout(LONGEST_SILENCE))
    }

    pub(crate) fn for_sign_in() -> Result<Self, String> {
        Client::build(reqwest::Client::builder().timeout(LONGEST_SIGN_IN))
    }

    fn build(client: reqwest::ClientBuilder) -> Result<Self, String> {
        client.build().map(Client).map_err(whole)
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
