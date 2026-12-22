use std::error::Error;
use std::time::Duration;

use attnx_models::{Http, HttpRequest, HttpResponse};
use futures::future::LocalBoxFuture;
use futures::{FutureExt, StreamExt, stream};

/// How long a provider may stay silent. Codex waits as long for the next event of an answer
/// (`DEFAULT_STREAM_IDLE_TIMEOUT_MS` in its `model-provider-info`).
const LONGEST_SILENCE: Duration = Duration::from_secs(300);

pub struct Client(reqwest::Client);

impl Client {
    pub fn new() -> Result<Self, String> {
        let client = reqwest::Client::builder().read_timeout(LONGEST_SILENCE);
        client.build().map(Client).map_err(whole)
    }
}

impl Http for Client {
    fn post(&self, request: HttpRequest) -> LocalBoxFuture<'_, Result<HttpResponse, String>> {
        async move {
            let mut post = self.0.post(request.url).body(request.body);
            for (name, value) in request.headers {
                post = post.header(name, value);
            }
            let response = post.send().await.map_err(whole)?;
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
