//! Sign in with ChatGPT, so that OpenAI's models answer on a person's ChatGPT plan. OpenAI offers it to
//! every open-source program that runs on its user's machines. This follows
//! https://developers.openai.com/siwc/token-sharing-open-source as it was on 2026-12-23.

use std::rc::Rc;

use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD as BASE64;
use form_urlencoded::Serializer;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::PERSISTENT;
use crate::provider::{Http, HttpRequest, HttpResponse, Model};

const AUTH: &str = "https://auth.openai.com";
/// What the tokens are for.
const RESOURCE: &str = "https://api.openai.com/v1";
/// Stands for a program that OpenAI does not know yet. The answer to its sign-in brings its own ID.
const NEW_CLIENT: &str = "dynamic_agent_client";
/// Lets a program use the plan. The person can sign in and still withhold it.
const PLAN: &str = "chatgpt.tokens.use.direct";
const SCOPES: &str =
    "openid profile email offline_access resource.invoke chatgpt.tokens.use.direct";
/// Codes that say that a sign-in is over, and not only that something went wrong.
const ENDED: [&str; 6] = [
    "invalid_grant",
    "invalid_refresh_token",
    "token_expired",
    "refresh_token_expired",
    "refresh_token_invalidated",
    "refresh_token_reused",
];
/// It is the last model that wants its calls back with a namespace when its tools come in the input,
/// which is the only place for them on a plan (https://github.com/earendil-works/pi/issues/11415).
const TOO_OLD: &str = "gpt-5.5";
const EFFORTS: [&str; 7] = ["none", "low", "medium", "high", "xhigh", "max", PERSISTENT];

/// OpenAI's service for sign-ins.
#[derive(Clone)]
pub struct ChatGpt {
    http: Rc<dyn Http>,
    auth: String,
    api: String,
}

/// How OpenAI knows this program, on one machine and with one account.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Client {
    pub id: String,
    pub email: Option<String>,
}

/// They are secrets, so nothing prints them.
#[derive(Clone, Serialize, Deserialize)]
pub struct Tokens {
    /// Goes with each request, until `ends`.
    pub access: String,
    /// Gets the next tokens, once.
    pub refresh: String,
    /// In milliseconds since 1970.
    pub ends: u64,
}

/// A sign-in that waits for the person.
pub struct Attempt {
    /// Where the person signs in with a browser.
    pub address: String,
    client: Option<String>,
    redirect: String,
    state: String,
    nonce: String,
    verifier: String,
}

/// The person's yes, for which OpenAI gives tokens once.
pub struct Consent {
    code: String,
    client: String,
}

/// Why there are no new tokens.
pub enum RenewError {
    /// The person has to sign in again.
    Ended,
    /// It can work later.
    Failed(String),
}

impl ChatGpt {
    pub fn new(http: Rc<dyn Http>) -> Self {
        ChatGpt {
            http,
            auth: AUTH.into(),
            api: RESOURCE.into(),
        }
    }

    /// Calls a service in place of OpenAI's, as a test does.
    pub fn at(self, address: &str) -> Self {
        ChatGpt {
            auth: address.into(),
            api: format!("{address}/v1"),
            ..self
        }
    }

    /// Starts a sign-in. `machine` is a URN that stays the same for this machine. `redirect` is where
    /// the browser goes with the answer: `http://127.0.0.1:<any port>/auth/callback`. `known` is what
    /// an earlier sign-in brought, and lets the person skip most of it.
    pub fn begin(
        &self,
        program: &str,
        machine: &str,
        redirect: String,
        known: Option<&Client>,
        random: &[u8; 96],
    ) -> Attempt {
        let secret = |at: usize| BASE64.encode(&random[at * 32..][..32]);
        let (state, nonce, verifier) = (secret(0), secret(1), secret(2));
        let mut query = Serializer::new(String::new());
        match known {
            Some(client) => {
                query.append_pair("client_id", &client.id);
                if let Some(email) = &client.email {
                    query.append_pair("login_hint", email);
                }
            }
            None => {
                query.append_pair("client_id", NEW_CLIENT);
                query.append_pair("agent_name_hint", program);
            }
        }
        query
            .append_pair("ext_agent_host_id", machine)
            .append_pair("response_type", "code")
            .append_pair("redirect_uri", &redirect)
            .append_pair("scope", SCOPES)
            .append_pair("resource", RESOURCE)
            .append_pair("state", &state)
            .append_pair("nonce", &nonce)
            .append_pair("code_challenge_method", "S256")
            .append_pair("code_challenge", &BASE64.encode(Sha256::digest(&verifier)));
        Attempt {
            address: format!("{}/api/accounts/authorize?{}", self.auth, query.finish()),
            client: known.map(|client| client.id.clone()),
            redirect,
            state,
            nonce,
            verifier,
        }
    }

    /// Gets the first tokens. `now` is in milliseconds since 1970, here and below.
    pub async fn finish(
        &self,
        attempt: &Attempt,
        Consent { code, client }: Consent,
        now: u64,
    ) -> Result<(Client, Tokens), String> {
        let form = [
            ("grant_type", "authorization_code"),
            ("client_id", &client),
            ("code", &code),
            ("code_verifier", &attempt.verifier),
            ("redirect_uri", &attempt.redirect),
            ("resource", RESOURCE),
        ];
        let granted = self.tokens(&form).await.map_err(|refusal| refusal.why)?;
        if !granted.scope.split(' ').any(|scope| scope == PLAN) {
            return Err("the sign-in does not let this program use the ChatGPT plan".into());
        }
        let email = person(&granted.id_token, &attempt.nonce)?;
        Ok((Client { id: client, email }, granted.until(now)))
    }

    /// Gets the next tokens. The refresh token is worth nothing after that, so keep the new one
    /// whatever happens, and never ask twice with the same one.
    pub async fn renew(
        &self,
        client: &Client,
        refresh: &str,
        now: u64,
    ) -> Result<Tokens, RenewError> {
        let form = [
            ("grant_type", "refresh_token"),
            ("client_id", &client.id),
            ("refresh_token", refresh),
            ("resource", RESOURCE),
        ];
        match self.tokens(&form).await {
            Ok(granted) => Ok(granted.until(now)),
            Err(Refusal { code, .. }) if ENDED.contains(&code.as_str()) => Err(RenewError::Ended),
            Err(Refusal { why, .. }) => Err(RenewError::Failed(why)),
        }
    }

    /// Ends the sign-in at OpenAI.
    pub async fn revoke(&self, client: &Client, refresh: &str) -> Result<(), String> {
        let form = [
            ("token", refresh),
            ("token_type_hint", "refresh_token"),
            ("client_id", &client.id),
        ];
        let done = self.post("revoke", &form).await;
        done.map(drop).map_err(|refusal| refusal.why)
    }

    /// The models that the account can use, in OpenAI's order.
    pub async fn models(&self, access: &str) -> Result<Vec<Model>, String> {
        #[derive(Deserialize)]
        struct List {
            models: Vec<Listed>,
        }
        #[derive(Deserialize)]
        struct Listed {
            slug: String,
            display_name: String,
            visibility: String,
            supported_in_api: bool,
            context_window: u64,
            #[serde(default)]
            supported_reasoning_levels: Vec<Level>,
        }
        #[derive(Deserialize)]
        struct Level {
            effort: String,
        }
        let request = HttpRequest {
            url: format!("{}/models", self.api),
            headers: vec![("authorization", format!("Bearer {access}"))],
            body: None,
        };
        let body = read(self.http.send(request).await?).await;
        let list: List = body.map_err(|refusal| refusal.why)?;
        let models = list.models.into_iter().filter(|model| {
            model.visibility == "list" && model.supported_in_api && model.slug != TOO_OLD
        });
        let models = models.map(|model| Model {
            id: model.slug,
            name: model.display_name,
            price: None,
            more: false,
            context_window: model.context_window,
            // Where Codex does it too (`auto_compact_token_limit` in its `openai_models.rs`).
            compact_at: model.context_window / 10 * 9,
            // The others are ways of Codex to work, and no word that a request can have.
            efforts: model
                .supported_reasoning_levels
                .into_iter()
                .map(|level| level.effort)
                .filter(|effort| EFFORTS.contains(&effort.as_str()))
                .collect(),
        });
        Ok(models.collect())
    }

    async fn tokens(&self, form: &[(&str, &str)]) -> Result<Granted, Refusal> {
        read(self.post("token", form).await?).await
    }

    async fn post(&self, what: &str, form: &[(&str, &str)]) -> Result<HttpResponse, Refusal> {
        let form = Serializer::new(String::new()).extend_pairs(form).finish();
        let request = HttpRequest {
            url: format!("{}/api/accounts/oauth/{what}", self.auth),
            headers: vec![("content-type", "application/x-www-form-urlencoded".into())],
            body: Some(form.into_bytes()),
        };
        let response = self.http.send(request).await?;
        match response.status {
            200 => Ok(response),
            _ => Err(Refusal::of(response).await),
        }
    }
}

impl Attempt {
    /// Reads the address that the browser came to in the end. None when it does not answer this
    /// sign-in. An error says why the person is not signed in.
    pub fn answer(&self, address: &str) -> Result<Option<Consent>, String> {
        let query = address.split_once('?').map_or("", |(_, query)| query);
        let query = query.trim_end().split('#').next().unwrap_or_default();
        let get = |wanted: &str| {
            let mut pairs = form_urlencoded::parse(query.as_bytes());
            let (_, value) = pairs.find(|(name, _)| name == wanted)?;
            Some(value.into_owned())
        };
        if get("state").as_ref() != Some(&self.state) {
            return Ok(None);
        }
        if let Some(error) = get("error") {
            let why = get("error_description").unwrap_or_default();
            return Err(format!("ChatGPT refused the sign-in: {why} ({error})"));
        }
        let Some(code) = get("code") else {
            return Ok(None);
        };
        let client = get("client_id").or_else(|| self.client.clone());
        let client = client.ok_or("OpenAI gave this program no ID of its own")?;
        Ok(Some(Consent { code, client }))
    }
}

#[derive(Deserialize)]
struct Granted {
    access_token: String,
    refresh_token: String,
    expires_in: u64,
    #[serde(default)]
    scope: String,
    #[serde(default)]
    id_token: String,
}

impl Granted {
    fn until(self, now: u64) -> Tokens {
        Tokens {
            access: self.access_token,
            refresh: self.refresh_token,
            ends: now + self.expires_in * 1000,
        }
    }
}

/// Who signed in. The token comes from OpenAI itself, over a connection that proves it, so its
/// signature says nothing more (OpenID Connect Core 1.0, section 3.1.3.7).
fn person(id_token: &str, nonce: &str) -> Result<Option<String>, String> {
    #[derive(Deserialize)]
    struct Claims {
        nonce: String,
        email: Option<String>,
    }
    let claims = id_token.split('.').nth(1);
    let claims = claims.and_then(|claims| BASE64.decode(claims).ok());
    let claims = claims.and_then(|claims| serde_json::from_slice::<Claims>(&claims).ok());
    match claims {
        Some(claims) if claims.nonce == nonce => Ok(claims.email),
        _ => Err("OpenAI did not say who signed in".into()),
    }
}

/// Why a request had no success.
struct Refusal {
    code: String,
    why: String,
}

impl From<String> for Refusal {
    fn from(why: String) -> Self {
        let code = String::new();
        Refusal { code, why }
    }
}

impl Refusal {
    async fn of(mut response: HttpResponse) -> Self {
        let body = response.whole_body().await;
        let body: Value = serde_json::from_slice(&body).unwrap_or_default();
        let text = |at: &str| body.pointer(at).and_then(Value::as_str);
        let code = text("/error/code").or_else(|| text("/error"));
        let code = code.unwrap_or_default().to_owned();
        let why = text("/error/message").or_else(|| text("/error_description"));
        let why = why.unwrap_or("it gave no reason");
        let why = format!("OpenAI: {why} ({code}, status {})", response.status);
        Refusal { code, why }
    }
}

async fn read<T: for<'a> Deserialize<'a>>(mut response: HttpResponse) -> Result<T, Refusal> {
    if response.status != 200 {
        return Err(Refusal::of(response).await);
    }
    let body = response.whole_body().await;
    let read = serde_json::from_slice(&body);
    read.map_err(|error| format!("OpenAI sent something else: {error}").into())
}
