use std::fs::{File, create_dir_all};
use std::io::{self, Write};
use std::path::PathBuf;
use std::rc::Rc;

use attnx_kernel::Clock;
use attnx_models::chatgpt::{Attempt, ChatGpt, Client, Consent, RenewError, Tokens};
use attnx_models::{CallError, Model, Plan};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use tokio::runtime::Builder;
use tokio::task::spawn_blocking;

use crate::SystemClock;

/// How many milliseconds before its end a token is renewed. pi leaves as many
/// (`EXPIRY_MARGIN_MS` in its `openai-chatgpt.ts`).
const MARGIN: u64 = 3 * 60 * 1000;

/// The ChatGPT account that this machine's user has signed in with. All programs of the user share
/// it, through one file that nobody else can read.
#[derive(Clone)]
pub struct ChatGptAccount {
    folder: PathBuf,
    /// A service in place of OpenAI's.
    service: Option<String>,
}

#[derive(Default, Serialize, Deserialize)]
struct Kept {
    /// How OpenAI knows this machine. It stays when the user signs out.
    machine: Option<String>,
    account: Option<Account>,
}

#[derive(Serialize, Deserialize)]
struct Account {
    client: Client,
    /// None once OpenAI has ended the sign-in.
    tokens: Option<Tokens>,
    /// As OpenAI had them when it last gave tokens.
    models: Vec<Model>,
}

/// Whose plan OpenAI's models answer on.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct SignedIn {
    pub email: Option<String>,
    /// Whether the user has to sign in again.
    pub ended: bool,
}

impl ChatGptAccount {
    /// Keeps the account in `folder`.
    pub fn in_folder(folder: impl Into<PathBuf>) -> Self {
        ChatGptAccount {
            folder: folder.into(),
            service: None,
        }
    }

    /// Calls a service in place of OpenAI's, as a test does.
    pub fn at(self, service: impl Into<String>) -> Self {
        ChatGptAccount {
            service: Some(service.into()),
            ..self
        }
    }

    /// None when nobody has signed in, or when the user has signed out.
    pub fn signed_in(&self) -> io::Result<Option<SignedIn>> {
        Ok(self.read()?.account.map(|account| SignedIn {
            ended: account.tokens.is_none(),
            email: account.client.email,
        }))
    }

    /// Starts a sign-in, whose answer comes to `redirect`.
    pub fn begin(&self, redirect: String) -> io::Result<Attempt> {
        let _lock = self.lock()?;
        let mut kept = self.read()?;
        if kept.machine.is_none() {
            kept.machine = Some(new_machine()?);
            self.write(&kept)?;
        }
        let machine = kept.machine.as_deref().unwrap_or_default();
        let known = kept.account.as_ref().map(|account| &account.client);
        let random = random::<96>()?;
        let service = self.service().map_err(io::Error::other)?;
        Ok(service.begin("attnx", machine, redirect, known, &random))
    }

    /// Ends a sign-in. The account takes the place of the one before.
    pub async fn finish(&self, attempt: &Attempt, consent: Consent) -> Result<SignedIn, String> {
        let service = self.service()?;
        let got = service.finish(attempt, consent, SystemClock.now()).await;
        let (client, tokens) = got?;
        // Without the list, attnx offers the models that it knows itself.
        let models = service.models(&tokens.access).await.unwrap_or_default();
        let email = client.email.clone();
        let account = Account {
            client,
            tokens: Some(tokens),
            models,
        };
        let kept = self.replace(Some(account));
        kept.map_err(|error| self.failed(error))?;
        Ok(SignedIn {
            email,
            ended: false,
        })
    }

    /// Forgets the account. An error says why OpenAI may still take its tokens.
    pub async fn sign_out(&self) -> io::Result<Result<(), String>> {
        let Some(Account { client, tokens, .. }) = self.replace(None)? else {
            return Ok(Ok(()));
        };
        Ok(match (tokens, self.service()) {
            (Some(tokens), Ok(service)) => service.revoke(&client, &tokens.refresh).await,
            (Some(_), Err(why)) => Err(why),
            (None, _) => Ok(()),
        })
    }

    /// Waits for the new tokens that this process has asked for. Without them the sign-in ends.
    pub fn settle(&self) {
        if let Ok(lock) = File::open(self.folder.join("chatgpt.lock")) {
            let _ = lock.lock();
        }
    }

    /// Gets new tokens, unless another process has while this one waited for it.
    fn renew(&self, refused: Option<&str>) -> Result<String, CallError> {
        let failed = |error| CallError::lasting(self.failed(error));
        let _lock = self.lock().map_err(failed)?;
        let mut kept = self.read().map_err(failed)?;
        let account = kept.account.as_mut().ok_or_else(signed_out)?;
        let tokens = account.tokens.as_ref().ok_or_else(signed_out)?;
        if let Some(token) = fresh(tokens, refused) {
            return Ok(token);
        }
        let service = self.service().map_err(CallError::passing)?;
        let runtime = Builder::new_current_thread().enable_all().build();
        let runtime = runtime.map_err(failed)?;
        let now = SystemClock.now();
        match runtime.block_on(service.renew(&account.client, &tokens.refresh, now)) {
            Ok(tokens) => {
                let token = tokens.access.clone();
                account.tokens = Some(tokens);
                self.write(&kept).map_err(failed)?;
                if let Ok(models) = runtime.block_on(service.models(&token))
                    && let Some(account) = &mut kept.account
                {
                    account.models = models;
                    self.write(&kept).map_err(failed)?;
                }
                Ok(token)
            }
            Err(RenewError::Ended) => {
                account.tokens = None;
                self.write(&kept).map_err(failed)?;
                Err(signed_out())
            }
            Err(RenewError::Failed(why)) => Err(CallError::passing(why)),
        }
    }

    fn service(&self) -> Result<ChatGpt, String> {
        let service = ChatGpt::new(Rc::new(crate::Client::for_metadata()?));
        Ok(match &self.service {
            Some(address) => service.at(address),
            None => service,
        })
    }

    fn path(&self) -> PathBuf {
        self.folder.join("chatgpt.json")
    }

    fn failed(&self, error: io::Error) -> String {
        format!("{}: {error}", self.path().display())
    }

    /// Waits until no other process changes the account. It ends with the file.
    fn lock(&self) -> io::Result<File> {
        create_dir_all(&self.folder)?;
        let file = File::create(self.folder.join("chatgpt.lock"))?;
        file.lock()?;
        Ok(file)
    }

    fn read(&self) -> io::Result<Kept> {
        match std::fs::read(self.path()) {
            Ok(kept) => Ok(serde_json::from_slice(&kept)?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Kept::default()),
            Err(error) => Err(error),
        }
    }

    /// Returns the account that was there.
    fn replace(&self, account: Option<Account>) -> io::Result<Option<Account>> {
        let _lock = self.lock()?;
        let mut kept = self.read()?;
        let before = std::mem::replace(&mut kept.account, account);
        self.write(&kept)?;
        Ok(before)
    }

    /// Replaces the file as a whole. Only the user can read a file that starts as a temporary one.
    fn write(&self, kept: &Kept) -> io::Result<()> {
        let mut file = NamedTempFile::new_in(&self.folder)?;
        file.write_all(&serde_json::to_vec_pretty(kept)?)?;
        file.as_file().sync_all()?;
        file.persist(self.path())?;
        Ok(())
    }
}

impl Plan for ChatGptAccount {
    fn token<'a>(
        &'a self,
        refused: Option<&'a str>,
    ) -> LocalBoxFuture<'a, Result<String, CallError>> {
        async move {
            let kept = self.read();
            let kept = kept.map_err(|error| CallError::lasting(self.failed(error)))?;
            let tokens = kept.account.and_then(|account| account.tokens);
            if let Some(token) = fresh(&tokens.ok_or_else(signed_out)?, refused) {
                return Ok(token);
            }
            // It goes on when nobody waits for it any more, because a token that comes and is not
            // kept ends the sign-in.
            let (account, refused) = (self.clone(), refused.map(str::to_owned));
            let renewed = spawn_blocking(move || account.renew(refused.as_deref())).await;
            renewed.map_err(|error| CallError::passing(error.to_string()))?
        }
        .boxed_local()
    }

    fn models(&self) -> Vec<Model> {
        let account = self.read().ok().and_then(|kept| kept.account);
        account.map_or_else(Vec::new, |account| account.models)
    }
}

fn signed_out() -> CallError {
    CallError::signed_out("The sign-in with ChatGPT has ended. Sign in again.")
}

fn fresh(tokens: &Tokens, refused: Option<&str>) -> Option<String> {
    let is_fresh = tokens.ends > SystemClock.now() + MARGIN && refused != Some(&tokens.access);
    is_fresh.then(|| tokens.access.clone())
}

fn random<const N: usize>() -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes)?;
    Ok(bytes)
}

/// A random UUID, as RFC 9562 describes version 4.
fn new_machine() -> io::Result<String> {
    let bits = u128::from_be_bytes(random()?);
    let bits = bits & !(0xf << 76) | 4 << 76;
    let bits = bits & !(0b11 << 62) | 0b10 << 62;
    let digits = format!("{bits:032x}");
    let parts = [0..8, 8..12, 12..16, 16..20, 20..32].map(|part| &digits[part]);
    Ok(format!("urn:uuid:{}", parts.join("-")))
}
