use std::error::Error;
use std::path::PathBuf;
use std::rc::Rc;

use attnx::{Bash, ChatGptAccount, Client, LocalFiles, McpProblem, McpServers, coding_sections};
use attnx_agent::{Host, Offer};
use attnx_codemode::CodeMode;
use attnx_models::{Answer, Anthropic, CallError, Model, OpenAi, Plan, Provider, Request, Source};
use attnx_tools::{bash, bash_with_background, file_tools, project_sections};
use futures::FutureExt;
use futures::future::{LocalBoxFuture, ready};

const OPENAI_KEY: &str = "OPENAI_API_KEY";
const ANTHROPIC_KEY: &str = "ANTHROPIC_API_KEY";
const OPENCODE_KEY: &str = "OPENCODE_API_KEY";
/// These let the requests go to a proxy or a test.
const OPENAI_URL: &str = "OPENAI_BASE_URL";
const ANTHROPIC_URL: &str = "ANTHROPIC_BASE_URL";
/// Stands for OpenAI's service for sign-ins, and for the one that answers on a plan. No other
/// service gets the tokens of an account, so `OPENAI_URL` does not count for them.
const CHATGPT_URL: &str = "ATTNX_CHATGPT_URL";
const NO_OPENAI: &str =
    "For OpenAI's models, sign in with ChatGPT (attnx sign-in) or set OPENAI_API_KEY.";
const NO_ANTHROPIC: &str = "For Claude, set ANTHROPIC_API_KEY.";
/// The MCP servers to use, as a JSON object with the settings of each one under its name. They can
/// hold keys, so they come from the environment too.
const MCP_SERVERS: &str = "ATTNX_MCP_SERVERS";
/// What no command and no other program gets to see.
const SECRETS: [&str; 4] = [OPENAI_KEY, ANTHROPIC_KEY, OPENCODE_KEY, MCP_SERVERS];

pub struct Keys {
    openai: Option<String>,
    anthropic: Option<String>,
    opencode: Option<String>,
}

impl Keys {
    pub fn from_env() -> Self {
        let key = |name| std::env::var(name).ok().filter(|key| !key.is_empty());
        Self {
            openai: key(OPENAI_KEY),
            anthropic: key(ANTHROPIC_KEY),
            opencode: key(OPENCODE_KEY),
        }
    }

    pub fn key(&self, source: Source) -> Option<&str> {
        match source {
            Source::OpenAi => self.openai.as_deref(),
            Source::Anthropic => self.anthropic.as_deref(),
            Source::OpenCode | Source::OpenCodeGo => self.opencode.as_deref(),
        }
    }
}

pub fn base(source: Source) -> String {
    let url = match source {
        Source::OpenAi => std::env::var(OPENAI_URL).unwrap_or_else(|_| OpenAi::BASE.into()),
        Source::Anthropic => {
            std::env::var(ANTHROPIC_URL).unwrap_or_else(|_| Anthropic::BASE.into())
        }
        Source::OpenCode | Source::OpenCodeGo => {
            let root = std::env::var("ATTNX_OPENCODE_URL")
                .unwrap_or_else(|_| "https://opencode.ai".into());
            let go = if source == Source::OpenCodeGo {
                "/go"
            } else {
                ""
            };
            format!("{}/inference{go}", root.trim_end_matches('/'))
        }
    };
    url.trim_end_matches('/').to_owned()
}

/// OpenAI's models on the ChatGPT plan of who is signed in, and on the API key otherwise. An account
/// whose sign-in has ended does not make the key pay.
struct OpenAiHere {
    account: Rc<ChatGptAccount>,
    on_plan: OpenAi,
    on_key: Keyed<OpenAi>,
}

impl OpenAiHere {
    fn chosen(&self) -> &dyn Provider {
        match self.account.signed_in() {
            Ok(None) => &self.on_key,
            _ => &self.on_plan,
        }
    }
}

impl Provider for OpenAiHere {
    fn name(&self) -> &str {
        OpenAi::NAME
    }

    fn models(&self) -> Vec<Model> {
        self.chosen().models()
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        self.chosen().answer(request, answer)
    }
}

/// Offers its models also when it has no key for them, and then says what is missing.
struct Keyed<P> {
    provider: P,
    /// What the user can do about a key that is not there.
    missing: Option<&'static str>,
}

impl<P: Provider> Provider for Keyed<P> {
    fn name(&self) -> &str {
        self.provider.name()
    }

    fn models(&self) -> Vec<Model> {
        self.provider.models()
    }

    fn answer<'a>(
        &'a self,
        request: Request,
        answer: &'a Answer,
    ) -> LocalBoxFuture<'a, Result<(), CallError>> {
        let Some(help) = self.missing else {
            return self.provider.answer(request, answer);
        };
        let why = format!("{} cannot answer yet. {help}", request.model);
        ready(Err(CallError::signed_out(why))).boxed_local()
    }
}

/// What an agent on this machine works with. The keys come from the environment.
pub fn host(background: Background) -> Result<Host, Box<dyn Error>> {
    let keys = Keys::from_env();
    let signed_in = account()?.signed_in()?.is_some();
    if keys.openai.is_none() && keys.anthropic.is_none() && !signed_in {
        return Err(format!("{NO_OPENAI} {NO_ANTHROPIC}").into());
    }
    host_with(keys, background)
}

/// The user's ChatGPT account.
pub fn account() -> Result<ChatGptAccount, Box<dyn Error>> {
    let config = std::env::var_os("XDG_CONFIG_HOME").map(PathBuf::from);
    let home = std::env::home_dir().ok_or("there is no home folder for the sign-in")?;
    // The specification has programs pass over a path that is not absolute.
    let config = config.filter(|folder| folder.is_absolute());
    let folder = config.unwrap_or_else(|| home.join(".config")).join("attnx");
    let account = ChatGptAccount::in_folder(folder);
    Ok(match std::env::var(CHATGPT_URL) {
        Ok(url) => account.at(url),
        Err(_) => account,
    })
}

/// Whether the model can have commands run in the background.
#[derive(Clone, Copy)]
pub enum Background {
    /// attnx stays when a run is over, so a command can report its end.
    Offered,
    /// attnx ends with the run, and its commands end with it.
    NotOffered,
}

/// The account's list is kept at sign-in and on token renewal. Discovery itself stays offline.
pub fn models(all: bool) -> Result<Vec<Offer>, Box<dyn Error>> {
    let catalog = crate::catalog::load();
    let plan = account()?;
    let signed_in = plan.signed_in()?.is_some();
    let mut offers = Vec::new();
    for source in Source::ALL {
        if !all && matches!(source, Source::OpenCode | Source::OpenCodeGo) {
            continue;
        }
        let models = if source == Source::OpenAi && signed_in {
            plan.models()
        } else {
            Vec::new()
        };
        let models = if models.is_empty() {
            catalog.models(source)
        } else {
            models
        };
        offers.extend(models.into_iter().map(|model| Offer {
            provider: source.name().into(),
            model,
        }));
    }
    Ok(offers)
}

fn host_with(keys: Keys, background: Background) -> Result<Host, Box<dyn Error>> {
    let catalog = Rc::new(crate::catalog::load());
    let http = Rc::new(Client::new()?);
    let account = Rc::new(account()?);
    let on_plan = OpenAi::on_plan(http.clone(), account.clone(), catalog.clone());
    let on_key = OpenAi::new(
        http.clone(),
        keys.openai.clone().unwrap_or_default(),
        catalog.clone(),
    );
    let openai = OpenAiHere {
        on_plan: match std::env::var(CHATGPT_URL) {
            Ok(url) => on_plan.at(url + "/v1"),
            Err(_) => on_plan,
        },
        on_key: Keyed {
            provider: on_key.at(base(Source::OpenAi)),
            missing: keys.openai.is_none().then_some(NO_OPENAI),
        },
        account,
    };
    let can_openai = openai.on_key.missing.is_none() || openai.account.signed_in()?.is_some();
    let anthropic = Anthropic::new(http, keys.anthropic.clone().unwrap_or_default(), catalog);
    let anthropic = Keyed {
        provider: anthropic.at(base(Source::Anthropic)),
        missing: keys.anthropic.is_none().then_some(NO_ANTHROPIC),
    };
    // A session that names no model starts with the first one.
    let host = match anthropic.missing {
        None if !can_openai => Host::default().provider(anthropic).provider(openai),
        _ => Host::default().provider(openai).provider(anthropic),
    };
    let shell = Rc::new(SECRETS.into_iter().fold(Bash::default(), Bash::hide));
    let commands = match background {
        Background::Offered => Vec::from(bash_with_background(shell)),
        Background::NotOffered => vec![bash(shell)],
    };
    let tools = commands.into_iter().chain(file_tools(Rc::new(LocalFiles)));
    let mut host = tools.fold(host, Host::tool).tool(CodeMode);
    let of_project = project_sections(Rc::new(LocalFiles));
    for section in coding_sections().into_iter().chain(of_project) {
        host = host.section(section);
    }
    Ok(host)
}

/// Adds the tools of the MCP servers.
pub async fn with_mcp_servers(
    host: Host,
) -> Result<(Host, McpServers, Vec<McpProblem>), Box<dyn Error>> {
    let Ok(servers) = std::env::var(MCP_SERVERS) else {
        return Ok((host, McpServers::default(), Vec::new()));
    };
    let servers = serde_json::from_str(&servers)
        .map_err(|error| format!("{MCP_SERVERS} does not describe MCP servers: {error}"))?;
    Ok(McpServers::start(host, servers, &SECRETS).await)
}
