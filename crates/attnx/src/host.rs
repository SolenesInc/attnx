use std::cell::RefCell;
use std::collections::BTreeMap;
use std::error::Error;
use std::path::PathBuf;
use std::rc::Rc;

use attnx::{
    Bash, ChatGptAccount, Client, LocalFiles, McpManager, McpProblem, McpServers, coding_sections,
};
use attnx_agent::{AgentBinding, Host, Offer};
use attnx_codemode::CodeMode;
use attnx_models::{
    Answer, Anthropic, CallError, Catalog, Model, OpenAi, OpenCode, Provider, Request, Source,
};
use attnx_protocol::{AuthConfig, ConfigHandler, McpConfig};
use attnx_telemetry::Telemetry;
use attnx_tools::{bash, bash_with_background, file_tools, project_sections, project_skills};
use futures::FutureExt;
use futures::future::{LocalBoxFuture, ready};
use serde_json::Value;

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
pub const SECRETS: [&str; 4] = [OPENAI_KEY, ANTHROPIC_KEY, OPENCODE_KEY, MCP_SERVERS];

#[derive(Clone, Default)]
pub struct Keys {
    pub openai: Option<String>,
    pub anthropic: Option<String>,
    pub opencode: Option<String>,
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

/// A substitute for OpenCode in tests. No key goes to an address from the catalog.
fn opencode_root() -> Result<String, String> {
    let Ok(root) = std::env::var("ATTNX_OPENCODE_URL") else {
        return Ok(OpenCode::ROOT.into());
    };
    if root
        .strip_prefix("http://127.0.0.1:")
        .is_some_and(|port| port.parse::<u16>().is_ok())
    {
        return Ok(root);
    }
    Err("ATTNX_OPENCODE_URL must be a loopback test server".into())
}

pub fn base(source: Source) -> Result<String, String> {
    let url = match source {
        Source::OpenAi => std::env::var(OPENAI_URL).unwrap_or_else(|_| OpenAi::BASE.into()),
        Source::Anthropic => {
            std::env::var(ANTHROPIC_URL).unwrap_or_else(|_| Anthropic::BASE.into())
        }
        Source::OpenCode | Source::OpenCodeGo => OpenCode::base(&opencode_root()?, source),
    };
    Ok(url.trim_end_matches('/').to_owned())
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

    fn available(&self) -> Result<(), String> {
        self.chosen().available()
    }

    fn compact_at(&self, id: &str) -> Option<u64> {
        self.chosen().compact_at(id)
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

    fn available(&self) -> Result<(), String> {
        match self.missing {
            Some(help) => Err(help.into()),
            None => self.provider.available(),
        }
    }

    fn compact_at(&self, id: &str) -> Option<u64> {
        self.provider.compact_at(id)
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

/// What an agent on this machine works with for standalone `attnx run`. Requires at least one
/// configured key or ChatGPT sign-in.
pub fn host(background: Background) -> Result<Host, Box<dyn Error>> {
    let keys = Keys::from_env();
    let signed_in = account()?.signed_in()?.is_some();
    if keys.openai.is_none() && keys.anthropic.is_none() && keys.opencode.is_none() && !signed_in {
        return Err(format!("{NO_OPENAI} {NO_ANTHROPIC} For OpenCode, set {OPENCODE_KEY}.").into());
    }
    let http = Rc::new(Client::new()?);
    let account = Rc::new(account()?);
    let catalog = Rc::new(crate::catalog::load());
    let opencode = keys.opencode.is_some();
    let host = Host::default();
    host.replace_providers(build_providers(&http, &account, &keys, &catalog, opencode)?);
    Ok(with_tools(host, background))
}

/// Parts retained by `LiveConfig` so `attnx serve` can boot with 0 providers and update keys,
/// catalog, ChatGPT state, and MCP servers live without restarting.
pub struct ServeHostParts {
    pub http: Rc<Client>,
    pub account: Rc<ChatGptAccount>,
    pub keys: Keys,
    pub catalog: Rc<Catalog>,
}

/// Builds a `Host` for `attnx serve`. Succeeds even when 0 providers have credentials configured.
pub fn host_for_serve(telemetry: Telemetry) -> Result<(Host, ServeHostParts), Box<dyn Error>> {
    let keys = Keys::from_env();
    let http = Rc::new(Client::new()?);
    let account = Rc::new(account()?);
    let catalog = Rc::new(crate::catalog::load());
    let opencode = keys.opencode.is_some();
    let host = with_tools(Host::default(), Background::Offered).telemetry(telemetry);
    host.replace_providers(build_providers(&http, &account, &keys, &catalog, opencode)?);
    Ok((
        host,
        ServeHostParts {
            http,
            account,
            keys,
            catalog,
        },
    ))
}

/// Reads initial MCP servers from `ATTNX_MCP_SERVERS`, if present.
pub fn env_mcp_servers() -> Result<Option<BTreeMap<String, Value>>, Box<dyn Error>> {
    let Ok(servers) = std::env::var(MCP_SERVERS) else {
        return Ok(None);
    };
    let servers = serde_json::from_str(&servers)
        .map_err(|error| format!("{MCP_SERVERS} does not describe MCP servers: {error}"))?;
    Ok(Some(servers))
}

/// Live configuration controller for `attnx serve`. Swaps keys, catalog, ChatGPT state, and MCP
/// servers in place without interrupting active turns.
pub struct LiveConfig {
    host: Rc<Host>,
    http: Rc<Client>,
    account: Rc<ChatGptAccount>,
    keys: RefCell<Keys>,
    catalog: RefCell<Rc<Catalog>>,
    mcp: McpManager,
}

impl LiveConfig {
    pub fn new(host: Rc<Host>, parts: ServeHostParts, mcp: McpManager) -> Self {
        Self {
            host,
            http: parts.http,
            account: parts.account,
            keys: RefCell::new(parts.keys),
            catalog: RefCell::new(parts.catalog),
            mcp,
        }
    }

    pub fn account(&self) -> &Rc<ChatGptAccount> {
        &self.account
    }
}

impl ConfigHandler for LiveConfig {
    fn apply(
        &self,
        auth: Option<AuthConfig>,
        catalog: Option<Value>,
        mcp: Option<McpConfig>,
    ) -> Result<(), String> {
        let next_catalog = match catalog {
            None => self.catalog.borrow().clone(),
            Some(Value::String(mode)) if mode == "reload" => Rc::new(crate::catalog::load()),
            Some(value) => {
                let parsed: Catalog =
                    serde_json::from_value(value).map_err(|e| format!("Invalid catalog: {e}"))?;
                Rc::new(parsed)
            }
        };

        let mut next_keys = self.keys.borrow().clone();
        let mut rebuild_providers = false;
        if let Some(auth) = auth {
            if let Some(key) = auth.openai_api_key {
                next_keys.openai = key;
                rebuild_providers = true;
            }
            if let Some(key) = auth.anthropic_api_key {
                next_keys.anthropic = key;
                rebuild_providers = true;
            }
            if let Some(key) = auth.opencode_api_key {
                next_keys.opencode = key;
                rebuild_providers = true;
            }
            if auth.reload_chatgpt {
                rebuild_providers = true;
            }
        }
        if !Rc::ptr_eq(&next_catalog, &self.catalog.borrow()) {
            rebuild_providers = true;
        }

        if rebuild_providers {
            let include_opencode = next_keys.opencode.is_some();
            let providers = build_providers(
                &self.http,
                &self.account,
                &next_keys,
                &next_catalog,
                include_opencode,
            )
            .map_err(|e| e.to_string())?;
            *self.keys.borrow_mut() = next_keys;
            *self.catalog.borrow_mut() = next_catalog;
            self.host.replace_providers(providers);
        }

        if let Some(McpConfig { servers }) = mcp {
            self.mcp.apply(servers);
        }

        Ok(())
    }

    fn problems(&self) -> Vec<(String, String)> {
        self.mcp.problems()
    }

    fn retry_failed(&self) {
        self.mcp.retry_failed();
    }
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
    let http = Rc::new(Client::new()?);
    let account = Rc::new(account()?);
    let catalog = Rc::new(crate::catalog::load());
    let host = Host::default();
    host.replace_providers(build_providers(
        &http,
        &account,
        &Keys::default(),
        &catalog,
        all,
    )?);
    Ok(host.models())
}

fn build_providers(
    http: &Rc<Client>,
    account: &Rc<ChatGptAccount>,
    keys: &Keys,
    catalog: &Rc<Catalog>,
    opencode: bool,
) -> Result<Vec<Rc<dyn Provider>>, Box<dyn Error>> {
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
            provider: on_key.at(base(Source::OpenAi)?),
            missing: keys.openai.is_none().then_some(NO_OPENAI),
        },
        account: account.clone(),
    };
    let can_openai =
        openai.on_key.missing.is_none() || openai.account.signed_in().ok().flatten().is_some();
    let anthropic = Anthropic::new(
        http.clone(),
        keys.anthropic.clone().unwrap_or_default(),
        catalog.clone(),
    );
    let anthropic = Keyed {
        provider: anthropic.at(base(Source::Anthropic)?),
        missing: keys.anthropic.is_none().then_some(NO_ANTHROPIC),
    };
    let openai: Rc<dyn Provider> = Rc::new(openai);
    let anthropic: Rc<dyn Provider> = Rc::new(anthropic);
    // A session that names no model starts with the first one.
    let mut providers = match keys.anthropic.is_some() && !can_openai {
        true => vec![anthropic, openai],
        false => vec![openai, anthropic],
    };
    if opencode {
        let service = OpenCode::new(
            http.clone(),
            keys.opencode.clone().unwrap_or_default(),
            catalog.clone(),
        )
        .at(opencode_root()?);
        providers.push(Rc::new(service.clone().go()));
        providers.push(Rc::new(service));
    }
    Ok(providers)
}

fn with_tools(host: Host, background: Background) -> Host {
    let base_bash = match background {
        Background::Offered => Bash::default().with_actor_env(),
        Background::NotOffered => Bash::default(),
    };
    let shell = Rc::new(SECRETS.into_iter().fold(base_bash, Bash::hide));
    let commands = match background {
        Background::Offered => Vec::from(bash_with_background(shell)),
        Background::NotOffered => vec![bash(shell)],
    };
    let tools = commands.into_iter().chain(file_tools(Rc::new(LocalFiles)));
    let mut host = tools.fold(host, Host::tool).tool(CodeMode);
    if matches!(background, Background::Offered) {
        host = host
            .with_agents(AgentBinding::Deferred)
            .with_movable_programs();
    }
    let of_project = project_sections(Rc::new(LocalFiles));
    for section in coding_sections().into_iter().chain(of_project) {
        host = host.section(section);
    }
    host.skills(project_skills(Rc::new(LocalFiles)))
}

/// Adds the tools of the MCP servers synchronously (used by standalone `attnx run`).
pub async fn with_mcp_servers(
    host: Host,
) -> Result<(Host, McpServers, Vec<McpProblem>), Box<dyn Error>> {
    let Some(servers) = env_mcp_servers()? else {
        return Ok((host, McpServers::default(), Vec::new()));
    };
    Ok(McpServers::start(host, servers, &SECRETS).await)
}
