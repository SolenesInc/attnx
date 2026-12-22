use std::error::Error;
use std::rc::Rc;

use attnx::{Bash, Client, LocalFiles, McpProblem, McpServers, coding_sections};
use attnx_agent::{Host, Offer};
use attnx_codemode::CodeMode;
use attnx_models::{Answer, Anthropic, CallError, Model, OpenAi, Provider, Request};
use attnx_tools::{bash, bash_with_background, file_tools, project_sections};
use futures::FutureExt;
use futures::future::{LocalBoxFuture, ready};

const OPENAI_KEY: &str = "OPENAI_API_KEY";
const ANTHROPIC_KEY: &str = "ANTHROPIC_API_KEY";
/// These let the requests go to a proxy or a test.
const OPENAI_URL: &str = "OPENAI_BASE_URL";
const ANTHROPIC_URL: &str = "ANTHROPIC_BASE_URL";
/// The MCP servers to use, as a JSON object with the settings of each one under its name. They can
/// hold keys, so they come from the environment too.
const MCP_SERVERS: &str = "ATTNX_MCP_SERVERS";
/// What no command and no other program gets to see.
const SECRETS: [&str; 3] = [OPENAI_KEY, ANTHROPIC_KEY, MCP_SERVERS];

#[derive(Default)]
struct Keys {
    openai: Option<String>,
    anthropic: Option<String>,
}

/// Offers its models also when it has no key for them, and then says what is missing.
struct Keyed<P> {
    provider: P,
    /// The variable that has no key.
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
        let Some(name) = self.missing else {
            return self.provider.answer(request, answer);
        };
        let why = format!("{} needs an API key in {name}.", request.model);
        ready(Err(CallError::lasting(why))).boxed_local()
    }
}

/// What an agent on this machine works with. The keys come from the environment.
pub fn host(background: Background) -> Result<Host, Box<dyn Error>> {
    let key = |name| std::env::var(name).ok().filter(|key| !key.is_empty());
    let keys = Keys {
        openai: key(OPENAI_KEY),
        anthropic: key(ANTHROPIC_KEY),
    };
    if keys.openai.is_none() && keys.anthropic.is_none() {
        return Err(format!("{OPENAI_KEY} or {ANTHROPIC_KEY} must hold an API key").into());
    }
    host_with(keys, background)
}

/// Whether the model can have commands run in the background.
#[derive(Clone, Copy)]
pub enum Background {
    /// attnx stays when a run is over, so a command can report its end.
    Offered,
    /// attnx ends with the run, and its commands end with it.
    NotOffered,
}

/// The models to choose from, which no key is needed to know.
pub fn models() -> Result<Vec<Offer>, Box<dyn Error>> {
    Ok(host_with(Keys::default(), Background::NotOffered)?.models())
}

fn host_with(keys: Keys, background: Background) -> Result<Host, Box<dyn Error>> {
    let http = Rc::new(Client::new()?);
    let openai = OpenAi::new(http.clone(), keys.openai.clone().unwrap_or_default());
    let openai = Keyed {
        provider: match std::env::var(OPENAI_URL) {
            Ok(url) => openai.at(url),
            Err(_) => openai,
        },
        missing: keys.openai.is_none().then_some(OPENAI_KEY),
    };
    let anthropic = Anthropic::new(http, keys.anthropic.clone().unwrap_or_default());
    let anthropic = Keyed {
        provider: match std::env::var(ANTHROPIC_URL) {
            Ok(url) => anthropic.at(url),
            Err(_) => anthropic,
        },
        missing: keys.anthropic.is_none().then_some(ANTHROPIC_KEY),
    };
    // A session that names no model starts with the first one.
    let host = match (openai.missing, anthropic.missing) {
        (Some(_), None) => Host::default().provider(anthropic).provider(openai),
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
