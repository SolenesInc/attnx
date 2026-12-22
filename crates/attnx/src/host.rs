use std::error::Error;
use std::rc::Rc;

use attnx::{Bash, Client, LocalFiles, McpProblem, McpServers, coding_sections};
use attnx_agent::{Host, Offer};
use attnx_codemode::CodeMode;
use attnx_models::OpenAi;
use attnx_tools::{bash, file_tools, project_sections};

const KEY: &str = "OPENAI_API_KEY";
/// Lets the requests go to a proxy or a test.
const BASE_URL: &str = "OPENAI_BASE_URL";
/// The MCP servers to use, as a JSON object with the settings of each one under its name. They can
/// hold keys, so they come from the environment too.
const MCP_SERVERS: &str = "ATTNX_MCP_SERVERS";
/// What no command and no other program gets to see.
const SECRETS: [&str; 2] = [KEY, MCP_SERVERS];

/// What an agent on this machine works with. The keys come from the environment.
pub fn host() -> Result<Host, Box<dyn Error>> {
    let key = std::env::var(KEY).map_err(|_| format!("{KEY} must hold a key of the OpenAI API"))?;
    host_with(key)
}

/// The models to choose from, which no key is needed to know.
pub fn models() -> Result<Vec<Offer>, Box<dyn Error>> {
    Ok(host_with(String::new())?.models())
}

fn host_with(key: String) -> Result<Host, Box<dyn Error>> {
    let mut openai = OpenAi::new(Rc::new(Client::new()?), key);
    if let Ok(url) = std::env::var(BASE_URL) {
        openai = openai.at(url);
    }
    let shell = SECRETS.into_iter().fold(Bash::default(), Bash::hide);
    let mut host = Host::default().provider(openai).tool(bash(Rc::new(shell)));
    for tool in file_tools(Rc::new(LocalFiles)) {
        host = host.tool(tool);
    }
    host = host.tool(CodeMode);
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
