use std::error::Error;
use std::rc::Rc;

use attnx::{Bash, Client, LocalFiles, coding_sections};
use attnx_agent::Host;
use attnx_models::OpenAi;
use attnx_tools::{bash, file_tools};

const KEY: &str = "OPENAI_API_KEY";
/// Lets the requests go to a proxy or a test.
const BASE_URL: &str = "OPENAI_BASE_URL";

/// What an agent on this machine works with. The keys come from the environment.
pub fn host() -> Result<Host, Box<dyn Error>> {
    let key = std::env::var(KEY).map_err(|_| format!("{KEY} must hold a key of the OpenAI API"))?;
    let mut openai = OpenAi::new(Rc::new(Client::new()?), key);
    if let Ok(url) = std::env::var(BASE_URL) {
        openai = openai.at(url);
    }
    let mut host = Host::default()
        .provider(openai)
        .tool(bash(Rc::new(Bash::default().hide(KEY))));
    for tool in file_tools(Rc::new(LocalFiles)) {
        host = host.tool(tool);
    }
    for section in coding_sections() {
        host = host.section(section);
    }
    Ok(host)
}
