use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;
use std::net::IpAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use attnx_agent::{Call, Host, MAX_BYTES, Section, Tool, ToolError, ToolOutput};
use attnx_models::{Part, ToolSpec};
use attnx_tools::show_image;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use futures::FutureExt;
use futures::future::{LocalBoxFuture, join_all};
use futures::lock::Mutex;
use reqwest::redirect::Policy;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ClientCapabilities, ClientConfig, ContentBlock,
    EmbeddedResource, Implementation, ProtocolVersion, ResourceContents,
};
use rmcp::service::{
    ClientInitializeError, ClientLifecycleMode, ClientServiceExt, RunningService, ServiceError,
};
use rmcp::transport::common::client_side_sse::ExponentialBackoff;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClientTransportConfig, StreamableHttpError,
};
use rmcp::transport::{StreamableHttpClientTransport, TokioChildProcess};
use rmcp::{RoleClient, ServiceExt};
use rustix::process::{Pid, Signal, kill_process_group};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::time::timeout;

use crate::http::whole;

/// How long a server may take to start and to say what it offers. Codex waits as long
/// (`DEFAULT_STARTUP_TIMEOUT` in its `codex-mcp`), because `npx` can first download the server.
const START: Duration = Duration::from_secs(30);

/// How long a server may take to end. rmcp kills a program that does not end by itself after 6 seconds.
const STOP: Duration = Duration::from_secs(10);

/// How often in a row a stream that broke off is asked for again without an answer, which takes
/// 15 seconds in all.
const RECONNECTS: usize = 4;

/// The longest name of a tool that OpenAI takes. Claude Code leaves out a tool with a longer one too.
const LONGEST_NAME: usize = 128;

/// How to reach a server, in the words of `mcpServers` in the settings of other agents.
#[derive(Deserialize)]
#[serde(untagged)]
enum McpServer {
    Http {
        url: String,
        #[serde(default)]
        headers: HashMap<String, String>,
    },
    Program {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: HashMap<String, String>,
    },
}

/// The MCP servers whose tools an agent has. A tool of theirs is called `mcp__server__tool`.
#[derive(Default)]
pub struct McpServers {
    running: Vec<Rc<Server>>,
}

/// Something that an agent lacks, because its server does not work as it should.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpProblem {
    pub server: String,
    pub why: String,
}

type Running = RunningService<RoleClient, ClientConfig>;

/// A program that is not a server yet. Dropping it kills the program and all that it started. rmcp
/// does this too, but in a task, and attnx can end before the task runs.
struct Unproven(Option<Pid>);

impl Unproven {
    fn proven(mut self) {
        self.0 = None;
    }
}

impl Drop for Unproven {
    fn drop(&mut self) {
        if let Some(group) = self.0 {
            let _ = kill_process_group(group, Signal::KILL);
        }
    }
}

struct Server {
    name: String,
    how: McpServer,
    hidden: Vec<String>,
    connection: Mutex<Connection>,
    failed_starts: Cell<usize>,
    why_not_started: RefCell<String>,
}

struct Connection {
    running: Running,
    /// Nothing can be sent, though the server may still seem to be there.
    is_broken: Rc<Cell<bool>>,
}

impl Connection {
    fn new(running: Running) -> Self {
        let is_broken = Rc::default();
        Connection { running, is_broken }
    }

    fn has_ended(&self) -> bool {
        let running = &self.running;
        self.is_broken.get() || running.is_closed() || running.is_transport_closed()
    }
}

impl McpServers {
    /// Connects to all servers at once, and gives the host their tools and what they say about them.
    /// Each server is described as in `mcpServers` in the settings of other agents. The programs do
    /// not get the `hidden` variables of this process.
    pub async fn start(
        mut host: Host,
        servers: BTreeMap<String, Value>,
        hidden: &[&str],
    ) -> (Host, Self, Vec<McpProblem>) {
        let hidden: Vec<String> = hidden.iter().map(|name| (*name).into()).collect();
        let starts = servers.into_iter().map(async |(name, how)| {
            let started = async {
                let how = serde_json::from_value(how)
                    .map_err(|_| "its settings name no url and no command, or are not right")?;
                let (running, tools) = start(&how, &hidden).await?;
                Ok::<_, String>((how, running, tools))
            };
            (name, started.await)
        });
        let mut servers = McpServers::default();
        let mut problems = Vec::new();
        let mut names = HashSet::new();
        for (name, started) in join_all(starts).await {
            let mut problem = |why| {
                let server = name.clone();
                problems.push(McpProblem { server, why });
            };
            let (how, running, tools) = match started {
                Ok(started) => started,
                Err(why) => {
                    problem(why);
                    continue;
                }
            };
            let instructions = running
                .peer_info()
                .and_then(|info| info.instructions.clone());
            if let Some(instructions) = instructions {
                let text = format!(
                    "The MCP server {name}, whose tools begin with {}, says:\n\n{instructions}",
                    full_name(&name, "")
                );
                host = host.section(Section::new(full_name(&name, ""), move |_| text.clone()));
            }
            let server = Rc::new(Server {
                name: name.clone(),
                how,
                hidden: hidden.clone(),
                connection: Mutex::new(Connection::new(running)),
                failed_starts: Cell::default(),
                why_not_started: RefCell::default(),
            });
            for tool in tools {
                let full_name = full_name(&name, &tool.name);
                if full_name.len() > LONGEST_NAME || !names.insert(full_name.clone()) {
                    problem(format!(
                        "its tool {} has a name that cannot be used",
                        tool.name
                    ));
                    continue;
                }
                let description = tool.description.map(String::from).or(tool.title);
                host = host.tool(McpTool {
                    server: server.clone(),
                    name: tool.name.into(),
                    spec: ToolSpec {
                        name: full_name,
                        description: description.unwrap_or_default(),
                        parameters: Value::Object((*tool.input_schema).clone()),
                    },
                });
            }
            servers.running.push(server);
        }
        (host, servers, problems)
    }

    /// Ends the connections, and the programs with them.
    pub async fn stop(self) {
        let stops = self.running.iter().map(async |server| {
            let mut connection = server.connection.lock().await;
            let _ = connection.running.close_with_timeout(STOP).await;
        });
        join_all(stops).await;
    }
}

/// The name that a model knows a tool by. Models take no other characters.
fn full_name(server: &str, tool: &str) -> String {
    let plain = |c: char| match c {
        'a'..='z' | 'A'..='Z' | '0'..='9' | '_' | '-' => c,
        _ => '_',
    };
    format!("mcp__{server}__{tool}")
        .chars()
        .map(plain)
        .collect()
}

async fn start(
    how: &McpServer,
    hidden: &[String],
) -> Result<(Running, Vec<rmcp::model::Tool>), String> {
    let work = async {
        let (mut running, program) = connect(how, hidden).await?;
        let info = running.peer_info();
        let has_tools = info.is_some_and(|info| info.capabilities.tools.is_some());
        let tools = match has_tools {
            true => running.list_all_tools().await,
            false => Ok(Vec::new()),
        };
        match tools {
            Ok(tools) => {
                program.proven();
                Ok((running, tools))
            }
            Err(error) => {
                let _ = running.close_with_timeout(STOP).await;
                Err(why_failed(error))
            }
        }
    };
    let late = format!("it did not start within {} seconds", START.as_secs());
    timeout(START, work).await.unwrap_or(Err(late))
}

async fn connect(how: &McpServer, hidden: &[String]) -> Result<(Running, Unproven), String> {
    let newest = ClientLifecycleMode::Auto {
        preferred_versions: vec![ProtocolVersion::LATEST],
        legacy_version: None,
    };
    let mut program = Unproven(None);
    let running = match how {
        McpServer::Http { url, headers } => {
            let headers = headers.iter().map(|(name, value)| {
                let name = name.parse().map_err(|_| format!("{name:?} is no header"))?;
                let value = value
                    .parse()
                    .map_err(|_| format!("the value of its header {name} is not valid"))?;
                Ok::<_, String>((name, value))
            });
            let mut config = StreamableHttpClientTransportConfig::with_uri(url.as_str())
                .custom_headers(headers.collect::<Result<_, _>>()?);
            let mut retry = ExponentialBackoff::default();
            retry.max_times = Some(RECONNECTS);
            config.retry_config = Arc::new(retry);
            let mut http = reqwest::Client::builder().redirect(within_the_server());
            if is_on_this_machine(url) {
                http = http.no_proxy();
            }
            let http = http.build().map_err(whole)?;
            let transport =
                || StreamableHttpClientTransport::with_client(http.clone(), config.clone());
            match client().serve_with_lifecycle(transport(), newest).await {
                // It knows how to discover versions, and works only with those before.
                Err(ClientInitializeError::NoCompatibleProtocolVersion { .. }) => {
                    client().serve(transport()).await
                }
                running => running,
            }
        }
        McpServer::Program { command, args, env } => {
            let mut transport = || {
                let mut command_line = Command::new(command);
                command_line.args(args);
                for name in hidden {
                    command_line.env_remove(name);
                }
                command_line.envs(env);
                let started = TokioChildProcess::new(command_line)
                    .map_err(|error| format!("could not start {command}: {error}"))?;
                // rmcp puts each program into a group of its own.
                let group = started.id().and_then(|id| Pid::from_raw(id as i32));
                program = Unproven(group);
                Ok::<_, String>(started)
            };
            match client().serve_with_lifecycle(transport()?, newest).await {
                // Programs with the official Rust library end when they are asked to discover.
                Err(
                    ClientInitializeError::NoCompatibleProtocolVersion { .. }
                    | ClientInitializeError::ConnectionClosed(_),
                ) => client().serve(transport()?).await,
                running => running,
            }
        }
    };
    Ok((running.map_err(why_not_started)?, program))
}

/// The headers of a request can hold keys, which are for this server alone.
fn within_the_server() -> Policy {
    Policy::custom(|attempt| {
        let is_within = attempt.previous()[0].origin() == attempt.url().origin();
        match is_within {
            true => Policy::default().redirect(attempt),
            false => attempt.stop(),
        }
    })
}

fn is_on_this_machine(url: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(url) else {
        return false;
    };
    let host = url.host_str().unwrap_or_default();
    let address = host.trim_matches(['[', ']']).parse::<IpAddr>();
    address.is_ok_and(|address| address.is_loopback() || address.is_unspecified())
        || host == "localhost"
        || host.ends_with(".localhost")
}

fn client() -> ClientConfig {
    let name = Implementation::new("attnx", env!("CARGO_PKG_VERSION"));
    ClientConfig::new(ClientCapabilities::default(), name)
}

/// The errors of rmcp hold the names of its types, which tell a person nothing.
fn why_not_started(error: ClientInitializeError) -> String {
    match error {
        ClientInitializeError::TransportError { error, .. } => why_not_sent(error.error),
        ClientInitializeError::LegacyFallbackFailed { fallback, .. } => why_not_started(*fallback),
        error => short(whole(error)),
    }
}

fn why_failed(error: ServiceError) -> String {
    match error {
        ServiceError::TransportSend(error) => why_not_sent(error.error),
        error => short(whole(error)),
    }
}

/// The address of the server can hold a key, so it stays out.
fn why_not_sent(error: Box<dyn Error + Send + Sync>) -> String {
    short(match error.downcast() {
        Ok(error) => match *error {
            StreamableHttpError::Client(error) => whole(reqwest::Error::without_url(error)),
            error => whole(error),
        },
        Err(error) => whole(&*error),
    })
}

/// A server can say anything in an error.
fn short(mut text: String) -> String {
    text.truncate(text.floor_char_boundary(MAX_BYTES));
    text
}

/// Whether the next request would fail in the same way. A server that answers with an error is there.
fn is_out_of_reach(error: &ServiceError) -> bool {
    let ServiceError::TransportSend(error) = error else {
        return false;
    };
    match error.error.downcast_ref() {
        Some(StreamableHttpError::<reqwest::Error>::Client(error)) => error.is_connect(),
        Some(_) => false,
        None => true,
    }
}

impl Server {
    /// Starts the server again when it has ended.
    async fn call(&self, asked: CallToolRequestParams) -> Result<CallToolResult, String> {
        let failed_starts = self.failed_starts.get();
        let mut connection = self.connection.lock().await;
        if connection.has_ended() {
            if self.failed_starts.get() > failed_starts {
                // Another call has just tried it, while this one waited.
                return Err(self.why_not_started.borrow().clone());
            }
            let _ = connection.running.close_with_timeout(STOP).await;
            match start(&self.how, &self.hidden).await {
                Ok((running, _)) => *connection = Connection::new(running),
                Err(why) => {
                    self.failed_starts.set(failed_starts + 1);
                    self.why_not_started.replace(why.clone());
                    return Err(why);
                }
            }
        }
        let (peer, is_broken) = (
            connection.running.peer().clone(),
            connection.is_broken.clone(),
        );
        drop(connection);
        // Dropping it tells the server that nobody waits any more.
        let result = peer.call_tool(asked).await;
        result.map_err(|error| {
            is_broken.set(is_broken.get() || is_out_of_reach(&error));
            why_failed(error)
        })
    }
}

struct McpTool {
    server: Rc<Server>,
    /// What the server calls it.
    name: String,
    spec: ToolSpec,
}

impl Tool for McpTool {
    fn spec(&self) -> ToolSpec {
        self.spec.clone()
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let failed = |why| {
                let server = &self.server.name;
                ToolError::Failed(format!("The MCP server {server} failed: {why}."))
            };
            let asked = CallToolRequestParams::new(self.name.clone());
            let asked = asked.with_arguments(call.arguments()?);
            let result = self.server.call(asked).await;
            Ok(output(result.map_err(failed)?))
        }
        .boxed_local()
    }
}

/// What a model can take of a result.
fn output(result: CallToolResult) -> ToolOutput {
    let mut content = Content::default();
    for block in result.content {
        content.push(block);
    }
    if let (Some(value), true) = (result.structured_content, content.parts.is_empty()) {
        content.text(&value.to_string());
    }
    let missing = (content.missing > 0).then(|| {
        format!(
            "The result was too long. {} bytes are missing at its end.",
            content.missing
        )
    });
    ToolOutput {
        content: content.parts,
        notes: missing.into_iter().collect(),
        is_error: result.is_error.unwrap_or_default(),
        ..ToolOutput::default()
    }
}

#[derive(Default)]
struct Content {
    parts: Vec<Part>,
    /// How much text there is.
    held: usize,
    /// How much text did not fit.
    missing: usize,
}

impl Content {
    fn push(&mut self, block: ContentBlock) {
        use ResourceContents::{BlobResourceContents, TextResourceContents};
        match block {
            ContentBlock::Text(text) => self.text(&text.text),
            ContentBlock::Image(image) => self.bytes("image", &image.mime_type, &image.data),
            ContentBlock::Audio(audio) => self.bytes("audio", &audio.mime_type, &audio.data),
            ContentBlock::ResourceLink(link) => self.text(&format!("{}: {}", link.name, link.uri)),
            ContentBlock::Resource(EmbeddedResource {
                resource: TextResourceContents { uri, text, .. },
                ..
            }) => self.text(&format!("{uri}:\n{text}")),
            ContentBlock::Resource(EmbeddedResource {
                resource:
                    BlobResourceContents {
                        uri,
                        mime_type,
                        blob,
                        ..
                    },
                ..
            }) => self.bytes(&uri, &mime_type.unwrap_or_default(), &blob),
            other => self.text(&json!(other).to_string()),
        }
    }

    fn text(&mut self, text: &str) {
        let end = text.floor_char_boundary(MAX_BYTES - self.held);
        self.held += end;
        self.missing += text.len() - end;
        if end > 0 {
            self.parts.push(Part::text(&text[..end]));
        }
    }

    fn bytes(&mut self, name: &str, mime_type: &str, base64: &str) {
        let image = BASE64_STANDARD.decode(base64).ok();
        match image.and_then(|bytes| show_image(name, &bytes)) {
            Some(Ok(image)) => self.parts.extend(image.content),
            Some(Err(why)) => self.text(&why),
            None => self.text(&format!(
                "{name} ({mime_type}) is nothing that you can see."
            )),
        }
    }
}
