use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;
use std::net::IpAddr;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::time::Duration;

use attnx_agent::{Call, Host, MAX_BYTES, PROGRAM_MAX_BYTES, Section, Tool, ToolError, ToolOutput};
use attnx_models::{Part, ToolSpec};
use attnx_tools::show_image;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::{LocalBoxFuture, join_all};
use futures::lock::Mutex;
use reqwest::redirect::Policy;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ClientCapabilities, ClientConfig, ContentBlock,
    EmbeddedResource, Implementation, ProtocolVersion, RequestMetaObject, ResourceContents,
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
use tokio::task::JoinHandle;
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
        /// Explicitly marks attn's own MCP server so per-call `_meta["attn/actor"]` is attached.
        #[serde(default)]
        attn: bool,
        /// The tools, by the server's own names, that only the conversations have whose
        /// `Setup::extra_tools` name them.
        #[serde(default)]
        withheld: Vec<String>,
    },
    Program {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: HashMap<String, String>,
        /// Explicitly marks attn's own MCP server so per-call `_meta["attn/actor"]` is attached.
        #[serde(default)]
        attn: bool,
        /// The tools, by the server's own names, that only the conversations have whose
        /// `Setup::extra_tools` name them.
        #[serde(default)]
        withheld: Vec<String>,
    },
}

impl McpServer {
    fn is_attn(&self) -> bool {
        match self {
            McpServer::Http { attn, .. } | McpServer::Program { attn, .. } => *attn,
        }
    }

    fn withheld(&self) -> &[String] {
        match self {
            McpServer::Http { withheld, .. } | McpServer::Program { withheld, .. } => withheld,
        }
    }

    /// A misspelled name would leave the tool that it means to every conversation.
    fn withheld_in_vain(&self, tools: &[rmcp::model::Tool]) -> Vec<String> {
        let is_there = |name: &String| tools.iter().any(|tool| tool.name == name.as_str());
        let in_vain = self.withheld().iter().filter(|name| !is_there(name));
        in_vain
            .map(|name| {
                format!("cannot withhold tool {name:?} because the server does not offer it")
            })
            .collect()
    }
}

/// The MCP servers whose tools an agent has (synchronous startup for standalone `attnx run`).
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

/// Asynchronous lifecycle event emitted by [`McpManager`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum McpNotice {
    Problem(McpProblem),
    Ready { server: String, tools: Vec<String> },
}

type Running = RunningService<RoleClient, ClientConfig>;
type RefreshFn = Rc<dyn Fn(Rc<Server>, Vec<rmcp::model::Tool>, Option<String>)>;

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
    on_refresh: Option<RefreshFn>,
    active_calls: Cell<usize>,
    drain_waiter: RefCell<Option<oneshot::Sender<()>>>,
}

struct CallGuard<'a>(&'a Server);

impl<'a> CallGuard<'a> {
    fn new(server: &'a Server) -> Self {
        server.active_calls.set(server.active_calls.get() + 1);
        Self(server)
    }
}

impl Drop for CallGuard<'_> {
    fn drop(&mut self) {
        let remaining = self.0.active_calls.get().saturating_sub(1);
        self.0.active_calls.set(remaining);
        if remaining == 0
            && let Some(tx) = self.0.drain_waiter.borrow_mut().take()
        {
            let _ = tx.send(());
        }
    }
}

impl Server {
    /// Resolves once every tool call currently running on this server has finished.
    async fn wait_for_active_calls(&self) {
        if self.active_calls.get() == 0 {
            return;
        }
        let (tx, rx) = oneshot::channel();
        *self.drain_waiter.borrow_mut() = Some(tx);
        if self.active_calls.get() == 0 {
            let _ = self.drain_waiter.borrow_mut().take();
            return;
        }
        let _ = rx.await;
    }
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
            how.withheld_in_vain(&tools)
                .into_iter()
                .for_each(&mut problem);
            let instructions = running
                .peer_info()
                .and_then(|info| info.instructions.clone());
            if let Some(instructions) = instructions {
                host = host.section(instructions_section(&name, instructions));
            }
            let server = Rc::new(Server {
                name: name.clone(),
                how,
                hidden: hidden.clone(),
                connection: Mutex::new(Connection::new(running)),
                failed_starts: Cell::default(),
                why_not_started: RefCell::default(),
                on_refresh: None,
                active_calls: Cell::default(),
                drain_waiter: RefCell::default(),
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
            server.close().await;
        });
        join_all(stops).await;
    }
}

/// Asynchronous, live-updatable MCP server manager for `attnx serve`.
///
/// Servers connect on local background tasks after the database and socket are open, are keyed and
/// diffed by server name on `UpdateConfig`, refresh their tools and instructions on reconnect, and
/// stop cleanly on shutdown.
#[derive(Clone)]
pub struct McpManager(Rc<McpManagerInner>);

struct McpManagerInner {
    host: Rc<Host>,
    hidden: Vec<String>,
    notify: Rc<dyn Fn(McpNotice)>,
    state: RefCell<McpManagerState>,
}

#[derive(Default)]
struct McpManagerState {
    next_gen: u64,
    entries: BTreeMap<String, ManagedServer>,
    problems: BTreeMap<String, Vec<McpProblem>>,
    /// Retiring servers draining in-flight calls; sending on the oneshot forces immediate close on
    /// process shutdown.
    stopping: Vec<(oneshot::Sender<()>, JoinHandle<()>)>,
}

struct ManagedServer {
    generation: u64,
    raw_config: Value,
    cancel: Option<oneshot::Sender<()>>,
    server: Option<Rc<Server>>,
}

impl ManagedServer {
    /// True when the initial connect failed and no connect is currently in flight.
    fn is_failed(&self) -> bool {
        self.server.is_none() && self.cancel.is_none()
    }
}

impl McpManager {
    pub fn new(host: Rc<Host>, hidden: &[&str], notify: impl Fn(McpNotice) + 'static) -> Self {
        Self(Rc::new(McpManagerInner {
            host,
            hidden: hidden.iter().map(|s| (*s).into()).collect(),
            notify: Rc::new(notify),
            state: RefCell::default(),
        }))
    }

    /// Diffs the desired MCP servers against the active set by server name.
    ///
    /// - Unchanged live or connecting entries keep their connection (or in-flight connect).
    /// - Unchanged entries whose previous connect failed are restarted cleanly.
    /// - Removed or changed entries cancel in-flight connects, swap/remove their tools on `Host`,
    ///   and let any in-flight tool calls on the old server finish before closing it.
    /// - New or changed entries connect asynchronously on the `LocalSet`.
    pub fn apply(&self, desired: BTreeMap<String, Value>) {
        let mut to_stop = Vec::new();
        let mut to_start = Vec::new();

        {
            let mut state = self.0.state.borrow_mut();
            state.stopping.retain(|(_, h)| !h.is_finished());

            let obsolete: Vec<String> = state
                .entries
                .iter()
                .filter(|&(name, entry)| {
                    desired.get(name) != Some(&entry.raw_config) || entry.is_failed()
                })
                .map(|(name, _)| name.clone())
                .collect();

            for name in obsolete {
                if let Some(mut entry) = state.entries.remove(&name) {
                    drop(entry.cancel.take());
                    if let Some(server) = entry.server.take() {
                        to_stop.push(server);
                    }
                }
                state.problems.remove(&name);
                self.0.host.remove_mcp_server(&name);
            }

            for (name, raw_config) in desired {
                if state.entries.contains_key(&name) {
                    continue;
                }
                state.next_gen += 1;
                let generation = state.next_gen;
                let (cancel_tx, cancel_rx) = oneshot::channel();
                state.entries.insert(
                    name.clone(),
                    ManagedServer {
                        generation,
                        raw_config: raw_config.clone(),
                        cancel: Some(cancel_tx),
                        server: None,
                    },
                );
                to_start.push((name, generation, raw_config, cancel_rx));
            }
        }

        if !to_stop.is_empty() {
            let mut state = self.0.state.borrow_mut();
            for server in to_stop {
                let (force_tx, force_rx) = oneshot::channel();
                let handle = tokio::task::spawn_local(async move {
                    tokio::select! {
                        biased;
                        _ = force_rx => {}
                        _ = server.wait_for_active_calls() => {}
                    }
                    server.close().await;
                });
                state.stopping.push((force_tx, handle));
            }
        }

        for (name, generation, raw_config, cancel_rx) in to_start {
            let manager = self.clone();
            tokio::task::spawn_local(async move {
                manager
                    .connect_entry(name, generation, raw_config, cancel_rx)
                    .await;
            });
        }
    }

    /// Retries any managed entries whose previous initial connect failed (leaving live and
    /// currently connecting servers untouched).
    pub fn retry_failed(&self) {
        let mut to_start = Vec::new();
        {
            let mut state = self.0.state.borrow_mut();
            let failed_names: Vec<String> = state
                .entries
                .iter()
                .filter(|(_, entry)| entry.is_failed())
                .map(|(name, _)| name.clone())
                .collect();
            for name in failed_names {
                state.problems.remove(&name);
                state.next_gen += 1;
                let generation = state.next_gen;
                let (cancel_tx, cancel_rx) = oneshot::channel();
                if let Some(entry) = state.entries.get_mut(&name) {
                    entry.generation = generation;
                    entry.cancel = Some(cancel_tx);
                    to_start.push((name, generation, entry.raw_config.clone(), cancel_rx));
                }
            }
        }
        for (name, generation, raw_config, cancel_rx) in to_start {
            let manager = self.clone();
            tokio::task::spawn_local(async move {
                manager
                    .connect_entry(name, generation, raw_config, cancel_rx)
                    .await;
            });
        }
    }

    async fn connect_entry(
        self,
        name: String,
        generation: u64,
        raw_config: Value,
        cancel_rx: oneshot::Receiver<()>,
    ) {
        let how: McpServer = match serde_json::from_value(raw_config) {
            Ok(how) => how,
            Err(_) => {
                self.record_error(
                    &name,
                    generation,
                    "its settings name no url and no command, or are not right".into(),
                );
                return;
            }
        };

        let hidden = self.0.hidden.clone();
        let started = tokio::select! {
            biased;
            _ = cancel_rx => return,
            res = start(&how, &hidden) => res,
        };

        let (mut running, tools) = match started {
            Ok(started) => started,
            Err(why) => {
                self.record_error(&name, generation, why);
                return;
            }
        };

        let still_current = self
            .0
            .state
            .borrow()
            .entries
            .get(&name)
            .is_some_and(|e| e.generation == generation);
        if !still_current {
            let _ = running.close_with_timeout(STOP).await;
            return;
        }

        let instructions = running
            .peer_info()
            .and_then(|info| info.instructions.clone());
        let weak: Weak<McpManagerInner> = Rc::downgrade(&self.0);
        let refresh_name = name.clone();
        let on_refresh: RefreshFn = Rc::new(move |server, tools, instructions| {
            if let Some(inner) = weak.upgrade() {
                McpManager(inner).install_overlay(
                    &refresh_name,
                    generation,
                    server,
                    tools,
                    instructions,
                );
            }
        });
        let server = Rc::new(Server {
            name: name.clone(),
            how,
            hidden,
            connection: Mutex::new(Connection::new(running)),
            failed_starts: Cell::default(),
            why_not_started: RefCell::default(),
            on_refresh: Some(on_refresh),
            active_calls: Cell::default(),
            drain_waiter: RefCell::default(),
        });

        let still_current = {
            let mut state = self.0.state.borrow_mut();
            match state.entries.get_mut(&name) {
                Some(entry) if entry.generation == generation => {
                    entry.cancel = None;
                    entry.server = Some(server.clone());
                    true
                }
                _ => false,
            }
        };
        if !still_current {
            server.close().await;
            return;
        }

        self.install_overlay(&name, generation, server, tools, instructions);
    }

    fn record_error(&self, name: &str, generation: u64, why: String) {
        let mut state = self.0.state.borrow_mut();
        let Some(entry) = state.entries.get_mut(name) else {
            return;
        };
        if entry.generation != generation {
            return;
        }
        entry.cancel = None;
        let problem = McpProblem {
            server: name.to_owned(),
            why,
        };
        state
            .problems
            .insert(name.to_owned(), vec![problem.clone()]);
        drop(state);
        (self.0.notify)(McpNotice::Problem(problem));
    }

    fn install_overlay(
        &self,
        name: &str,
        generation: u64,
        server: Rc<Server>,
        tools: Vec<rmcp::model::Tool>,
        instructions: Option<String>,
    ) {
        let still_current = self
            .0
            .state
            .borrow()
            .entries
            .get(name)
            .is_some_and(|e| e.generation == generation);
        if !still_current {
            return;
        }

        let mut seen = HashSet::new();
        let mut installed: Vec<Rc<dyn Tool>> = Vec::new();
        let mut tool_names: Vec<String> = Vec::new();
        let in_vain = server.how.withheld_in_vain(&tools).into_iter();
        let mut problems: Vec<McpProblem> = in_vain
            .map(|why| McpProblem {
                server: name.to_owned(),
                why,
            })
            .collect();

        for tool in tools {
            let full = full_name(name, &tool.name);
            if full.len() > LONGEST_NAME
                || !seen.insert(full.clone())
                || self.0.host.has_tool_outside_mcp(name, &full)
            {
                problems.push(McpProblem {
                    server: name.to_owned(),
                    why: format!("its tool {} has a name that cannot be used", tool.name),
                });
                continue;
            }
            let description = tool.description.map(String::from).or(tool.title);
            tool_names.push(full.clone());
            installed.push(Rc::new(McpTool {
                server: server.clone(),
                name: tool.name.into(),
                spec: ToolSpec {
                    name: full,
                    description: description.unwrap_or_default(),
                    parameters: Value::Object((*tool.input_schema).clone()),
                },
            }));
        }

        let section = instructions.map(|text| instructions_section(name, text));
        self.0.host.set_mcp_server(name, installed, section);

        {
            let mut state = self.0.state.borrow_mut();
            if problems.is_empty() {
                state.problems.remove(name);
            } else {
                state.problems.insert(name.to_owned(), problems.clone());
            }
        }

        for problem in problems {
            (self.0.notify)(McpNotice::Problem(problem));
        }
        (self.0.notify)(McpNotice::Ready {
            server: name.to_owned(),
            tools: tool_names,
        });
    }

    /// Current active problems across all managed MCP servers.
    pub fn problems(&self) -> Vec<(String, String)> {
        self.0
            .state
            .borrow()
            .problems
            .values()
            .flatten()
            .map(|p| (p.server.clone(), p.why.clone()))
            .collect()
    }

    /// Cancels all in-flight connects, stops all running MCP servers (and their child processes),
    /// and clears all MCP overlays from `Host`.
    pub async fn stop_all(&self) {
        let (servers, stopping) = {
            let mut state = self.0.state.borrow_mut();
            let entries = std::mem::take(&mut state.entries);
            state.problems.clear();
            let mut servers = Vec::new();
            for (name, mut entry) in entries {
                drop(entry.cancel.take());
                self.0.host.remove_mcp_server(&name);
                if let Some(server) = entry.server.take() {
                    servers.push(server);
                }
            }
            let stopping = std::mem::take(&mut state.stopping);
            (servers, stopping)
        };

        let stops = servers.iter().map(async |server| {
            server.close().await;
        });
        join_all(stops).await;
        for (force_tx, handle) in stopping {
            let _ = force_tx.send(());
            let _ = handle.await;
        }
    }
}

fn instructions_section(name: &str, instructions: String) -> Section {
    let prefix = full_name(name, "");
    let text =
        format!("The MCP server {name}, whose tools begin with {prefix}, says:\n\n{instructions}");
    Section::new(prefix, move |_| text.clone())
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
        McpServer::Http { url, headers, .. } => {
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
        McpServer::Program {
            command, args, env, ..
        } => {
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
    async fn close(&self) {
        let mut connection = self.connection.lock().await;
        let _ = connection.running.close_with_timeout(STOP).await;
    }

    /// Starts the server again when it has ended, propagating any refreshed tools and instructions.
    async fn call(self: &Rc<Self>, asked: CallToolRequestParams) -> Result<CallToolResult, String> {
        let _call_guard = CallGuard::new(self);
        let failed_starts = self.failed_starts.get();
        let mut connection = self.connection.lock().await;
        if connection.has_ended() {
            if self.failed_starts.get() > failed_starts {
                // Another call has just tried it, while this one waited.
                return Err(self.why_not_started.borrow().clone());
            }
            let _ = connection.running.close_with_timeout(STOP).await;
            match start(&self.how, &self.hidden).await {
                Ok((running, tools)) => {
                    let instructions = running
                        .peer_info()
                        .and_then(|info| info.instructions.clone());
                    *connection = Connection::new(running);
                    if let Some(on_refresh) = &self.on_refresh {
                        on_refresh(self.clone(), tools, instructions);
                    }
                }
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

    fn is_withheld(&self) -> bool {
        self.server.how.withheld().contains(&self.name)
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let failed = |why| {
                let server = &self.server.name;
                ToolError::Failed(format!("The MCP server {server} failed: {why}."))
            };
            let mut asked =
                CallToolRequestParams::new(self.name.clone()).with_arguments(call.arguments()?);
            if self.server.how.is_attn()
                && let Some(actor) = call.actor()
            {
                let mut meta = RequestMetaObject::new();
                meta.0.insert(
                    "attn/actor".into(),
                    serde_json::to_value(actor).expect("CallActor is plain JSON"),
                );
                asked.meta = Some(meta);
            }
            let result = self.server.call(asked).await;
            Ok(output(result.map_err(failed)?, call.is_nested()))
        }
        .boxed_local()
    }
}

/// What a model or calling program can take of a result.
fn output(result: CallToolResult, nested: bool) -> ToolOutput {
    let is_error = result.is_error.unwrap_or_default();
    let mut content = Content::new(MAX_BYTES, true);
    for block in &result.content {
        content.push(block);
    }
    let structured_serialized = result
        .structured_content
        .as_ref()
        .filter(|_| content.parts.is_empty() || (nested && !is_error))
        .map(|value| serde_json::to_string(value).expect("structuredContent is JSON"));
    if content.parts.is_empty()
        && let Some(text) = &structured_serialized
    {
        content.text(text);
    }
    let program_value = (nested && !is_error).then(|| {
        program_value_of(
            &result.content,
            result.structured_content,
            structured_serialized,
        )
    });
    let missing = (content.missing > 0).then(|| {
        format!(
            "The result was too long. {} bytes are missing at its end.",
            content.missing
        )
    });
    ToolOutput {
        content: content.parts,
        notes: missing.into_iter().collect(),
        program_value,
        is_error,
        ..ToolOutput::default()
    }
}

/// Builds the structured or text value delivered to a calling program (up to `PROGRAM_MAX_BYTES`).
fn program_value_of(
    blocks: &[ContentBlock],
    structured: Option<Value>,
    serialized: Option<String>,
) -> Value {
    if let (Some(value), Some(serialized)) = (structured, serialized) {
        if serialized.len() <= PROGRAM_MAX_BYTES {
            return value;
        }
        let end = serialized.floor_char_boundary(PROGRAM_MAX_BYTES);
        let missing = serialized.len() - end;
        return Value::String(format!(
            "{}\n\n[... {missing} bytes truncated]",
            &serialized[..end]
        ));
    }
    let mut wide = Content::new(PROGRAM_MAX_BYTES, false);
    for block in blocks {
        wide.push(block);
    }
    let joined = wide
        .parts
        .into_iter()
        .filter_map(|part| match part {
            Part::Text { text } => Some(text),
            Part::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    if wide.missing > 0 {
        return Value::String(format!(
            "{joined}\n\n[... {} bytes truncated]",
            wide.missing
        ));
    }
    let trimmed = joined.trim();
    if (trimmed.starts_with('{') || trimmed.starts_with('['))
        && let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
    {
        return parsed;
    }
    Value::String(joined)
}

struct Content {
    limit: usize,
    /// True for direct/UI parts (decode images, separate parts); false for joined program text.
    keep_images: bool,
    parts: Vec<Part>,
    /// How much text there is.
    held: usize,
    /// How much text did not fit.
    missing: usize,
}

impl Content {
    fn new(limit: usize, keep_images: bool) -> Self {
        Content {
            limit,
            keep_images,
            parts: Vec::new(),
            held: 0,
            missing: 0,
        }
    }

    fn push(&mut self, block: &ContentBlock) {
        use ResourceContents::{BlobResourceContents, TextResourceContents};
        match block {
            ContentBlock::Text(text) => self.text(&text.text),
            ContentBlock::Image(image) if self.keep_images => {
                self.bytes("image", &image.mime_type, &image.data);
            }
            ContentBlock::Image(_) => {}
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
            }) => self.bytes(uri, mime_type.as_deref().unwrap_or_default(), blob),
            other => self.text(&json!(other).to_string()),
        }
    }

    fn text(&mut self, text: &str) {
        if self.missing > 0 {
            self.missing += text.len();
            return;
        }
        let sep = usize::from(!self.keep_images && !self.parts.is_empty());
        let room = self.limit.saturating_sub(self.held);
        if room <= sep && !text.is_empty() {
            self.missing += text.len();
            return;
        }
        let end = text.floor_char_boundary(room.saturating_sub(sep));
        if end == 0 && !text.is_empty() {
            self.missing += text.len();
            return;
        }
        if end > 0 {
            self.held += sep + end;
            self.parts.push(Part::text(&text[..end]));
        }
        self.missing += text.len() - end;
    }

    fn bytes(&mut self, name: &str, mime_type: &str, base64: &str) {
        if !self.keep_images {
            self.text(&format!(
                "{name} ({mime_type}) is nothing that you can see."
            ));
            return;
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn text_block(text: impl Into<String>) -> ContentBlock {
        serde_json::from_value(json!({"type": "text", "text": text.into()})).unwrap()
    }

    #[test]
    fn program_text_preserves_order_across_multibyte_boundaries_and_budgets_separators() {
        let blocks = vec![
            text_block("a".repeat(PROGRAM_MAX_BYTES - 1)),
            text_block("ééé"),
            text_block("z"),
        ];
        let value = program_value_of(&blocks, None, None);
        let text = value.as_str().unwrap();
        assert!(!text.contains("\nz\n"), "out-of-order block leaked: {text}");
        assert!(text.ends_with("[... 7 bytes truncated]"), "{text}");

        let many: Vec<_> = (0..PROGRAM_MAX_BYTES).map(|_| text_block("a")).collect();
        let value = program_value_of(&many, None, None);
        let text = value.as_str().unwrap();
        assert!(text.len() <= PROGRAM_MAX_BYTES + 64, "{}", text.len());
        assert!(text.contains("bytes truncated"));
    }
}
