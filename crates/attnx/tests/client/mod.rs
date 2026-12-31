//! A program that has attnx work for it over protocol 2 stdio JSONL.

#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Lines, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use attnx_protocol::VERSION;
use serde_json::{Value, json};
use tempfile::TempDir;

use crate::service::Service;

pub struct Client {
    pub attnx: Child,
    pub commands: Option<ChildStdin>,
    pub messages: Lines<BufReader<ChildStdout>>,
    /// Messages already read while waiting for a hold, drained by `until`/`until_raw` first.
    buffered: VecDeque<Value>,
    /// Followed conversation ID (defaults to initial root `1`).
    pub root: u64,
    /// The last committed position for `root`.
    pub after: Value,
    /// Active holds on `root`, keyed by call item ID -> task ID.
    pub holds: HashMap<String, u64>,
    /// Monotonic request counter for helper commands.
    next_req: u64,
}

impl Client {
    pub fn start(folder: &TempDir, service: &Service, after: &Value) -> Self {
        Self::start_with(folder, service, after, &json!({}))
    }

    /// Starts attnx with MCP servers too.
    pub fn start_with(folder: &TempDir, service: &Service, after: &Value, servers: &Value) -> Self {
        let setup = json!({
            "cwd": folder.path(),
            "model": {"provider": "openai", "model": "one"},
            "instructions": "Be kind.",
            "freeTools": ["read"],
        });
        let mut command = Self::command(folder, service);
        command.env("ATTNX_MCP_SERVERS", servers.to_string());
        Self::open(&mut command, after, setup)
    }

    pub fn command(folder: &TempDir, service: &Service) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_attnx"));
        command
            .args(["serve", "--stdio", "--session"])
            .arg(folder.path().join("session.db"))
            .env("HOME", folder.path().join("home"))
            .env("TMPDIR", folder.path())
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("XDG_CACHE_HOME")
            .env_remove("OPENCODE_API_KEY")
            .env("OPENAI_API_KEY", "secret key")
            .env("OPENAI_BASE_URL", &service.url)
            .env_remove("ANTHROPIC_API_KEY")
            .env_remove("ATTNX_MCP_SERVERS")
            .env("ATTNX_OPENCODE_URL", service.url.trim_end_matches("/v1"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        command
    }

    pub fn open(command: &mut Command, after: &Value, setup: Value) -> Self {
        Self::open_with(command, after, setup, json!({}))
    }

    pub fn open_with(command: &mut Command, after: &Value, setup: Value, extra: Value) -> Self {
        let mut attnx = command.spawn().unwrap();
        let conversation = extra
            .get("conversation")
            .and_then(|v| v.as_u64())
            .unwrap_or(1);
        let mut client = Client {
            commands: attnx.stdin.take(),
            messages: BufReader::new(attnx.stdout.take().unwrap()).lines(),
            buffered: VecDeque::new(),
            attnx,
            root: conversation,
            after: after.clone(),
            holds: HashMap::new(),
            next_req: 0,
        };
        client.send(json!({
            "type": "hello",
            "protocol": VERSION,
        }));
        client.send(json!({
            "type": "subscribeProfile",
        }));
        let mut follow = json!({
            "type": "follow",
            "conversation": conversation,
            "after": after,
            "setup": setup,
        });
        if let Some(actor) = extra.get("actor").or_else(|| extra.get("mainActor")) {
            follow["actor"] = actor.clone();
        }
        client.send(follow);
        client
    }

    pub fn send(&mut self, command: Value) {
        let commands = self.commands.as_mut().unwrap();
        writeln!(commands, "{command}").unwrap();
    }

    pub fn req(&mut self) -> String {
        self.next_req += 1;
        format!("auto-{}", self.next_req)
    }

    pub fn work(&mut self, subject: Value, request: &str, op: Value) {
        let mut cmd = json!({
            "type": "work",
            "subject": subject,
            "request": request,
        });
        cmd.as_object_mut()
            .unwrap()
            .extend(op.as_object().unwrap().clone());
        self.send(cmd);
    }

    pub fn work_main(&mut self, request: &str, op: Value) {
        self.work(json!({"conversation": self.root}), request, op);
    }

    pub fn ask(&mut self, request: &str, text: &str) {
        let content = json!([{"type": "text", "text": text}]);
        self.work_main(request, json!({"op": "submit", "content": content}));
    }

    pub fn configure(&mut self, setup: Value) {
        let req = self.req();
        self.work_main(&req, json!({"op": "configure", "setup": setup}));
    }

    pub fn stop(&mut self) {
        let req = self.req();
        self.work_main(&req, json!({"op": "stop"}));
    }

    pub fn wait_mcp_ready(&mut self, server: &str) {
        self.until_raw(|m| m["type"] == "mcpReady" && m["server"] == server);
    }

    fn read_next_raw(&mut self) -> Value {
        let line = self.messages.next().expect("attnx goes on").unwrap();
        let message: Value = serde_json::from_str(&line).unwrap();
        self.track(&message);
        message
    }

    fn next_raw(&mut self) -> Value {
        if let Some(message) = self.buffered.pop_front() {
            return message;
        }
        self.read_next_raw()
    }

    fn wait_for_hold(&mut self, call_id: &str) -> u64 {
        while !self.holds.contains_key(call_id) {
            let message = self.read_next_raw();
            self.buffered.push_back(message);
        }
        self.holds[call_id]
    }

    pub fn decide_main(&mut self, call: &Value, decision: Value) {
        let call_id = call.as_str().expect("call id string");
        let task = self.wait_for_hold(call_id);
        let req = self.req();
        let mut op = json!({"op": "decide", "call": call_id, "task": task});
        op.as_object_mut()
            .unwrap()
            .extend(decision.as_object().unwrap().clone());
        self.work_main(&req, op);
    }

    pub fn allow_main(&mut self, call: &Value) {
        self.decide_main(call, json!({"decision": "allow"}));
    }

    fn main_subject(&self) -> Value {
        json!({"conversation": self.root})
    }

    fn track(&mut self, message: &Value) {
        let main_sub = self.main_subject();
        match message["type"].as_str() {
            Some("registry") => {
                if message["full"] == true {
                    self.holds.clear();
                }
                if let Some(changed) = message["changed"].as_array() {
                    for work in changed {
                        if work["subject"] == main_sub {
                            self.holds.clear();
                            if let Some(holds) = work["holds"].as_array() {
                                for hold in holds {
                                    if let (Some(c), Some(t)) =
                                        (hold["call"].as_str(), hold["task"].as_u64())
                                    {
                                        self.holds.insert(c.to_owned(), t);
                                    }
                                }
                            }
                        }
                    }
                }
                if let Some(removed) = message["removed"].as_array() {
                    for sub in removed {
                        if *sub == main_sub {
                            self.holds.clear();
                        }
                    }
                }
            }
            Some("stream") if message["subject"] == main_sub => {
                let frame = &message["frame"];
                if frame["type"] == "position" {
                    self.after = frame["after"].clone();
                }
            }
            _ => {}
        }
    }

    /// Reads raw protocol-2 messages until `is_it` matches (receiving the raw message),
    /// returning all raw messages read up to and including the match.
    pub fn until_raw(&mut self, is_it: impl Fn(&Value) -> bool) -> Vec<Value> {
        let mut read = Vec::new();
        loop {
            let message = self.next_raw();
            read.push(message);
            if is_it(read.last().unwrap()) {
                return read;
            }
        }
    }

    /// Reads until `is_it` matches either a top-level message or an unwrapped `root` stream frame.
    /// Returns the list of unwrapped `root` frames / top-level messages.
    pub fn until(&mut self, is_it: impl Fn(&Value) -> bool) -> Vec<Value> {
        let main_sub = self.main_subject();
        let mut read = Vec::new();
        loop {
            let message = self.next_raw();
            let view = if message["type"] == "stream" && message["subject"] == main_sub {
                message["frame"].clone()
            } else {
                message
            };
            read.push(view);
            if is_it(read.last().unwrap()) {
                return read;
            }
        }
    }
}

pub fn is_call(status: &'static str) -> impl Fn(&Value) -> bool {
    move |message| message["item"]["status"] == status
}

pub fn is_idle(message: &Value) -> bool {
    message["type"] == "status" && message["working"] == false
}

pub fn model_call(lines: &[Value]) -> &Value {
    lines
        .iter()
        .map(|line| &line["event"])
        .find(|event| event["event"] == "modelCalled")
        .unwrap()
}
