//! A program that has attnx work for it.

#![allow(dead_code)]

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
    /// The last position.
    pub after: Value,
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
        let mut attnx = command.spawn().unwrap();
        let mut client = Client {
            commands: attnx.stdin.take(),
            messages: BufReader::new(attnx.stdout.take().unwrap()).lines(),
            attnx,
            after: after.clone(),
        };
        client.send(json!({
            "type": "open", "protocol": VERSION, "after": after, "setup": setup,
        }));
        client
    }

    pub fn send(&mut self, command: Value) {
        let commands = self.commands.as_mut().unwrap();
        writeln!(commands, "{command}").unwrap();
    }

    pub fn ask(&mut self, request: &str, text: &str) {
        let content = json!([{"type": "text", "text": text}]);
        self.send(json!({"type": "submit", "request": request, "content": content}));
    }

    /// Reads until a message is the right one, and returns all up to it.
    pub fn until(&mut self, is_it: impl Fn(&Value) -> bool) -> Vec<Value> {
        let mut read = Vec::new();
        loop {
            let line = self.messages.next().expect("attnx goes on").unwrap();
            let message: Value = serde_json::from_str(&line).unwrap();
            if message["type"] == "position" {
                self.after = message["after"].clone();
            }
            read.push(message);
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
