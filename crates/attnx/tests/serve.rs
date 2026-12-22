//! `attnx serve --stdio` as another program has it, with a service in place of OpenAI's.

mod service;

use std::fs;
use std::io::{BufRead, BufReader, Lines, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use attnx_protocol::VERSION;
use serde_json::{Value, json};
use service::{Reply, Service, called, said, whole};
use tempfile::TempDir;

/// A program that uses attnx.
struct Client {
    attnx: Child,
    commands: Option<ChildStdin>,
    messages: Lines<BufReader<ChildStdout>>,
    /// The last position.
    after: Value,
}

impl Client {
    fn start(folder: &TempDir, service: &Service, after: &Value) -> Self {
        let mut attnx = Command::new(env!("CARGO_BIN_EXE_attnx"))
            .args(["serve", "--stdio", "--session"])
            .arg(folder.path().join("session.db"))
            .env("OPENAI_API_KEY", "secret key")
            .env("OPENAI_BASE_URL", &service.url)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut client = Client {
            commands: attnx.stdin.take(),
            messages: BufReader::new(attnx.stdout.take().unwrap()).lines(),
            attnx,
            after: after.clone(),
        };
        let setup = json!({
            "cwd": folder.path(),
            "model": {"provider": "openai", "model": "one"},
            "instructions": "Be kind.",
            "freeTools": ["read"],
        });
        client.send(json!({
            "type": "open", "protocol": VERSION, "after": after, "setup": setup,
        }));
        client.until(|message| message["type"] == "opened");
        client
    }

    fn send(&mut self, command: Value) {
        let commands = self.commands.as_mut().unwrap();
        writeln!(commands, "{command}").unwrap();
    }

    fn ask(&mut self, request: &str, text: &str) {
        let content = json!([{"type": "text", "text": text}]);
        self.send(json!({"type": "submit", "request": request, "content": content}));
    }

    /// Reads until a message is the right one, and returns all up to it.
    fn until(&mut self, is_it: impl Fn(&Value) -> bool) -> Vec<Value> {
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

fn is_call(status: &'static str) -> impl Fn(&Value) -> bool {
    move |message| message["item"]["status"] == status
}

fn is_idle(message: &Value) -> bool {
    message["type"] == "status" && message["working"] == false
}

#[test]
fn a_run_goes_on_with_its_client_after_a_kill() {
    let folder = tempfile::tempdir().unwrap();
    let call = called("a", "bash", json!({"command": "echo run >>log"}));
    let service = Service::new([whole([call])]);
    let mut client = Client::start(&folder, &service, &Value::Null);
    client.until(is_idle);
    client.ask("r1", "go");
    let asked = client.until(is_call("asking"));
    let call = asked.last().unwrap()["id"].clone();
    let request = service.requests.recv().unwrap();
    assert!(request.to_string().contains("Be kind."), "{request}");
    client.attnx.kill().unwrap();
    client.attnx.wait().unwrap();

    let service = Service::new([whole([said("Done.")])]);
    let mut client = Client::start(&folder, &service, &client.after);
    client.ask("r1", "go");
    client.send(json!({"type": "decide", "call": call, "decision": "allow"}));
    let rest = client.until(is_idle);
    let done = rest.iter().filter(|message| is_call("done")(message));
    assert_eq!(done.count(), 1);
    let is_item = |message: &&Value| message["type"] == "item";
    let last = rest.iter().rev().find(is_item).unwrap();
    assert_eq!(last["item"]["kind"], "end");
    let states = rest
        .iter()
        .filter(|message| message["type"] == "submission");
    let states: Vec<_> = states.map(|message| &message["status"]).collect();
    assert_eq!(states, ["placed"]);
    assert_eq!(
        fs::read_to_string(folder.path().join("log")).unwrap(),
        "run\n"
    );
}

#[test]
fn attnx_ends_with_its_input_and_stops_its_commands() {
    let folder = tempfile::tempdir().unwrap();
    let service = Service::new([Reply::Start(said("Hel"))]);
    let mut client = Client::start(&folder, &service, &Value::Null);
    client.ask("r1", "go");
    let begun = |message: &Value| message["item"] == json!({"kind": "text", "text": "Hel"});
    client.until(begun);
    client.commands.take();
    assert!(client.attnx.wait().unwrap().success());
    let service = Service::new([whole([said("Hello.")])]);
    let mut client = Client::start(&folder, &service, &client.after);
    let rest = client.until(is_idle);
    let whole = |message: &Value| message["item"] == json!({"kind": "text", "text": "Hello."});
    assert!(rest.iter().any(whole), "{rest:?}");
}

#[test]
fn a_client_that_does_not_read_holds_up_nothing() {
    let folder = tempfile::tempdir().unwrap();
    // More than a pipe holds.
    let long = "word ".repeat(100_000);
    let service = Service::new([whole([said(&long)]), whole([said("Done.")])]);
    let mut client = Client::start(&folder, &service, &Value::Null);
    client.ask("r1", "talk");
    client.ask("r2", "stop talking");
    service.requests.recv().unwrap();
    service.requests.recv().unwrap();
    client.commands.take();
    assert!(client.attnx.wait().unwrap().success());

    let mut client = Client::start(&folder, &service, &client.after);
    client.until(|message| message["item"] == json!({"kind": "text", "text": long}));
}

#[test]
fn attnx_ends_when_nobody_can_read_it() {
    let folder = tempfile::tempdir().unwrap();
    let call = called("a", "bash", json!({"command": "echo word; sleep 1000"}));
    let service = Service::new([whole([call])]);
    let mut client = Client::start(&folder, &service, &Value::Null);
    client.send(json!({"type": "configure", "setup": {
        "cwd": folder.path(),
        "model": {"provider": "openai", "model": "one"},
        "freeTools": ["bash"],
    }}));
    client.ask("r1", "go");
    client.until(is_call("running"));
    let Client {
        mut attnx,
        mut commands,
        messages,
        ..
    } = client;
    drop(messages);
    writeln!(commands.as_mut().unwrap(), "{}", json!({"type": "dance"})).unwrap();
    assert!(attnx.wait().unwrap().success());
}

#[test]
fn a_program_can_offer_the_models() {
    let mut attnx = Command::new(env!("CARGO_BIN_EXE_attnx"));
    attnx.arg("models").env("OPENAI_API_KEY", "secret key");
    let models: Vec<Value> = serde_json::from_slice(&attnx.output().unwrap().stdout).unwrap();
    let luna = models.iter().find(|model| model["id"] == "gpt-6-luna");
    let expected = json!({
        "provider": "openai",
        "id": "gpt-6-luna",
        "name": "GPT-6 Luna",
        "contextWindow": 1_050_000,
        "efforts": ["none", "low", "medium", "high", "xhigh", "max"],
    });
    assert_eq!(luna, Some(&expected));
}
