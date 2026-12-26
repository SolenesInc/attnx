//! A small, fixed models.dev and key lists. The prices and routes of real models can change.

use std::collections::BTreeMap;
use std::io::Write;
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::sync::mpsc::channel;
use std::thread;

use serde_json::{Value, json};

use super::Asked;

pub fn install(home: &Path) {
    let (result, _) = refresh(home, &[]);
    assert_eq!(result["failed"], json!({}));
}

pub fn page(source: &str) -> Value {
    let mut models = json!({});
    let mut add = |id: &str, api: &str| {
        let mut model = chat(id, "2026-03-01");
        model["api"] = json!({api:{}});
        if source == "anthropic" {
            model["capabilities"]["system_updates"] = json!(true);
        }
        if api == "messages" {
            model["limit"]["output"] = json!(128_000);
        }
        models[id] = model;
    };
    match source {
        "openai" => {
            add("gpt-6-luna", "responses");
            add("gpt-5.5", "responses");
        }
        "anthropic" => {
            add("claude-opus-5-6", "messages");
            add("claude-haiku-5-5", "messages");
        }
        _ => {
            add("deepseek-v4.1-flash", "chat-completions");
            add("glm-5.3", "responses");
            add("gpt-6-luna", "responses");
            add(
                "qwen3.8-max",
                if source == "opencode-go" {
                    "messages"
                } else {
                    "responses"
                },
            );
            add("claude-haiku-5-5", "messages");
            add("claude-opus-4-5", "messages");
            add("claude-haiku-4-5", "messages");
            models["claude-haiku-4-5"]["capabilities"]["reasoning"] = json!({});
            models["claude-haiku-4-5"]["limit"]["output"] = json!(64_000);
        }
    }
    json!({"id":source, "models":models})
}

pub fn ok(body: Value) -> String {
    format!("200 OK\r\nETag: \"new\"\r\n\r\n{body}")
}
pub const SAME: &str = "304 Not Modified\r\n\r\n";
pub const GO: &str = "/opencode-go.json";
pub const GO_IDS: &str = "/inference/go/v1/models";
pub const PAID_IDS: &str = "/inference/v1/models";

/// The four facts can come in any order. A key adds requests to the matching providers.
pub fn refresh(home: &Path, replies: &[(&str, String)]) -> (Value, BTreeMap<String, Asked>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let mut command = Command::new(env!("CARGO_BIN_EXE_attnx"));
    command.env_clear().env("HOME", home);
    command
        .arg("refresh")
        .env("ATTNX_MODELS_URL", &url)
        .env("ATTNX_OPENCODE_URL", &url)
        .env("OPENAI_BASE_URL", format!("{url}/openai/v1"))
        .env("ANTHROPIC_BASE_URL", format!("{url}/anthropic"));
    let mut responses = BTreeMap::new();
    for name in ["openai", "anthropic", "opencode", "opencode-go"] {
        responses.insert(format!("/{name}.json"), ok(page(name)));
    }
    for (path, response) in replies {
        match *path {
            GO_IDS | PAID_IDS => {
                command.env("OPENCODE_API_KEY", "shared");
            }
            "/openai/v1/models" => {
                command.env("OPENAI_API_KEY", "open-key");
            }
            "/anthropic/v1/models" => {
                command.env("ANTHROPIC_API_KEY", "claude-key");
            }
            _ => {}
        }
        responses.insert(path.to_string(), response.clone());
    }
    let (heard, requests) = channel();
    thread::spawn(move || {
        while !responses.is_empty() {
            let (mut stream, _) = listener.accept().unwrap();
            let request = Asked::read(&stream);
            let path = request.what.strip_prefix("GET ").unwrap();
            let response = responses.remove(path).unwrap();
            heard.send((path.to_owned(), request)).unwrap();
            write!(stream, "HTTP/1.1 {response}").unwrap();
        }
    });
    let output = command.output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let result = serde_json::from_slice(&output.stdout).unwrap();
    (result, requests.try_iter().collect())
}

pub fn chat(id: &str, date: &str) -> Value {
    json!({
        "id": id, "type": "chat", "family": "sample", "name": "The sample", "release_date": date,
        "limit": {"context": 500_000, "input": 420_000, "output": 75_000},
        "capabilities": {"tools":{"supported":true}, "system_updates":false, "reasoning":{"effort":["low","high"]}},
        "cost":{"text":{"input":{"price":0.125},"output":{"price":0.5}}},
        "api":{"chat-completions":{"base_url":"https://wrong.example/"}}
    })
}

pub fn ids(names: &[&str]) -> String {
    ok(json!({"data": names.iter().map(|name| json!({"id":name})).collect::<Vec<_>>()}))
}
