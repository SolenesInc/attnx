//! `attnx serve --stdio` as another program has it, with a service in place of OpenAI's.

mod client;
mod service;

use std::fs::{self, File};
use std::io::{Read, Write};
use std::process::Command;

use client::{Client, is_call, is_idle};
use serde_json::{Value, json};
use service::{Reply, Service, called, said, whole};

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
fn a_command_in_the_background_ends_with_attnx_and_the_model_hears_of_it() {
    let folder = tempfile::tempdir().unwrap();
    let pulse = folder.path().join("pulse");
    let made = Command::new("mkfifo").arg(&pulse).status().unwrap();
    assert!(made.success());
    let command = "exec 3>pulse; echo ready >&3; sleep 1000";
    let call = called("a", "bash", json!({"command": command, "background": true}));
    let service = Service::new([whole([call]), whole([said("It runs.")])]);
    let mut client = Client::start(&folder, &service, &Value::Null);
    client.until(is_idle);
    client.ask("r1", "go");
    let asked = client.until(is_call("asking"));
    let call = asked.last().unwrap()["id"].clone();
    client.send(json!({"type": "decide", "call": call, "decision": "allow"}));
    client.until(|message| *message == json!({"type": "background", "calls": [call]}));
    let mut pulse = File::open(pulse).unwrap();
    pulse.read_exact(&mut [0; 6]).unwrap();
    client.until(is_idle);
    client.attnx.kill().unwrap();
    client.attnx.wait().unwrap();
    // Ends once nothing is left of the command.
    pulse.read_to_end(&mut Vec::new()).unwrap();

    let service = Service::new([whole([said("I see.")])]);
    let mut client = Client::start(&folder, &service, &client.after);
    let rest = client.until(|message| message["item"]["kind"] == "end");
    let heard = rest
        .iter()
        .find(|message| message["item"]["kind"] == "background");
    let heard = &heard.unwrap()["item"];
    assert_eq!(
        (&heard["call"], &heard["end"]),
        (&call, &json!("interrupted"))
    );
    let request = service.requests.recv().unwrap().to_string();
    assert!(request.contains("bash was interrupted"), "{request}");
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
fn a_client_that_names_no_model_gets_the_first_one() {
    let folder = tempfile::tempdir().unwrap();
    let service = Service::new([whole([said("Hello.")])]);
    let mut client = Client::start(&folder, &service, &Value::Null);
    let opened = client.until(|message| message["type"] == "opened").pop();
    let models = opened.unwrap()["models"].take();
    assert!(models.as_array().unwrap().len() > 1);
    assert!(
        models
            .as_array()
            .unwrap()
            .iter()
            .all(|model| matches!(model["provider"].as_str(), Some("openai" | "anthropic")))
    );
    client.send(json!({"type": "configure", "setup": {"cwd": folder.path()}}));
    client.ask("r1", "hi");
    assert_eq!(service.requests.recv().unwrap()["model"], models[0]["id"]);
}

#[test]
fn a_program_can_offer_the_models() {
    let home = tempfile::tempdir().unwrap();
    let mut attnx = Command::new(env!("CARGO_BIN_EXE_attnx"));
    // Someone who is signed in gets the models of their plan.
    attnx
        .env("HOME", home.path())
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("XDG_CACHE_HOME");
    attnx.arg("models").env_remove("OPENAI_API_KEY");
    attnx
        .env_remove("ANTHROPIC_API_KEY")
        .env("OPENCODE_API_KEY", "from the login environment");
    let models: Vec<Value> = serde_json::from_slice(&attnx.output().unwrap().stdout).unwrap();
    assert!(
        models
            .iter()
            .all(|model| model["provider"] == "openai" || model["provider"] == "anthropic")
    );
    let luna = models.iter().find(|model| model["id"] == "gpt-6-luna");
    let expected = json!({
        "provider": "openai",
        "id": "gpt-6-luna",
        "name": "GPT-6 Luna",
        "contextWindow": 1_050_000,
        "compactAt": 272_000,
        "price": {"input": 0.1, "output": 0.5}, "more": false,
        "efforts": ["none", "low", "medium", "high", "xhigh", "max"],
    });
    assert_eq!(luna, Some(&expected));
    let opus = models.iter().find(|model| model["id"] == "claude-opus-5-6");
    let expected = json!({
        "provider": "anthropic",
        "id": "claude-opus-5-6",
        "name": "Claude Opus 5.6",
        "contextWindow": 1_000_000,
        "compactAt": 872_000,
        "price": {"input": 4.0, "output": 20.0}, "more": false,
        "efforts": ["low", "medium", "high", "xhigh", "max"],
    });
    assert_eq!(opus, Some(&expected));
}

/// `0.1.0.db` is a session that attnx 0.1.0 wrote. Its older part was compacted, and attnx was killed in a
/// program whose first command had run and whose second one waited for a decision. A program that carries
/// attnx moves to each release by itself, so all of them have to go on with it.
#[test]
fn a_session_of_an_earlier_release_goes_on() {
    let folder = tempfile::tempdir().unwrap();
    let written = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/sessions/0.1.0.db");
    fs::copy(written, folder.path().join("session.db")).unwrap();
    let service = Service::new([whole([said("Done.")])]);
    let mut client = Client::start(&folder, &service, &Value::Null);

    let shown = client.until(is_call("asking"));
    let mut texts: Vec<_> = shown
        .iter()
        .filter(|message| message["item"]["kind"] == "text")
        .map(|message| &message["item"]["text"])
        .collect();
    texts.dedup();
    assert_eq!(texts, ["The first answer.", "The second answer."]);
    let call = shown.last().unwrap();
    assert_eq!(call["item"]["arguments"]["command"], "echo two");
    client.send(json!({"type": "decide", "call": call["id"], "decision": "allow"}));
    client.until(is_idle);

    let request = service.requests.recv().unwrap().to_string();
    assert!(request.contains("The summary of it."), "{request}");
    assert!(!request.contains("The first answer."), "{request}");
    assert!(request.contains(r"one\ntwo\n"), "{request}");
}
