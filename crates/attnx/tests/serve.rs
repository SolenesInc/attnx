//! `attnx serve --stdio` as another program has it, with a service in place of OpenAI's.

mod client;
mod service;

use std::fs::{self, File};
use std::io::{Read, Write};
use std::process::Command;

use client::{Client, is_call, is_idle};
use serde_json::{Value, json};
use service::{Reply, Service, called, said, whole};

fn is_end(message: &Value) -> bool {
    message["item"]["kind"] == "end"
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
    let model = client::model_call(&rest);
    assert_eq!(model["payer"], "key");
    assert!(model.get("cost").is_none());
    assert!(model.get("listCost").is_none());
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
    for provider in ["openai", "anthropic"] {
        let model = models
            .iter()
            .find(|model| model["provider"] == provider)
            .unwrap();
        assert!(model["price"]["input"].is_number());
        assert!(model["price"]["output"].is_number());
        assert!(model["more"].is_boolean());
        assert!(model["efforts"].is_array());
    }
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

/// When a release is taken back, the one before it gets the sessions that it wrote.
#[test]
fn a_session_goes_on_that_holds_a_kind_of_failure_from_a_later_release() {
    let folder = tempfile::tempdir().unwrap();
    let refused = Reply::Refuse(401, json!({"error": {"message": "Who is it?"}}));
    let service = Service::new([refused, whole([said("Done.")])]);
    let mut client = Client::start(&folder, &service, &Value::Null);
    client.ask("r1", "go");
    client.until(is_end);
    client.commands.take();
    assert!(client.attnx.wait().unwrap().success());

    let path = folder.path().join("session.db");
    let (known, later) = (b"keyRefused", b"laterKind!");
    let mut session = fs::read(&path).unwrap();
    let mut places = Vec::new();
    for at in 0..session.len() - known.len() {
        if session[at..].starts_with(known) {
            places.push(at);
        }
    }
    assert!(!places.is_empty());
    for at in places {
        session[at..at + later.len()].copy_from_slice(later);
    }
    fs::write(&path, session).unwrap();

    let mut client = Client::start(&folder, &service, &Value::Null);
    let shown = client.until(|message| is_idle(message) || message["type"] == "refused");
    let end = shown.iter().find(|message| is_end(message));
    let end = &end.unwrap_or_else(|| panic!("no end in {shown:?}"))["item"];
    assert_eq!(end["end"], "signedOut");
    assert_eq!(end.get("failure"), None);
    assert_eq!(end["detail"], "OpenAI: Who is it?");
    client.ask("r2", "again");
    let shown = client.until(is_end);
    assert_eq!(shown.last().unwrap()["item"]["end"], "answered");
}

#[test]
fn a_saved_chat_keeps_its_route_and_compaction_point_when_the_model_leaves_the_picker() {
    use service::catalog::{self, GO, GO_IDS, PAID_IDS, ids, ok};
    for (provider, obsolete) in [
        ("openai", false),
        ("opencode-go", false),
        ("opencode-go", true),
    ] {
        let folder = tempfile::tempdir().unwrap();
        let home = folder.path().join("home");
        catalog::install(&home);
        let id = "gpt-6-luna";
        let setup = json!({"cwd":folder.path(), "model":{"provider":provider,"model":id}});
        // One answer alone fills the part left after a summary. The model says its input
        // has passed this fixture's threshold, so the next question calls for a summary.
        let mut long = said(&"a".repeat(105_000));
        long.push(json!({"type":"response.completed", "response":{"usage":{"input_tokens":425_000,"output_tokens":30_000}}}));
        let service = Service::new([
            Reply::Whole(long),
            whole([said("Summary.")]),
            whole([said("Continued.")]),
        ]);
        let mut command = Client::command(&folder, &service);
        command.env("OPENCODE_API_KEY", "shared");
        let mut client = Client::open(&mut command, &Value::Null, setup.clone());
        client.until(is_idle);
        client.ask("a", "Begin");
        client.until(is_idle);
        drop(client.commands.take());
        assert!(client.attnx.wait().unwrap().success());
        let mut go = catalog::page("opencode-go");
        let ids_on_go = if obsolete {
            go["models"][id]["status"] = json!("deprecated");
            ids(&[id, "glm-5.3"])
        } else {
            ids(&["glm-5.3"])
        };
        let (result, _) = catalog::refresh(
            &home,
            &[
                (GO, ok(go)),
                (GO_IDS, ids_on_go),
                (PAID_IDS, ids(&["glm-5.3"])),
                ("/openai/v1/models", ids(&["gpt-5.5"])),
            ],
        );
        assert_eq!(result["failed"], json!({}));
        let mut client = Client::open(&mut command, &client.after, setup);
        let lines = client.until(is_idle);
        let opened = lines.iter().find(|line| line["type"] == "opened").unwrap();
        assert!(
            !opened["models"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["provider"] == provider && m["id"] == id)
        );
        client.ask("b", "Continue");
        let lines = client.until(is_idle);
        assert!(
            lines.iter().any(|line| line["item"]["end"] == "answered"),
            "{provider}: {lines:?}"
        );
        let sent: Vec<_> = service.requests.try_iter().collect();
        assert_eq!(sent.len(), 3, "{provider}");
        assert!(sent[2]["input"].to_string().contains("Summary."));
    }
}

#[test]
fn bash_description_is_advertised_and_forwarded_in_serve() {
    let folder = tempfile::tempdir().unwrap();
    let args = json!({"command": "echo hi", "description": "Print a greeting"});
    let call = called("a", "bash", args.clone());
    let service = Service::new([whole([call]), whole([said("Done.")])]);
    let mut client = Client::start(&folder, &service, &Value::Null);
    client.until(is_idle);
    client.ask("r1", "go");

    let asked = client.until(is_call("asking"));
    let item = asked.last().unwrap();
    assert_eq!(item["item"]["arguments"], args);

    let request = service.requests.recv().unwrap();
    let bash_tool = request["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "bash")
        .unwrap();
    assert_eq!(
        bash_tool["parameters"]["properties"]["description"],
        json!({
            "type": "string",
            "description": "A short phrase saying what the command does",
        })
    );
    assert_eq!(bash_tool["parameters"]["required"], json!(["command"]));
    assert_eq!(
        bash_tool["parameters"]["additionalProperties"],
        json!(false)
    );
    assert!(bash_tool["parameters"]["properties"]["background"].is_object());

    client.send(json!({"type": "decide", "call": item["id"], "decision": "allow"}));
    let rest = client.until(is_idle);
    let done = rest
        .iter()
        .find(|message| is_call("done")(message))
        .unwrap();
    assert_eq!(done["item"]["arguments"], args);
    assert_eq!(done["item"]["text"], "hi\n");
    assert_eq!(done["item"]["end"], "done");
}

#[test]
fn a_client_hears_of_the_skills_and_updates_when_they_change() {
    let folder = tempfile::tempdir().unwrap();
    let put = |rel: &str, content: &str| {
        let path = folder.path().join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    };
    let skill = |about: &str| format!("---\n{about}\n---\n\nThe steps.\n");

    put("project-a/.git", "gitdir: elsewhere");
    put("project-b/.git", "gitdir: elsewhere");
    put(
        "home/.agents/skills/tea/SKILL.md",
        &skill("description: Tea of the user"),
    );
    put(
        "home/.agents/skills/milk/SKILL.md",
        &skill("description: \"Milk: \\\"warm\\\"\""),
    );
    put(
        "project-a/.agents/skills/tea/SKILL.md",
        &skill("name: tea\ndescription: >\n  Tea of\n  project A"),
    );
    put(
        "project-a/.agents/skills/ship/SKILL.md",
        &skill("description: >\n  Ships\n  it\ndisable-model-invocation: true"),
    );
    put(
        "project-a/.agents/skills/odd/SKILL.md",
        &skill("description: Odd: very\ndisable-model-invocation: true"),
    );
    put("project-a/.agents/skills/notes.txt", "No skill.");
    put(
        "project-a/sub/.agents/skills/tea/SKILL.md",
        &skill("description: Tea of sub"),
    );
    put(
        "project-b/.agents/skills/bake/SKILL.md",
        &skill("description: Bakes bread"),
    );

    let service = Service::new([
        whole([said("One.")]),
        whole([said("Two.")]),
        whole([said("Three.")]),
    ]);
    let setup = |rel: &str, instructions: &str| {
        json!({
            "cwd": folder.path().join(rel),
            "model": {"provider": "openai", "model": "one"},
            "instructions": instructions,
            "freeTools": ["read"],
        })
    };
    let mut command = Client::command(&folder, &service);
    let mut client = Client::open(&mut command, &Value::Null, setup("project-a/sub", "First."));
    let startup = client.until(is_idle);

    let opened_at = startup
        .iter()
        .position(|message| message["type"] == "opened")
        .unwrap();
    let expected_sub = json!([
        {"name": "tea", "description": "Tea of sub"},
        {"name": "odd"},
        {"name": "ship", "description": "Ships it"},
        {"name": "milk", "description": "Milk: \"warm\""},
    ]);
    assert_eq!(
        startup[opened_at + 1],
        json!({"type": "skills", "skills": expected_sub})
    );
    assert_eq!(
        startup
            .iter()
            .filter(|message| message["type"] == "skills")
            .count(),
        1,
        "{startup:?}"
    );

    // Unchanged Configure and a completed run emit no duplicate skills frames.
    client.send(json!({"type": "configure", "setup": setup("project-a/sub", "Still sub.")}));
    client.ask("r1", "one");
    let first_run = client.until(is_idle);
    assert!(
        first_run.iter().all(|message| message["type"] != "skills"),
        "{first_run:?}"
    );
    let request = service.requests.recv().unwrap();
    let prompt = request["input"][0]["content"][0]["text"].as_str().unwrap();
    assert!(prompt.contains("Tea of sub"), "{prompt}");
    assert!(!prompt.contains("Ships it"), "{prompt}");
    assert!(!prompt.contains("Tea of project A"), "{prompt}");
    assert!(!prompt.contains("Tea of the user"), "{prompt}");
    assert!(!prompt.contains("notes.txt"), "{prompt}");

    // Configure changing cwd from sub to project-a drops sub's tea override.
    client.send(json!({"type": "configure", "setup": setup("project-a", "Project A.")}));
    let moved_a = client
        .until(|message| message["type"] == "skills")
        .pop()
        .unwrap();
    assert_eq!(
        moved_a["skills"],
        json!([
            {"name": "odd"},
            {"name": "ship", "description": "Ships it"},
            {"name": "tea", "description": "Tea of project A"},
            {"name": "milk", "description": "Milk: \"warm\""},
        ])
    );

    // Configure changing cwd to project-b picks up project-b plus user skills.
    client.send(json!({"type": "configure", "setup": setup("project-b", "Project B.")}));
    let moved_b = client
        .until(|message| message["type"] == "skills")
        .pop()
        .unwrap();
    assert_eq!(
        moved_b["skills"],
        json!([
            {"name": "bake", "description": "Bakes bread"},
            {"name": "milk", "description": "Milk: \"warm\""},
            {"name": "tea", "description": "Tea of the user"},
        ])
    );

    // Adding and editing skills on disk refreshes skills once the next run ends.
    put(
        "project-b/.agents/skills/bake/SKILL.md",
        &skill("description: >\n  Bakes\n  sourdough\ndisable-model-invocation: true"),
    );
    put(
        "project-b/.agents/skills/brew/SKILL.md",
        &skill("description: Brews coffee"),
    );
    client.ask("r2", "two");
    let second_run = client.until(is_idle);
    let end_at = second_run.iter().position(is_end).unwrap();
    let skills_frames: Vec<_> = second_run
        .iter()
        .enumerate()
        .filter(|(_, message)| message["type"] == "skills")
        .collect();
    assert_eq!(skills_frames.len(), 1, "{second_run:?}");
    assert!(skills_frames[0].0 > end_at, "{second_run:?}");
    assert_eq!(
        skills_frames[0].1["skills"],
        json!([
            {"name": "bake", "description": "Bakes sourdough"},
            {"name": "brew", "description": "Brews coffee"},
            {"name": "milk", "description": "Milk: \"warm\""},
            {"name": "tea", "description": "Tea of the user"},
        ])
    );

    // A subsequent run with unchanged skills emits no duplicate frame.
    client.ask("r3", "three");
    let third_run = client.until(is_idle);
    assert!(
        third_run.iter().all(|message| message["type"] != "skills"),
        "{third_run:?}"
    );

    client.commands.take();
    assert!(client.attnx.wait().unwrap().success());
}
