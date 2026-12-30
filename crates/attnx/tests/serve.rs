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
    client.until(|m| m["type"] == "family");
    client.ask("r1", "go");
    client.allow_main(&call);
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
    client.allow_main(&call);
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
    client.configure(json!({
        "cwd": folder.path(),
        "model": {"provider": "openai", "model": "one"},
        "freeTools": ["bash"],
    }));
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
    client.configure(json!({"cwd": folder.path()}));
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
    client.allow_main(&call["id"]);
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

    client.allow_main(&item["id"]);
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
    let skills_at = startup
        .iter()
        .position(|message| message["type"] == "skills")
        .unwrap();
    assert!(skills_at > opened_at, "{startup:?}");
    assert_eq!(
        startup[skills_at],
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
    client.configure(setup("project-a/sub", "Still sub."));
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
    client.configure(setup("project-a", "Project A."));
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
    client.configure(setup("project-b", "Project B."));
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

#[test]
fn bash_overrides_and_strips_attn_terminal_and_session_env_per_call() {
    let folder = tempfile::tempdir().unwrap();
    let probe_cmd = |tag: &str| {
        format!(
            "printf '{tag}:term=%s:sess=%s\\n' \"${{ATTN_TERMINAL_ID-UNSET}}\" \"${{ATTN_SESSION_ID-UNSET}}\" >> env.log"
        )
    };
    let cm_code = format!(
        "await tools.bash({{command: {}}}); return 'ok';",
        json!(probe_cmd("main-cm"))
    );

    let service = Service::routed([
        (
            "default",
            vec![
                whole([called(
                    "b1",
                    "bash",
                    json!({"command": probe_cmd("main-direct")}),
                )]),
                whole([called("b2", "codemode", json!({"code": cm_code}))]),
                whole([called(
                    "b3",
                    "bash",
                    json!({"command": probe_cmd("main-bg"), "background": true}),
                )]),
                whole([called(
                    "s1",
                    "agent",
                    json!({"action": "spawn", "name": "with-anchor", "task": "SUB_WITH_ANCHOR", "once": true}),
                )]),
                whole([called(
                    "s2",
                    "agent",
                    json!({"action": "spawn", "name": "no-anchor", "task": "SUB_NO_ANCHOR", "once": true}),
                )]),
                whole([said("Env probe finished.")]),
                whole([said("Background noted.")]),
            ],
        ),
        (
            "SUB_WITH_ANCHOR",
            vec![
                whole([called(
                    "sa1",
                    "bash",
                    json!({"command": probe_cmd("sub-anchored")}),
                )]),
                whole([said("Sub A done.")]),
            ],
        ),
        (
            "SUB_NO_ANCHOR",
            vec![
                whole([called(
                    "sb1",
                    "bash",
                    json!({"command": probe_cmd("sub-unanchored")}),
                )]),
                whole([said("Sub B done.")]),
            ],
        ),
    ]);

    let mut command = Client::command(&folder, &service);
    // Inherit stale ambient env vars on the attnx process to prove per-call override AND strip!
    command
        .env("ATTN_SESSION_ID", "stale-sess")
        .env("ATTN_TERMINAL_ID", "stale-term");
    let setup = json!({
        "cwd": folder.path(),
        "freeTools": ["*"],
    });
    let mut client = Client::open_with(
        &mut command,
        &Value::Null,
        setup,
        json!({"mainActor": {"session": "sess-main", "anchor": "term-main"}}),
    );
    client.until(is_idle);
    client.ask("r1", "probe env");

    // Bind subagent A WITH an anchor.
    let bind_a = client
        .until_raw(|m| {
            m["type"] == "family"
                && m["changed"].as_array().is_some_and(|list| {
                    list.iter()
                        .any(|w| w["phase"] == "binding" && w["title"] == "with-anchor")
                })
        })
        .pop()
        .unwrap();
    let wa = bind_a["changed"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["phase"] == "binding" && w["title"] == "with-anchor")
        .unwrap();
    client.send(json!({
        "type": "bind",
        "root": client.root,
        "agent": wa["subject"]["agent"],
        "request": wa["bindRequest"],
        "session": "sess-a",
        "anchor": "term-a",
    }));

    // Bind subagent B WITHOUT an anchor (must strip ATTN_TERMINAL_ID, never fall back!).
    let bind_b = client
        .until_raw(|m| {
            m["type"] == "family"
                && m["changed"].as_array().is_some_and(|list| {
                    list.iter()
                        .any(|w| w["phase"] == "binding" && w["title"] == "no-anchor")
                })
        })
        .pop()
        .unwrap();
    let wb = bind_b["changed"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["phase"] == "binding" && w["title"] == "no-anchor")
        .unwrap();
    client.send(json!({
        "type": "bind",
        "root": client.root,
        "agent": wb["subject"]["agent"],
        "request": wb["bindRequest"],
        "session": "sess-b",
    }));

    client.until(|m| m["item"] == json!({"kind": "text", "text": "Env probe finished."}));
    client.until(is_idle);
    client.commands.take();
    assert!(client.attnx.wait().unwrap().success());

    let log = fs::read_to_string(folder.path().join("env.log")).unwrap();
    let lines: Vec<&str> = log.lines().collect();
    assert!(
        lines.contains(&"main-direct:term=term-main:sess=UNSET"),
        "{lines:?}"
    );
    assert!(
        lines.contains(&"main-cm:term=term-main:sess=UNSET"),
        "{lines:?}"
    );
    assert!(
        lines.contains(&"main-bg:term=term-main:sess=UNSET"),
        "{lines:?}"
    );
    assert!(
        lines.contains(&"sub-anchored:term=term-a:sess=UNSET"),
        "{lines:?}"
    );
    assert!(
        lines.contains(&"sub-unanchored:term=UNSET:sess=UNSET"),
        "{lines:?}"
    );
}

#[test]
fn protocol2_end_to_end_stdio_family_bind_program_usage_stop_and_resume() {
    let folder = tempfile::tempdir().unwrap();
    fs::create_dir_all(folder.path().join("repo-a/.agents/skills/alpha")).unwrap();
    fs::write(
        folder.path().join("repo-a/.agents/skills/alpha/SKILL.md"),
        "---\ndescription: Alpha skill\n---\nSteps.\n",
    )
    .unwrap();
    fs::create_dir_all(folder.path().join("repo-empty")).unwrap();

    let service = Service::routed([
        (
            "default",
            vec![
                whole([called(
                    "p1",
                    "codemode",
                    json!({
                        "code": "const r = await tools.bash({command: 'echo prog-hello'}); return r.output.trim();",
                        "background": true,
                        "description": "Say hello from program"
                    }),
                )]),
                whole([called(
                    "a1",
                    "agent",
                    json!({"action": "spawn", "name": "worker", "task": "WORKER_PROTO2"}),
                )]),
                whole([said("Main turn 1 done.")]),
                whole([said("Main noted worker/program.")]),
                whole([said("Main noted second report.")]),
            ],
        ),
        (
            "WORKER_PROTO2",
            vec![
                whole([called("w1", "bash", json!({"command": "echo sub-hello"}))]),
                whole([said("Worker turn 1 done.")]),
                whole([said("Worker resumed turn 2.")]),
            ],
        ),
    ]);

    let mut transcript: Vec<Value> = Vec::new();
    let record_out = |transcript: &mut Vec<Value>, msgs: Vec<Value>| -> Vec<Value> {
        for m in &msgs {
            transcript.push(json!({"dir": "server", "msg": m}));
        }
        msgs
    };

    let setup_a = json!({
        "cwd": folder.path().join("repo-a"),
        "freeTools": ["codemode", "agent"],
    });
    let mut command = Client::command(&folder, &service);
    let open_cmd = json!({
        "type": "open",
        "protocol": attnx_protocol::VERSION,
        "mainActor": {"session": "sess-main", "anchor": "term-main"},
        "setup": setup_a,
    });
    transcript.push(json!({"dir": "client", "msg": open_cmd}));
    let mut client = Client::open_with(
        &mut command,
        &Value::Null,
        setup_a.clone(),
        json!({"mainActor": {"session": "sess-main", "anchor": "term-main"}}),
    );
    record_out(
        &mut transcript,
        client.until_raw(|m| {
            m["type"] == "stream"
                && m["subject"] == json!({"main": true})
                && m["frame"]["type"] == "status"
                && m["frame"]["working"] == false
        }),
    );

    // Submit turn 1 on main.
    let submit_cmd = json!({
        "type": "work",
        "root": client.root,
        "subject": {"main": true},
        "request": "req-main-1",
        "op": "submit",
        "content": [{"type": "text", "text": "Launch program and worker"}],
    });
    transcript.push(json!({"dir": "client", "msg": submit_cmd}));
    client.send(submit_cmd);

    // Wait for BOTH the program's nested bash hold AND the worker's binding request.
    let mut prog_hold: Option<(u64, String, u64)> = None;
    let mut worker_bind: Option<(u64, String)> = None;
    let mut saw_usage_record = false;
    let mut prog_after = Value::Null;
    while prog_hold.is_none() || worker_bind.is_none() {
        let msgs = record_out(&mut transcript, client.until_raw(|_| true));
        for m in msgs {
            if m["type"] == "stream" && m["frame"]["type"] == "usageRecord" {
                saw_usage_record = true;
            }
            if m["type"] == "stream"
                && m["frame"]["type"] == "position"
                && m["subject"]["program"].is_u64()
            {
                prog_after = m["frame"]["after"].clone();
            }
            if m["type"] == "family"
                && let Some(changed) = m["changed"].as_array()
            {
                for w in changed {
                    if let Some(pid) = w["subject"]["program"].as_u64()
                        && let Some(hold) = w["holds"].as_array().and_then(|h| h.first())
                    {
                        prog_hold = Some((
                            pid,
                            hold["call"].as_str().unwrap().to_owned(),
                            hold["task"].as_u64().unwrap(),
                        ));
                    }
                    if let Some(aid) = w["subject"]["agent"].as_u64()
                        && w["phase"] == "binding"
                        && let Some(req) = w["bindRequest"].as_str()
                    {
                        worker_bind = Some((aid, req.to_owned()));
                    }
                }
            }
        }
    }
    assert!(saw_usage_record, "expected durable usageRecord on stream");

    // Bind the worker subagent.
    let (worker_id, bind_req) = worker_bind.unwrap();
    let bind_cmd = json!({
        "type": "bind",
        "root": client.root,
        "agent": worker_id,
        "request": bind_req,
        "session": "sess-worker",
        "anchor": "term-worker",
    });
    transcript.push(json!({"dir": "client", "msg": bind_cmd}));
    client.send(bind_cmd);

    // Wait for worker's bash hold so we can test clean close + resume with live holds on BOTH
    // the background program AND the worker subagent!
    let mut worker_hold: Option<(String, u64)> = None;
    let mut worker_after = Value::Null;
    let (prog_id, prog_call, prog_task) = prog_hold.unwrap();
    while worker_hold.is_none() || worker_after.is_null() || prog_after.is_null() {
        let msgs = record_out(&mut transcript, client.until_raw(|_| true));
        for m in msgs {
            if m["type"] == "stream" && m["frame"]["type"] == "position" {
                if m["subject"] == json!({"agent": worker_id}) {
                    worker_after = m["frame"]["after"].clone();
                } else if m["subject"] == json!({"program": prog_id}) {
                    prog_after = m["frame"]["after"].clone();
                }
            }
            if m["type"] == "family"
                && let Some(changed) = m["changed"].as_array()
            {
                for w in changed {
                    if w["subject"] == json!({"agent": worker_id})
                        && let Some(hold) = w["holds"].as_array().and_then(|h| h.first())
                    {
                        worker_hold = Some((
                            hold["call"].as_str().unwrap().to_owned(),
                            hold["task"].as_u64().unwrap(),
                        ));
                    }
                }
            }
        }
    }

    // Clear ONLY worker's skills by reconfiguring worker to `repo-empty`, proving isolated `skills: []`.
    let cfg_worker = json!({
        "type": "work",
        "root": client.root,
        "subject": {"agent": worker_id},
        "request": "cfg-worker-empty",
        "op": "configure",
        "setup": {
            "cwd": folder.path().join("repo-empty"),
            "freeTools": ["codemode", "agent"],
        },
    });
    transcript.push(json!({"dir": "client", "msg": cfg_worker}));
    client.send(cfg_worker);
    let cleared = record_out(
        &mut transcript,
        client.until_raw(|m| {
            m["type"] == "stream"
                && m["subject"] == json!({"agent": worker_id})
                && m["frame"]["type"] == "skills"
        }),
    );
    assert_eq!(cleared.last().unwrap()["frame"]["skills"], json!([]));

    // Clean close of attnx serve while both program hold and worker hold are active.
    let saved_main_after = client.after.clone();
    let saved_root = client.root;
    client.commands.take();
    assert!(client.attnx.wait().unwrap().success());

    // Reopen with `after` + `resumeWork` cursors for BOTH agent and program!
    let mut command2 = Client::command(&folder, &service);
    let reopen_extra = json!({
        "conversation": saved_root,
        "mainActor": {"session": "sess-main", "anchor": "term-main"},
        "resumeWork": [
            {"subject": {"agent": worker_id}, "after": worker_after},
            {"subject": {"program": prog_id}, "after": prog_after},
        ],
    });
    let mut client2 = Client::open_with(&mut command2, &saved_main_after, setup_a, reopen_extra);
    record_out(
        &mut transcript,
        client2.until_raw(|m| m["type"] == "family" && m["full"] == true),
    );

    // Allow the preserved program hold AND worker hold on the resumed process!
    let (worker_call, worker_task) = worker_hold.unwrap();
    let allow_prog = json!({
        "type": "work",
        "root": saved_root,
        "subject": {"program": prog_id},
        "request": "allow-prog-1",
        "op": "decide",
        "call": prog_call,
        "task": prog_task,
        "decision": "allow",
    });
    let allow_worker = json!({
        "type": "work",
        "root": saved_root,
        "subject": {"agent": worker_id},
        "request": "allow-worker-1",
        "op": "decide",
        "call": worker_call,
        "task": worker_task,
        "decision": "allow",
    });
    transcript.push(json!({"dir": "client", "msg": allow_prog}));
    transcript.push(json!({"dir": "client", "msg": allow_worker}));
    client2.send(allow_prog);
    client2.send(allow_worker);

    // Wait until worker answers and program completes (its nested bash prints `prog-hello`).
    let mut saw_worker_done = false;
    let mut saw_prog_done = false;
    while !saw_worker_done || !saw_prog_done {
        let msgs = record_out(&mut transcript, client2.until_raw(|_| true));
        for m in msgs {
            if m["type"] == "stream"
                && m["subject"] == json!({"agent": worker_id})
                && m["frame"]["item"]["text"] == "Worker turn 1 done."
            {
                saw_worker_done = true;
            }
            if m["type"] == "stream"
                && m["subject"] == json!({"program": prog_id})
                && m["frame"]["item"]["tool"] == "bash"
                && m["frame"]["item"]["end"] == "done"
            {
                assert_eq!(m["frame"]["item"]["text"], "prog-hello\n");
                saw_prog_done = true;
            }
        }
    }

    if let Ok(path) = std::env::var("ATTNX_WRITE_PROTO2_FIXTURE") {
        let mut out = String::new();
        for entry in &transcript {
            out.push_str(&entry.to_string());
            out.push('\n');
        }
        fs::write(path, out).unwrap();
    }

    client2.commands.take();
    assert!(client2.attnx.wait().unwrap().success());
}
