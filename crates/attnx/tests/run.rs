//! `attnx run` as a user has it, with a service in place of OpenAI's.

mod service;

use std::fs::{self, File};
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc::channel;

use rustix::fs::{Mode, OFlags, open};
use rustix::process::{ioctl_tiocsctty, setsid};
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use serde_json::{Value, json};
use service::{Reply, Service, called, said, whole};
use tempfile::TempDir;

/// A folder to work in, with a session.
struct Place(TempDir);

impl Place {
    fn new() -> Self {
        Place(tempfile::tempdir().unwrap())
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn put(&self, name: &str, content: &str) {
        let path = self.path(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    fn attnx(&self, service: &Service, prompt: Option<&str>) -> Command {
        let mut attnx = Command::new(env!("CARGO_BIN_EXE_attnx"));
        attnx
            .arg("run")
            .arg("--session")
            .arg(self.path("session.db"))
            .args(prompt)
            .current_dir(self.0.path())
            .env("HOME", self.path("home"))
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("XDG_CACHE_HOME")
            .env_remove("OPENCODE_API_KEY")
            .env("OPENAI_API_KEY", "secret key")
            .env("OPENAI_BASE_URL", &service.url)
            .env_remove("ANTHROPIC_API_KEY")
            .env("ATTNX_MCP_SERVERS", "{}")
            .env("TMOUT", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        attnx
    }

    fn run(&self, service: &Service, prompt: Option<&str>) -> Output {
        self.attnx(service, prompt).output().unwrap()
    }

    fn pipe(&self) -> PathBuf {
        let pipe = self.path("pulse");
        let made = Command::new("mkfifo").arg(&pipe).status();
        assert!(made.unwrap().success());
        pipe
    }

    /// Runs attnx until the model's command runs, which writes to the log and then hangs.
    fn hang(&self) -> (Child, Service, Pulse) {
        let pulse = self.pipe();
        let command = "echo run >>log; echo begun; exec 3>pulse; echo ready >&3; \
                       set -m; sleep 1000 & wait";
        let calls = called("a", "bash", json!({"command": command}));
        let service = Service::new([whole([calls])]);
        let attnx = self.attnx(&service, Some("go")).spawn().unwrap();
        let pulse = Pulse::felt(pulse);
        (attnx, service, pulse)
    }
}

/// Shows that a command lives. It ends with the last process that the command started.
struct Pulse(File);

impl Pulse {
    fn felt(path: PathBuf) -> Self {
        let mut pipe = File::open(path).unwrap();
        pipe.read_exact(&mut [0; 6]).unwrap();
        Pulse(pipe)
    }

    fn ended(mut self) {
        assert_eq!(self.0.read_to_end(&mut Vec::new()).unwrap(), 0);
    }
}

fn signal(name: &str, attnx: &Child) {
    let id = attnx.id().to_string();
    let sent = Command::new("kill").args([name, &id]).status();
    assert!(sent.unwrap().success());
}

fn text(output: &[u8]) -> &str {
    std::str::from_utf8(output).unwrap()
}

/// What the model got back for its tool calls.
fn results(request: &Value) -> Vec<String> {
    let items = request["input"].as_array().unwrap().iter();
    let results = items.filter(|item| item["type"] == "function_call_output");
    results.map(|result| result["output"].to_string()).collect()
}

#[test]
fn a_small_task_gets_done() {
    let place = Place::new();
    fs::write(place.path("add.sh"), "echo $(($1 - $2))\n").unwrap();
    let edits = json!([{"old_text": "$1 - $2", "new_text": "$1 + $2"}]);
    let service = Service::new([
        whole([
            said("I look."),
            called("a", "read", json!({"path": "add.sh"})),
        ]),
        whole([called(
            "b",
            "edit",
            json!({"path": "add.sh", "edits": edits}),
        )]),
        whole([called(
            "c",
            "bash",
            json!({"command": "bash add.sh 1 2; sleep 1.2; echo \"[$OPENAI_API_KEY$OPENCODE_API_KEY$ATTNX_MCP_SERVERS]\""}),
        )]),
        whole([called(
            "d",
            "write",
            json!({"path": "done", "content": "yes"}),
        )]),
        whole([said("It adds now.")]),
    ]);
    let output = place
        .attnx(&service, Some("Fix add.sh."))
        .env("OPENCODE_API_KEY", "shared")
        .output()
        .unwrap();
    let shown = text(&output.stderr);
    assert!(output.status.success(), "{shown}");
    assert_eq!(text(&output.stdout), "I look.\nIt adds now.\n");
    for line in [
        "> read add.sh",
        "> edit add.sh",
        "> bash bash add.sh 1 2;",
        "> write done",
    ] {
        assert!(shown.contains(line), "{shown}");
    }
    assert_eq!(
        fs::read_to_string(place.path("add.sh")).unwrap(),
        "echo $(($1 + $2))\n"
    );
    assert_eq!(fs::read_to_string(place.path("done")).unwrap(), "yes");
    let requests: Vec<Value> = service.requests.iter().collect();
    let results = results(&requests[4]);
    assert!(results[0].contains("echo $(($1 - $2))"), "{results:?}");
    assert!(results[2].contains(r"3\n[]\n"), "{results:?}");
    let folder = place.0.path().to_str().unwrap();
    assert!(
        requests[0]["input"][0]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(folder)
    );
}

#[test]
fn the_same_model_id_takes_different_apis_on_go_and_on_the_balance() {
    let go = Reply::Whole(vec![
        json!({"type":"content_block_start", "index":0,"content_block":{"type":"text","text":"On Go."}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_stop"}),
    ]);
    let service = Service::new([go, whole([said("From the balance.")])]);
    let place = Place::new();
    service::catalog::install(&place.path("home"));
    let run = |args: &[&str]| {
        place
            .attnx(&service, Some("Go."))
            .env_remove("OPENAI_API_KEY")
            .env("OPENCODE_API_KEY", "shared")
            .env("ATTNX_OPENCODE_URL", service.url.trim_end_matches("/v1"))
            .args(args)
            .output()
            .unwrap()
    };
    // Merely setting the key must not spend any of it.
    let unnamed = run(&[]);
    assert!(!unnamed.status.success());
    assert!(text(&unnamed.stderr).contains("OPENAI_API_KEY"));
    for (model, expected, route) in [
        (
            "opencode-go/qwen3.8-max",
            "On Go.\n",
            "POST /inference/go/anthropic/v1/messages",
        ),
        (
            "opencode/qwen3.8-max",
            "From the balance.\n",
            "POST /inference/openai/v1/responses",
        ),
    ] {
        let output = run(&["--model", model]);
        assert!(output.status.success(), "{output:?}");
        assert_eq!(text(&output.stdout), expected);
        assert_eq!(service.heads.recv().unwrap().0, route);
        assert_eq!(service.requests.recv().unwrap()["model"], "qwen3.8-max");
    }
}

#[test]
fn claude_works_with_a_key_of_its_own() {
    let events = |block: Value, delta: Value, reason: &str| {
        Reply::Whole(vec![
            json!({"type": "message_start", "message": {"id": "msg_1"}}),
            json!({"type": "content_block_start", "index": 0, "content_block": block}),
            json!({"type": "content_block_delta", "index": 0, "delta": delta}),
            json!({"type": "content_block_stop", "index": 0}),
            json!({"type": "message_delta", "delta": {"stop_reason": reason}}),
            json!({"type": "message_stop"}),
        ])
    };
    let command = json!({"command": "echo \"[$ANTHROPIC_API_KEY]\""}).to_string();
    let service = Service::new([
        events(
            json!({"type": "tool_use", "id": "a", "name": "bash", "input": {}}),
            json!({"type": "input_json_delta", "partial_json": command}),
            "tool_use",
        ),
        events(
            json!({"type": "text", "text": ""}),
            json!({"type": "text_delta", "text": "Nothing there."}),
            "end_turn",
        ),
    ]);
    let place = Place::new();
    let mut attnx = place.attnx(&service, Some("Look for the key."));
    attnx.env_remove("OPENAI_API_KEY");
    let output = attnx.output().unwrap();
    let shown = text(&output.stderr);
    for help in ["attnx sign-in", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"] {
        assert!(shown.contains(help), "{shown}");
    }

    attnx.env("ANTHROPIC_API_KEY", "secret key");
    attnx.env("ANTHROPIC_BASE_URL", service.url.trim_end_matches("/v1"));
    let output = attnx.output().unwrap();
    let shown = text(&output.stderr);
    assert!(output.status.success(), "{shown}");
    assert_eq!(text(&output.stdout), "Nothing there.\n");
    let requests: Vec<Value> = service.requests.iter().collect();
    assert_eq!(requests[0]["model"], "claude-opus-5-6");
    let result = &requests[1]["messages"][2]["content"][0];
    assert_eq!(result["content"][0]["text"], "[]\n");

    let output = attnx.args(["--model", "openai/gpt-6-luna"]).output();
    let output = output.unwrap();
    let shown = text(&output.stderr);
    let why = "No answer: gpt-6-luna cannot answer yet. For OpenAI's models, sign in";
    assert!(shown.contains(why), "{shown}");
    assert_eq!(output.status.code(), Some(1));
}

/// The texts of the messages that tell the model its setup and what changed in it.
fn told(request: &Value) -> Vec<&str> {
    let items = request["input"].as_array().unwrap().iter();
    let told = items.filter(|item| item["role"] == "developer");
    told.map(|item| item["content"][0]["text"].as_str().unwrap())
        .collect()
}

fn in_order(text: &str, parts: &[&str]) {
    let mut rest = text;
    for part in parts {
        let at = rest.find(part);
        let at = at.unwrap_or_else(|| panic!("{part:?} is not there, or too early: {text}"));
        rest = &rest[at + part.len()..];
    }
}

#[test]
fn a_model_hears_what_the_user_and_the_project_ask_of_every_agent() {
    let place = Place::new();
    place.put("AGENTS.md", "Of no project.");
    place.put("home/.claude/CLAUDE.md", "Of the user.");
    place.put("project/.git", "gitdir: elsewhere");
    place.put("project/AGENTS.md", "Of the project.");
    place.put("project/CLAUDE.md", "Not read.");
    place.put("project/part/CLAUDE.md", "Of the part.");
    let service = Service::new([whole([said("Yes.")]), whole([said("Again.")])]);
    let run = || {
        let mut attnx = place.attnx(&service, Some("go"));
        let output = attnx.current_dir(place.path("project/part")).output();
        assert!(output.unwrap().status.success());
        service.requests.recv().unwrap()
    };
    let first = run();
    let setup = told(&first)[0];
    in_order(
        setup,
        &[
            "Of the user.",
            "Of the project.",
            "Of the part.",
            "</agents-md>",
        ],
    );
    assert!(!setup.contains("Of no project.") && !setup.contains("Not read."));

    place.put("project/AGENTS.md", "Of the project now.");
    let second = run();
    let [again, change] = told(&second)[..] else {
        panic!("{second}");
    };
    // What came before stays as it was, or the provider's cache would be of no use.
    assert_eq!(again, setup);
    in_order(
        change,
        &["From here on", "Of the project now.", "Of the part."],
    );
}

#[test]
fn a_model_hears_of_the_skills_and_where_to_read_them() {
    let place = Place::new();
    let skill = |about: &str| format!("---\n{about}\n---\n\nThe steps.\n");
    place.put("project/.git", "gitdir: elsewhere");
    for (path, about) in [
        (
            "home/.agents/skills/tea/SKILL.md",
            "description: Tea of the user",
        ),
        (
            "home/.agents/skills/milk/SKILL.md",
            "description: \"Milk: \\\"warm\\\"\"",
        ),
        (
            "project/.agents/skills/tea/SKILL.md",
            "name: tea\ndescription: >\n  Tea of\n  the project",
        ),
        (
            "project/.agents/skills/ship/SKILL.md",
            "description: Ships it\ndisable-model-invocation: true",
        ),
        (
            "project/.agents/skills/odd/SKILL.md",
            "description: Odd: very\ndisable-model-invocation: true",
        ),
    ] {
        place.put(path, &skill(about));
    }
    place.put(
        "home/.agents/skills/oat/SKILL.md",
        "\u{feff}--- \r\ndescription: Oats\r\n---\r\n",
    );
    place.put("project/.agents/skills/notes.txt", "No skill.");
    let service = Service::new([whole([said("Yes.")])]);
    let mut attnx = place.attnx(&service, Some("go"));
    let output = attnx.current_dir(place.path("project")).output();
    assert!(output.unwrap().status.success());
    let request = service.requests.recv().unwrap();
    let setup = told(&request)[0];
    let folder = fs::canonicalize(place.0.path()).unwrap();
    let folder = folder.to_str().unwrap();
    in_order(
        setup,
        &[
            &format!("- tea ({folder}/project/.agents/skills/tea/SKILL.md): Tea of the project\n"),
            &format!("- milk ({folder}/home/.agents/skills/milk/SKILL.md): Milk: \"warm\"\n"),
            &format!("- oat ({folder}/home/.agents/skills/oat/SKILL.md): Oats\n"),
            "only when the user names it",
            &format!(
                "- odd ({folder}/project/.agents/skills/odd/SKILL.md): its description cannot"
            ),
            &format!("- ship ({folder}/project/.agents/skills/ship/SKILL.md)\n"),
        ],
    );
    for hidden in ["Tea of the user", "Ships it", "The steps.", "notes.txt"] {
        assert!(!setup.contains(hidden), "{setup}");
    }
}

#[test]
fn a_session_goes_on_in_a_later_process() {
    let place = Place::new();
    let service = Service::new([whole([said("Hello.")]), whole([said("Again.")])]);
    place.run(&service, Some("one"));
    let output = place.run(&service, Some("two"));
    assert_eq!(text(&output.stdout), "Again.\n");
    let requests: Vec<Value> = service.requests.iter().collect();
    let told = requests[1]["input"].to_string();
    assert!(
        ["one", "Hello.", "two"]
            .iter()
            .all(|text| told.contains(text)),
        "{told}"
    );
    let output = place.run(&service, None);
    assert!(output.status.success());
    assert_eq!(text(&output.stdout), "Again.\n");
}

#[test]
fn an_answer_shows_while_the_model_writes_it() {
    let place = Place::new();
    let mut start = said("Hel");
    let mut rest = said("lo.").split_off(1);
    start.pop();
    rest[1]["item"]["content"][0]["text"] = json!("Hello.");
    rest.push(json!({"type": "response.completed", "response": {"id": "response"}}));
    let (go_on, wait) = channel();
    let service = Service::new([Reply::Slow(start, wait, rest)]);
    let mut attnx = place.attnx(&service, Some("hi")).spawn().unwrap();
    let mut shown = attnx.stdout.take().unwrap();
    let mut first = [0; 3];
    shown.read_exact(&mut first).unwrap();
    assert_eq!(&first, b"Hel");
    go_on.send(()).unwrap();
    let mut others = String::new();
    shown.read_to_string(&mut others).unwrap();
    assert_eq!(others, "lo.\n");
    assert!(attnx.wait().unwrap().success());
}

#[test]
fn an_answer_that_was_cut_off_shows_once_when_the_model_starts_again() {
    let place = Place::new();
    let service = Service::new([Reply::Start(said("Hel")), whole([said("Hello.")])]);
    let mut attnx = place.attnx(&service, Some("hi")).spawn().unwrap();
    let mut shown = attnx.stdout.take().unwrap();
    shown.read_exact(&mut [0; 3]).unwrap();
    signal("-INT", &attnx);
    attnx.wait().unwrap();
    let output = place.run(&service, None);
    assert_eq!(text(&output.stdout), "Hello.\n");
}

#[test]
fn a_kill_while_the_model_answers_loses_no_run() {
    let place = Place::new();
    let service = Service::new([Reply::Start(said("Hel")), whole([said("Hello.")])]);
    let mut attnx = place.attnx(&service, Some("hi")).spawn().unwrap();
    attnx
        .stdout
        .take()
        .unwrap()
        .read_exact(&mut [0; 3])
        .unwrap();
    attnx.kill().unwrap();
    attnx.wait().unwrap();
    let output = place.run(&service, None);
    assert!(output.status.success(), "{}", text(&output.stderr));
    assert_eq!(text(&output.stdout), "Hello.\n");
}

#[test]
fn a_kill_while_a_command_runs_stops_the_command_and_tells_the_model() {
    let place = Place::new();
    let (mut attnx, _service, pulse) = place.hang();
    attnx.kill().unwrap();
    attnx.wait().unwrap();
    pulse.ended();
    let service = Service::new([whole([said("I see.")])]);
    let output = place.run(&service, None);
    assert!(output.status.success(), "{}", text(&output.stderr));
    assert_eq!(text(&output.stdout), "I see.\n");
    assert_eq!(fs::read_to_string(place.path("log")).unwrap(), "run\n");
    let request = service.requests.recv().unwrap();
    assert!(
        results(&request)[0].contains("bash was interrupted"),
        "{request}"
    );
}

#[test]
fn a_program_goes_on_after_a_kill_and_repeats_no_call() {
    let place = Place::new();
    let pulse = place.pipe();
    let code = r#"
        const run = (command) => tools.bash({ command });
        const chance = Math.random();
        const one = await run(`echo one >>log; echo ${chance}`);
        const two = await run("echo two >>log; exec 3>pulse; echo ready >&3; sleep 1000")
            .catch((error) => error.message);
        await run("echo three >>log");
        return [one.exitCode === 0 && Number(one.output) === chance, two];
    "#;
    let service = Service::new([whole([called("a", "codemode", json!({"code": code}))])]);
    let mut attnx = place.attnx(&service, Some("go")).spawn().unwrap();
    let pulse = Pulse::felt(pulse);
    attnx.kill().unwrap();
    attnx.wait().unwrap();
    pulse.ended();
    let service = Service::new([whole([said("Done.")])]);
    let output = place.run(&service, None);
    let shown = text(&output.stderr);
    assert!(output.status.success(), "{shown}");
    assert!(shown.contains(">> bash echo three"), "{shown}");
    let log = fs::read_to_string(place.path("log")).unwrap();
    assert_eq!(log, "one\ntwo\nthree\n");
    let result = &results(&service.requests.recv().unwrap())[0];
    assert!(result.contains("true"), "{result}");
    assert!(result.contains("bash was interrupted"), "{result}");
}

#[test]
fn a_signal_stops_the_command_and_the_session_can_go_on() {
    for name in ["-INT", "-TERM", "-HUP"] {
        let place = Place::new();
        let (attnx, _service, pulse) = place.hang();
        signal(name, &attnx);
        let output = attnx.wait_with_output().unwrap();
        if name == "-INT" {
            assert_eq!(output.status.code(), Some(130));
            let shown = text(&output.stderr);
            let hint = "Go on with: attnx run --session ";
            assert!(shown.contains(hint), "{shown}");
        }
        pulse.ended();
        let service = Service::new([whole([said("I see.")])]);
        let output = place.run(&service, None);
        assert_eq!(text(&output.stdout), "I see.\n");
        assert_eq!(fs::read_to_string(place.path("log")).unwrap(), "run\n");
    }
}

#[test]
fn a_signal_also_ends_a_server_that_does_not_get_ready() {
    let place = Place::new();
    let pipe = place.pipe();
    let hangs = "exec 3>pulse; echo ready >&3; sleep 1000; echo late";
    let servers = json!({"mute": {"command": "bash", "args": ["-c", hangs]}});
    let service = Service::new([]);
    let mut attnx = place.attnx(&service, Some("go"));
    let attnx = attnx.env("ATTNX_MCP_SERVERS", servers.to_string());
    let mut attnx = attnx.spawn().unwrap();
    let pulse = Pulse::felt(pipe);
    signal("-INT", &attnx);
    assert_eq!(attnx.wait().unwrap().code(), Some(130));
    pulse.ended();
}

#[test]
fn a_session_that_is_at_work_is_left_alone() {
    let place = Place::new();
    let (mut attnx, service, pulse) = place.hang();
    let output = place.run(&service, None);
    assert_eq!(output.status.code(), Some(1));
    let shown = text(&output.stderr);
    assert!(shown.contains("another process works on it"), "{shown}");
    assert!(attnx.try_wait().unwrap().is_none());
    attnx.kill().unwrap();
    attnx.wait().unwrap();
    place.run(&Service::new([whole([said("I see.")])]), None);
    pulse.ended();
}

#[test]
fn a_command_has_no_terminal_that_it_could_wait_for() {
    let place = Place::new();
    let command = "(: </dev/tty) 2>/dev/null && echo a terminal || echo no terminal";
    let call = called("a", "bash", json!({"command": command}));
    let service = Service::new([whole([call]), whole([said("Done.")])]);
    let control = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    grantpt(&control).unwrap();
    unlockpt(&control).unwrap();
    let name = ptsname(&control, Vec::new()).unwrap();
    let mut attnx = place.attnx(&service, Some("go"));
    // SAFETY: between fork and exec only system calls are safe, and these are such.
    unsafe {
        attnx.pre_exec(move || {
            setsid()?;
            let terminal = open(&name, OFlags::RDWR, Mode::empty())?;
            ioctl_tiocsctty(&terminal)?;
            // attnx keeps it open.
            std::mem::forget(terminal);
            Ok(())
        });
    }
    assert!(attnx.output().unwrap().status.success());
    let requests: Vec<Value> = service.requests.iter().collect();
    assert_eq!(results(&requests[1]), [r#""no terminal\n""#]);
}

#[test]
fn a_run_that_fails_says_why_and_can_go_on() {
    let place = Place::new();
    let error = json!({"error": {"message": "Bad key.", "type": "invalid_request_error"}});
    let service = Service::new([Reply::Refuse(401, error), whole([said("Hello.")])]);
    let output = place.run(&service, Some("hi"));
    assert_eq!(output.status.code(), Some(1));
    assert!(
        text(&output.stderr).contains("No answer: "),
        "{}",
        text(&output.stderr)
    );
    assert!(
        text(&output.stderr).contains("Bad key."),
        "{}",
        text(&output.stderr)
    );
    let output = place.run(&service, None);
    assert_eq!(text(&output.stdout), "Hello.\n");
}

#[test]
fn a_model_gets_only_the_advice_that_applies_to_it() {
    let batch = "Every answer that calls tools is a full model turn";
    let commentary = "During multi-step work, write a brief 1-2 sentence progress update";

    // 1. GPT-6+ on OpenAI gets the advice, switching to GPT-5.6 removes it, and switching back restores it.
    let openai_place = Place::new();
    let service = Service::new([
        whole([said("First.")]),
        whole([said("Second.")]),
        whole([said("Third.")]),
    ]);
    let run_openai = |model: &str, prompt: &str| {
        let output = openai_place
            .attnx(&service, Some(prompt))
            .args(["--model", model])
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", text(&output.stderr));
        service.requests.recv().unwrap()
    };
    let first = run_openai("openai/gpt-6.3-astra", "one");
    let setup = told(&first)[0];
    assert!(
        setup.contains("<advice>") && setup.contains(batch) && setup.contains(commentary),
        "{setup}"
    );
    let bash_tool = first["tools"]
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

    let second = run_openai("openai/gpt-5.6-luna", "two");
    let [_, removed] = told(&second)[..] else {
        panic!("{second}");
    };
    assert!(
        removed.contains("From here on, there is no <advice>."),
        "{removed}"
    );

    let third = run_openai("openai/gpt-6.3-astra", "three");
    let [_, _, restored] = told(&third)[..] else {
        panic!("{third}");
    };
    assert!(
        restored.contains("From here on, this is <advice>:")
            && restored.contains(batch)
            && restored.contains(commentary),
        "{restored}"
    );

    // 2. GPT-6+ on opencode-go gets the advice, while deepseek-v4.1-flash on opencode-go does not.
    let go_service = Service::new([whole([said("Luna.")]), whole([said("DeepSeek.")])]);
    let run_go = |model: &str| {
        let go_place = Place::new();
        service::catalog::install(&go_place.path("home"));
        let output = go_place
            .attnx(&go_service, Some("go"))
            .env_remove("OPENAI_API_KEY")
            .env("OPENCODE_API_KEY", "shared")
            .env("ATTNX_OPENCODE_URL", go_service.url.trim_end_matches("/v1"))
            .args(["--model", model])
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", text(&output.stderr));
        go_service.requests.recv().unwrap()
    };
    let luna = run_go("opencode-go/gpt-6-luna");
    let luna_sys = told(&luna)[0];
    assert!(
        luna_sys.contains(batch) && luna_sys.contains(commentary),
        "{luna}"
    );

    let deepseek = run_go("opencode-go/deepseek-v4.1-flash");
    let system = told(&deepseek)[0];
    assert!(
        !system.contains("<advice>") && !system.contains(batch) && !system.contains(commentary),
        "{system}"
    );

    // 3. Anthropic Claude models do not get the GPT-6+ advice.
    let claude_place = Place::new();
    let claude_done = Reply::Whole(vec![
        json!({"type": "message_start", "message": {"id": "msg_1"}}),
        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": "Hi."}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}}),
        json!({"type": "message_stop"}),
    ]);
    let claude_service = Service::new([claude_done]);
    let output = claude_place
        .attnx(&claude_service, Some("go"))
        .env_remove("OPENAI_API_KEY")
        .env("ANTHROPIC_API_KEY", "secret key")
        .env(
            "ANTHROPIC_BASE_URL",
            claude_service.url.trim_end_matches("/v1"),
        )
        .args(["--model", "anthropic/claude-opus-5-6"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", text(&output.stderr));
    let claude_req = claude_service.requests.recv().unwrap();
    let claude_sys = claude_req["system"][0]["text"].as_str().unwrap();
    assert!(
        !claude_sys.contains("<advice>")
            && !claude_sys.contains(batch)
            && !claude_sys.contains(commentary),
        "{claude_sys}"
    );
}
