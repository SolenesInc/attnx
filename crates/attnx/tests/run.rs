//! `attnx run` as a user has it, with a service in place of OpenAI's.

use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::thread;

use rustix::fs::{Mode, OFlags, open};
use rustix::process::{ioctl_tiocsctty, setsid};
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use serde_json::{Value, json};
use tempfile::TempDir;

/// What the service does with a request.
enum Reply {
    Whole(Vec<Value>),
    /// The stream stays open after these events, and nothing more comes.
    Start(Vec<Value>),
    /// The rest of the stream comes after a signal.
    Slow(Vec<Value>, Receiver<()>, Vec<Value>),
    Refuse(u16, Value),
}

/// Answers each request with the next reply.
struct Service {
    url: String,
    requests: Receiver<Value>,
}

impl Service {
    fn new(replies: impl IntoIterator<Item = Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (heard, requests) = channel();
        let replies: Vec<Reply> = replies.into_iter().collect();
        thread::spawn(move || {
            for reply in replies {
                let (mut stream, _) = listener.accept().unwrap();
                heard.send(request(&mut stream)).unwrap();
                thread::spawn(move || answer(stream, reply));
            }
        });
        Service { url, requests }
    }
}

fn request(stream: &mut TcpStream) -> Value {
    let mut stream = BufReader::new(stream);
    let mut length = 0;
    loop {
        let mut line = String::new();
        stream.read_line(&mut line).unwrap();
        let line = line.trim_end().to_lowercase();
        if let Some(value) = line.strip_prefix("content-length: ") {
            length = value.parse().unwrap();
        }
        if line.is_empty() {
            break;
        }
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).unwrap();
    serde_json::from_slice(&body).unwrap()
}

fn answer(mut stream: TcpStream, reply: Reply) {
    let mut send = |status, body: String| {
        let head = format!("HTTP/1.1 {status} \r\nconnection: close\r\n\r\n");
        stream.write_all((head + &body).as_bytes()).unwrap();
    };
    match reply {
        Reply::Whole(events) => send(200, lines(&events)),
        Reply::Start(events) => {
            send(200, lines(&events));
            // It ends when the other side is gone.
            let _ = stream.read(&mut [0]);
        }
        Reply::Slow(start, go_on, rest) => {
            send(200, lines(&start));
            go_on.recv().unwrap();
            stream.write_all(lines(&rest).as_bytes()).unwrap();
        }
        Reply::Refuse(status, body) => send(status, body.to_string()),
    }
}

fn lines(events: &[Value]) -> String {
    events
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect()
}

fn said(text: &str) -> Vec<Value> {
    let part = json!({"type": "output_text", "text": text});
    let item = json!({"type": "message", "role": "assistant", "id": "msg", "content": [part]});
    let start = json!({"type": "message", "role": "assistant", "id": "msg", "content": []});
    vec![
        json!({"type": "response.output_item.added", "item": start}),
        json!({"type": "response.output_text.delta", "delta": text}),
        json!({"type": "response.output_item.done", "item": item}),
    ]
}

fn called(id: &str, name: &str, arguments: Value) -> Vec<Value> {
    let arguments = arguments.to_string();
    let item =
        json!({"type": "function_call", "call_id": id, "name": name, "arguments": arguments});
    vec![json!({"type": "response.output_item.done", "item": item})]
}

fn whole(events: impl IntoIterator<Item = Vec<Value>>) -> Reply {
    let usage = json!({"input_tokens": 1, "output_tokens": 1, "total_tokens": 2});
    let response = json!({"id": "response", "usage": usage});
    let mut events: Vec<Value> = events.into_iter().flatten().collect();
    events.push(json!({"type": "response.completed", "response": response}));
    Reply::Whole(events)
}

/// A folder to work in, with a session.
struct Place(TempDir);

impl Place {
    fn new() -> Self {
        Place(tempfile::tempdir().unwrap())
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn attnx(&self, service: &Service, prompt: Option<&str>) -> Command {
        let mut attnx = Command::new(env!("CARGO_BIN_EXE_attnx"));
        attnx
            .arg("run")
            .arg("--session")
            .arg(self.path("session.db"))
            .args(prompt)
            .current_dir(self.0.path())
            .env("OPENAI_API_KEY", "secret key")
            .env("OPENAI_BASE_URL", &service.url)
            .env("TMOUT", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        attnx
    }

    fn run(&self, service: &Service, prompt: Option<&str>) -> Output {
        self.attnx(service, prompt).output().unwrap()
    }

    /// Runs attnx until the model's command runs, which writes to the log and then hangs.
    fn hang(&self) -> (Child, Service, Pulse) {
        let pulse = self.path("pulse");
        assert!(
            Command::new("mkfifo")
                .arg(&pulse)
                .status()
                .unwrap()
                .success()
        );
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
            json!({"command": "bash add.sh 1 2; sleep 1.2; echo \"[$OPENAI_API_KEY]\""}),
        )]),
        whole([called(
            "d",
            "write",
            json!({"path": "done", "content": "yes"}),
        )]),
        whole([said("It adds now.")]),
    ]);
    let output = place.run(&service, Some("Fix add.sh."));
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
        requests[0]["instructions"]
            .as_str()
            .unwrap()
            .contains(folder)
    );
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
