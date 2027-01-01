//! What the tools do on a real machine.

use std::fs::{self, File};
use std::io::{Cursor, Read, Write};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::rc::Rc;

use attnx::{Bash, LocalFiles, SystemClock};
use attnx_agent::{Agent, Compact, Conversation, Host, Input, Live};
use attnx_codemode::CodeMode;
use attnx_models::{Message, Part, Scripted, ToolResultMessage, Turn};
use attnx_tools::{bash, bash_with_background, file_tools};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use image::{DynamicImage, ImageFormat, RgbImage};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::task::spawn_blocking;

/// A folder with an agent that does as it is told.
struct Desk {
    folder: TempDir,
    session: TempDir,
}

impl Desk {
    fn new() -> Self {
        Desk {
            folder: tempfile::tempdir().unwrap(),
            session: tempfile::tempdir().unwrap(),
        }
    }

    fn path(&self) -> &Path {
        self.folder.path()
    }

    fn put(&self, name: &str, content: impl AsRef<[u8]>) {
        fs::write(self.path().join(name), content).unwrap();
    }

    fn get(&self, name: &str) -> String {
        fs::read_to_string(self.path().join(name)).unwrap()
    }

    async fn agent(&self, model: Rc<Scripted>) -> Agent {
        let shell = Rc::new(Bash::default().hide("PATH_TO_NOWHERE"));
        let commands = bash_with_background(shell);
        let tools = commands.into_iter().chain(file_tools(Rc::new(LocalFiles)));
        let host = tools
            .fold(Host::default().provider(model), Host::tool)
            .tool(CodeMode);
        let storage = tireless_sqlite::open(self.session.path().join("session.db")).unwrap();
        let agent = Agent::open(storage, SystemClock, host).await.unwrap();
        let folder = self.path().to_str().unwrap().to_string();
        let chat = agent.root();
        let configured = chat.configure(|settings| {
            settings.model = Some("scripted/one".parse().unwrap());
            settings.cwd = Some(folder);
        });
        configured.await.unwrap();
        agent
    }

    /// Makes the calls at once, and returns their results in the same order.
    async fn all(&self, calls: Vec<(&str, Value)>) -> Vec<ToolResultMessage> {
        let calls = calls.into_iter().enumerate();
        let turn = calls.fold(Turn::default(), |turn, (at, (name, arguments))| {
            turn.and_call(&at.to_string(), name, arguments)
        });
        let model = Rc::new(Scripted::new([turn, Turn::say("Done.")]));
        let agent = self.agent(model.clone()).await;
        let chat = agent.root();
        chat.submit(Input::text("go")).await.unwrap();
        agent.runner().drive().await.unwrap();
        agent.session().close().await.unwrap();
        let requests = model.requests();
        let results = requests[1]
            .messages
            .iter()
            .rev()
            .map_while(|message| match message {
                Message::ToolResult(result) => Some(result.clone()),
                _ => None,
            });
        let mut results: Vec<_> = results.collect();
        results.reverse();
        results
    }

    async fn one(&self, name: &str, arguments: Value) -> ToolResultMessage {
        self.all(vec![(name, arguments)]).await.remove(0)
    }

    fn pipe(&self, name: &str) -> PathBuf {
        let path = self.path().join(name);
        let made = Command::new("mkfifo").arg(&path).status().unwrap();
        assert!(made.success());
        path
    }

    /// Makes a pipe that shows whether a command lives. The command opens it with
    /// `exec 3>pulse; echo ready >&3`.
    fn pulse(&self) -> Pulse {
        let path = self.pipe("pulse");
        Pulse(spawn_blocking(move || {
            let mut pipe = File::open(path).unwrap();
            let mut ready = [0; 6];
            pipe.read_exact(&mut ready).unwrap();
            assert_eq!(&ready, b"ready\n");
            pipe
        }))
    }
}

struct Pulse(tokio::task::JoinHandle<File>);

impl Pulse {
    /// Waits until the command is ready.
    async fn felt(self) -> Alive {
        Alive(self.0.await.unwrap())
    }
}

struct Alive(File);

impl Alive {
    /// Waits until everything that the command started has ended, and returns its last words.
    async fn ended(mut self) -> String {
        let last = spawn_blocking(move || {
            let mut last = String::new();
            self.0.read_to_string(&mut last).unwrap();
            last
        });
        last.await.unwrap()
    }
}

/// The file with all of the output, which a test must delete.
fn full_output(result: &ToolResultMessage) -> PathBuf {
    let text = texts(result)[1];
    let (_, path) = text.split_once(" All of it is in ").unwrap();
    path[..path.find(".log").unwrap() + 4].into()
}

fn texts(result: &ToolResultMessage) -> Vec<&str> {
    let parts = result.content.iter().map(|part| match part {
        Part::Text { text } => text.as_str(),
        Part::Image { .. } => "<image>",
    });
    parts.collect()
}

#[tokio::test]
async fn read_shows_the_lines_that_are_asked_for() {
    let desk = Desk::new();
    let numbers: String = (1..=5000).map(|number| format!("{number}\n")).collect();
    desk.put("numbers", &numbers);
    desk.put("wide", format!("{}\nend\n", "é".repeat(40_000)));
    desk.put("empty", "");
    desk.put("short", "\u{feff}a\r\nb");
    let read = |arguments| ("read", arguments);
    let results = desk
        .all(vec![
            read(json!({"path": "numbers"})),
            read(json!({"path": "numbers", "offset": 4999})),
            read(json!({"path": "numbers", "offset": 10, "limit": 2})),
            read(json!({"path": "numbers", "offset": 5001})),
            read(json!({"path": "wide"})),
            read(json!({"path": "wide", "offset": 2})),
            read(json!({"path": "empty"})),
            read(json!({"path": "short"})),
            read(json!({"path": "missing"})),
            read(json!({"path": "."})),
        ])
        .await;
    let results: Vec<_> = results
        .iter()
        .map(|result| (texts(result), result.is_error))
        .collect();
    let first: Vec<&str> = numbers.split_inclusive('\n').take(2000).collect();
    let note = "These are lines 1 to 2000 of 5000. Go on with offset 2001.";
    assert_eq!(results[0], (vec![&*first.concat(), note], false));
    assert_eq!(results[1], (vec!["4999\n5000\n"], false));
    let note = "These are lines 10 to 11 of 5000. Go on with offset 12.";
    assert_eq!(results[2], (vec!["10\n11\n", note], false));
    let beyond = "The file has 5000 lines, so there is no line 5001.";
    assert_eq!(results[3], (vec![beyond], true));
    assert_eq!(results[4].0[0].len(), 50 * 1024);
    let long = "Line 1 is longer than 50 KB, and this is its start. Get the rest with bash.";
    assert_eq!(results[4].0[1], long);
    assert_eq!(results[5], (vec!["end\n"], false));
    assert_eq!(results[6], (vec!["The file is empty."], false));
    assert_eq!(results[7], (vec!["a\r\nb"], false));
    let missing = "Could not read missing: there is no such file.";
    assert_eq!(results[8], (vec![missing], true));
    assert!(results[9].1, "{:?}", results[9]);
}

#[tokio::test]
async fn read_cuts_a_long_text_between_two_lines() {
    let desk = Desk::new();
    let line = format!("{}\n", "x".repeat(999));
    desk.put("log", line.repeat(100));
    let result = desk.one("read", json!({"path": "log"})).await;
    let note = "These are lines 1 to 51 of 100. Go on with offset 52.";
    assert_eq!(texts(&result), [line.repeat(51).trim_end(), note]);
}

#[tokio::test]
async fn read_finds_a_file_whose_name_is_spelled_a_little_differently() {
    let desk = Desk::new();
    desk.put("Shot at 9.41.00\u{202f}AM.txt", "one");
    desk.put("Capture d\u{2019}e\u{301}cran.txt", "two");
    let one = json!({"path": "Shot at 9.41.00 AM.txt"});
    let two = json!({"path": "Capture d'écran.txt"});
    desk.put("My notes.txt", "three");
    let three = json!({"path": "My\u{a0}notes.txt"});
    let results = desk.all([one, two, three].map(|path| ("read", path)).into());
    let results = results.await;
    assert_eq!(texts(&results[0]), ["one"]);
    assert_eq!(texts(&results[1]), ["two"]);
    assert_eq!(texts(&results[2]), ["three"]);
}

fn picture(width: u32, height: u32, format: ImageFormat) -> Vec<u8> {
    // Noise does not compress, like the photo or the busy screen that is too large to send.
    let mut seed = 1_u32;
    let noise = RgbImage::from_fn(width, height, |_, _| {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        image::Rgb(seed.to_be_bytes()[..3].try_into().unwrap())
    });
    let mut bytes = Cursor::new(Vec::new());
    DynamicImage::from(noise)
        .write_to(&mut bytes, format)
        .unwrap();
    bytes.into_inner()
}

#[tokio::test]
async fn read_makes_an_image_as_small_as_models_take_it() {
    let desk = Desk::new();
    desk.put("small.png", picture(30, 20, ImageFormat::Png));
    desk.put("screen.png", picture(3000, 1500, ImageFormat::Png));
    desk.put("moving.gif", picture(30, 20, ImageFormat::Gif));
    desk.put("broken.png", &picture(30, 20, ImageFormat::Png)[..60]);
    desk.put("tall.png", picture(1, 5000, ImageFormat::Png));
    desk.put("turned.jpg", turned(picture(30, 20, ImageFormat::Jpeg)));
    let names = [
        "small.png",
        "screen.png",
        "moving.gif",
        "broken.png",
        "tall.png",
        "turned.jpg",
    ];
    let calls = names.map(|name| ("read", json!({"path": name})));
    let results = desk.all(calls.into()).await;
    let image = |at: usize| match &results[at].content[1] {
        Part::Image { data, mime_type } => {
            assert!(data.len() <= 4_500_000, "{} bytes", data.len());
            let image = image::load_from_memory(&BASE64_STANDARD.decode(data).unwrap()).unwrap();
            (mime_type.as_str(), image.width(), image.height())
        }
        other => panic!("{other:?}"),
    };
    assert_eq!(image(0), ("image/png", 30, 20));
    assert_eq!(
        texts(&results[0])[0],
        "The image small.png, 30 x 20 pixels."
    );
    assert_eq!(image(1), ("image/jpeg", 2000, 1000));
    let note = "The image screen.png, 3000 x 1500 pixels. You see it at 2000 x 1000. Multiply a \
                position in it by 1.500 to get the one in the file.";
    assert_eq!(texts(&results[1])[0], note);
    assert_eq!(image(2), ("image/png", 30, 20));
    assert!(results[3].is_error);
    assert_eq!(image(4), ("image/png", 1, 2000));
    let note = texts(&results[4])[0];
    assert!(note.contains("by 2.500 "), "{note}");
    assert_eq!(image(5), ("image/jpeg", 20, 30));
}

/// A photo whose camera was held on its side.
fn turned(photo: Vec<u8>) -> Vec<u8> {
    let exif =
        b"\xff\xe1\0\x22Exif\0\0II*\0\x08\0\0\0\x01\0\x12\x01\x03\0\x01\0\0\0\x06\0\0\0\0\0\0\0";
    [&photo[..2], exif, &photo[2..]].concat()
}

#[tokio::test]
async fn read_refuses_an_image_that_no_memory_holds() {
    let desk = Desk::new();
    let mut image = picture(30, 20, ImageFormat::Png);
    // The width, the height and the checksum in the header of a PNG.
    image[16..20].copy_from_slice(&300_000_u32.to_be_bytes());
    image[20..24].copy_from_slice(&300_000_u32.to_be_bytes());
    let sum = checksum(&image[12..29]);
    image[29..33].copy_from_slice(&sum.to_be_bytes());
    desk.put("huge.png", image);
    let result = desk.one("read", json!({"path": "huge.png"})).await;
    let why = "Could not read the image huge.png: Memory limit exceeded.";
    assert_eq!(texts(&result), [why]);
}

/// The CRC-32 of PNG.
fn checksum(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(u32::MAX, |sum, byte| {
        (0..8).fold(sum ^ u32::from(*byte), |sum, _| match sum & 1 {
            1 => (sum >> 1) ^ 0xEDB8_8320,
            _ => sum >> 1,
        })
    })
}

#[tokio::test]
async fn files_that_are_none_are_left_alone() {
    let desk = Desk::new();
    desk.pipe("pipe");
    let edits = json!([{"old_text": "a", "new_text": "b"}]);
    let results = desk
        .all(vec![
            ("read", json!({"path": "pipe"})),
            ("write", json!({"path": "pipe", "content": "a"})),
            ("edit", json!({"path": "pipe", "edits": edits})),
            ("write", json!({"path": ".", "content": "a"})),
        ])
        .await;
    for (result, why) in results.iter().zip([
        "Could not read pipe: it is no regular file.",
        "Could not write pipe: it is no regular file.",
        "Could not read pipe: it is no regular file.",
        "Could not write .: it is a folder.",
    ]) {
        assert_eq!(texts(result), [why]);
    }
}

#[tokio::test]
async fn a_file_keeps_its_nature_when_its_content_changes() {
    let desk = Desk::new();
    desk.put("script", "old");
    desk.put("twin", "old");
    let path = |name: &str| desk.path().join(name);
    fs::set_permissions(path("script"), fs::Permissions::from_mode(0o750)).unwrap();
    fs::hard_link(path("twin"), path("other twin")).unwrap();
    symlink("script", path("link")).unwrap();
    let write = |name: &str| ("write", json!({"path": name, "content": "new"}));
    desk.all(vec![write("link"), write("twin")]).await;
    assert_eq!(desk.get("script"), "new");
    let mode = fs::metadata(path("script")).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o750);
    assert!(path("link").is_symlink());
    assert_eq!(desk.get("other twin"), "new");
}

#[tokio::test]
async fn write_and_edit_change_files() {
    let desk = Desk::new();
    desk.put("notes", "one\ntwo\nthree\n");
    let edit = |old: &str, new: &str| {
        let edits = json!([{"old_text": old, "new_text": new}]);
        ("edit", json!({"path": "notes", "edits": edits}))
    };
    let new = ("write", json!({"path": "a/b/new", "content": "hello"}));
    let calls = vec![
        new,
        edit("one", "1"),
        edit("two", "2"),
        edit("three", "3"),
        edit("x", "y"),
    ];
    let results = desk.all(calls).await;
    assert_eq!(texts(&results[0]), ["Wrote a/b/new."]);
    assert_eq!(desk.get("a/b/new"), "hello");
    assert_eq!(texts(&results[1]), ["Edited notes."]);
    assert_eq!(desk.get("notes"), "1\n2\n3\n");
    let patch = results[1].details.as_ref().unwrap()["patch"]
        .as_str()
        .unwrap();
    assert!(patch.starts_with("--- notes\n+++ notes\n@@ "), "{patch}");
    assert!(patch.contains("-one\n+1\n"), "{patch}");
    let why = "Did not change notes: the old_text is not in the file.";
    assert!(texts(&results[4])[0].starts_with(why));
}

#[tokio::test]
async fn edit_leaves_a_file_alone_that_is_no_text() {
    let desk = Desk::new();
    desk.put("data", b"a\xff");
    let edits = json!([{"old_text": "a", "new_text": "b"}]);
    let result = desk
        .one("edit", json!({"path": "data", "edits": edits}))
        .await;
    assert_eq!(
        texts(&result),
        ["Could not edit data: it is not a UTF-8 text."]
    );
    assert_eq!(fs::read(desk.path().join("data")).unwrap(), b"a\xff");
}

#[tokio::test]
async fn bash_tells_what_a_command_put_out_and_how_it_ended() {
    let desk = Desk::new();
    let run = |command: &str| ("bash", json!({"command": command}));
    let results = desk
        .all(vec![
            run("echo out; echo err >&2; echo \"it's $0\"; pwd -P"),
            run("echo no; exit 3"),
            run("true"),
            run("cat"),
            run("kill -9 $$"),
            ("bash", json!({"command": "sleep 0.01; echo", "timeout": 0})),
        ])
        .await;
    let folder = desk.path().canonicalize().unwrap();
    let all = format!("out\nerr\nit's bash\n{}\n", folder.display());
    assert_eq!(texts(&results[0]), [all]);
    assert_eq!(
        texts(&results[1]),
        ["no\n", "The command ended with exit code 3."]
    );
    assert_eq!(results[1].details, Some(json!({"exitCode": 3})));
    assert!(results[1].is_error);
    assert_eq!(texts(&results[2]), ["The call put nothing out."]);
    assert!(!results[2].is_error);
    assert_eq!(texts(&results[3]), ["The call put nothing out."]);
    assert_eq!(
        texts(&results[4]),
        ["The command ended with exit code 137."]
    );
    assert_eq!(texts(&results[5]), ["\n"]);
}

#[tokio::test]
async fn bash_declares_and_accepts_optional_description() {
    let shell = Rc::new(Bash::default());
    for (tool, expects_background) in [
        (bash(shell.clone()), false),
        (bash_with_background(shell)[0].clone(), true),
    ] {
        let spec = tool.spec();
        assert_eq!(spec.name, "bash");
        assert_eq!(
            spec.parameters["properties"]["description"],
            json!({
                "type": "string",
                "description": "A short phrase saying what the command does",
            })
        );
        assert_eq!(spec.parameters["required"], json!(["command"]));
        assert_eq!(spec.parameters["additionalProperties"], json!(false));
        assert_eq!(
            spec.parameters["properties"].get("background").is_some(),
            expects_background
        );
    }

    let desk = Desk::new();
    let results = desk
        .all(vec![
            (
                "bash",
                json!({"command": "echo with-desc", "description": "Print a greeting"}),
            ),
            ("bash", json!({"command": "echo without-desc"})),
            (
                "bash",
                json!({"command": "echo null-desc", "description": null}),
            ),
            (
                "bash",
                json!({"command": "echo bad-desc", "description": 123}),
            ),
        ])
        .await;
    assert_eq!(texts(&results[0]), ["with-desc\n"]);
    assert!(!results[0].is_error);
    assert_eq!(texts(&results[1]), ["without-desc\n"]);
    assert!(!results[1].is_error);
    assert_eq!(texts(&results[2]), ["null-desc\n"]);
    assert!(!results[2].is_error);
    assert!(results[3].is_error, "{:?}", results[3]);
    assert_eq!(results[3].details, None);
}

#[tokio::test]
async fn bash_keeps_all_of_a_long_output_in_a_file() {
    let desk = Desk::new();
    let result = desk.one("bash", json!({"command": "seq 100000"})).await;
    let [end, note] = texts(&result)[..] else {
        panic!("{result:?}");
    };
    assert!(end.starts_with("98001\n") && end.ends_with("\n100000\n"));
    let (note, _) = note.split_once(" All of it is in ").unwrap();
    let numbers: String = (1..=100_000).map(|number| format!("{number}\n")).collect();
    let before = numbers.len() - end.len();
    let expected = format!(
        "This is only the end of the output. 98000 lines and {before} bytes came before it."
    );
    assert_eq!(note, expected);
    let path = full_output(&result);
    assert_eq!(fs::read_to_string(&path).unwrap(), numbers);
    fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn a_program_can_go_on_after_its_command() {
    let desk = Desk::new();
    let pulse = desk.pulse();
    let stop = desk.pipe("stop");
    let program = "(exec 3>pulse; echo ready >&3; read -r word <stop; echo \"$word\" >&3)";
    let command = format!("{program} >log 2>&1 & echo ok");
    let result = desk.one("bash", json!({"command": command})).await;
    assert_eq!(texts(&result), ["ok\n"]);
    let alive = pulse.felt().await;
    let told = spawn_blocking(move || File::create(stop).unwrap().write_all(b"bye\n"));
    told.await.unwrap().unwrap();
    assert_eq!(alive.ended().await, "bye\n");
}

#[tokio::test]
async fn bash_does_not_wait_for_a_program_that_keeps_the_output() {
    let desk = Desk::new();
    let run = |command: &str| ("bash", json!({"command": command}));
    // The second one ends when nobody reads its output.
    let quiet = run("sleep 1000 & echo $!");
    let results = desk.all(vec![quiet, run("yes & echo ok")]).await;
    let sleeper = texts(&results[0])[0].trim();
    let stopped = Command::new("kill").arg(sleeper).status().unwrap();
    assert!(stopped.success());
    for result in &results {
        let note = "Something that the command started still runs.";
        let texts = texts(result);
        assert!(texts.last().unwrap().contains(note), "{texts:?}");
        assert_eq!(result.details, Some(json!({"exitCode": 0})));
    }
    fs::remove_file(full_output(&results[1])).unwrap();
}

#[tokio::test]
async fn bash_stops_a_command_that_takes_too_long_with_all_that_it_started() {
    let desk = Desk::new();
    let pulse = desk.pulse();
    let command = "exec 3>pulse; echo ready >&3; echo begun; set -m; sleep 1000 & wait";
    let results = desk
        .all(vec![
            ("bash", json!({"command": command, "timeout": 0.5})),
            ("bash", json!({"command": "yes", "timeout": 0.5})),
        ])
        .await;
    let note = "The command took longer than 0.5 seconds and was stopped.";
    assert_eq!(texts(&results[0]), ["begun\n", note]);
    let noisy = texts(&results[1])[1];
    assert!(noisy.ends_with(note), "{noisy}");
    fs::remove_file(full_output(&results[1])).unwrap();
    assert_eq!(pulse.felt().await.ended().await, "");
}

#[tokio::test]
async fn an_abort_stops_a_command_with_all_that_it_started() {
    let desk = Desk::new();
    let pulse = desk.pulse();
    let command = "exec 3>pulse; echo ready >&3; set -m; sleep 1000 & wait";
    let turn = Turn::call("a", "bash", json!({"command": command}));
    let agent = desk.agent(Rc::new(Scripted::new([turn]))).await;
    let chat = agent.root();
    chat.submit(Input::text("go")).await.unwrap();
    let abort = async {
        let alive = pulse.felt().await;
        chat.abort().await.unwrap();
        chat.wait_until_idle().await.unwrap();
        assert_eq!(alive.ended().await, "");
    };
    tokio::select! {
        error = agent.runner().serve() => panic!("{error}"),
        () = abort => {}
    }
}

/// Works with the agent, while it runs, until `talk` is over.
async fn talk<T>(agent: &Agent, talk: impl Future<Output = T>) -> T {
    tokio::select! {
        error = agent.runner().serve() => panic!("{error}"),
        done = talk => done,
    }
}

/// Has the model start a command in the background, and returns the file with its output.
async fn start_in_background(chat: &Conversation, model: &Scripted, arguments: Value) -> PathBuf {
    model.add([Turn::call("a", "bash", arguments), Turn::say("It runs.")]);
    chat.submit(Input::text("go")).await.unwrap();
    chat.wait_until_idle().await.unwrap();
    let requests = model.requests();
    let Some(Message::ToolResult(result)) = requests[1].messages.last() else {
        panic!("the model got no result");
    };
    let text = texts(result)[0];
    let (_, rest) = text.split_once(" Its output goes to ").expect(text);
    let (file, waits) = rest.split_once(". ").expect(text);
    // A model that does not know this looks at the file until the command ends.
    assert!(waits.contains("end your turn"), "{text}");
    file.into()
}

/// Waits until nothing runs any more, also in the background.
async fn all_ended(chat: &Conversation) {
    let mut watch = chat.watch();
    while watch.next().await.unwrap().unwrap_or_default() != Live::default() {}
}

#[tokio::test]
async fn a_command_in_the_background_reports_how_it_ended() {
    let fails = "read -r word <go; echo \"$word\"; echo oops >/dev/stderr; exit 3";
    let works = "read -r word <go; echo it\\'s on";
    for (arguments, end, output) in [
        (
            json!({"command": fails}),
            "ended with exit code 3",
            "go\noops\n",
        ),
        (
            json!({"command": works}),
            "ended with exit code 0",
            "it's on\n",
        ),
        (
            json!({"command": "exec sleep 1000", "timeout": 0.5}),
            "took longer than 0.5 seconds and was stopped",
            "",
        ),
    ] {
        let desk = Desk::new();
        let go = desk.pipe("go");
        let model = Rc::new(Scripted::new([]));
        let agent = desk.agent(model.clone()).await;
        let chat = agent.root();
        let mut arguments = arguments;
        arguments["background"] = json!(true);
        talk(&agent, async {
            let file = start_in_background(&chat, &model, arguments).await;
            model.add([Turn::say("I see.")]);
            // Open for both, so that nothing waits here for a reader.
            let mut go = File::options().read(true).write(true).open(go).unwrap();
            go.write_all(b"go\n").unwrap();
            all_ended(&chat).await;
            let requests = model.requests();
            let Some(Message::User(heard)) = requests[2].messages.last() else {
                panic!("the model heard nothing");
            };
            let Part::Text { text } = &heard.content[1] else {
                panic!("{heard:?}");
            };
            let how = format!("The command {end}. Its output is in {}.", file.display());
            assert_eq!(*text, how);
            assert_eq!(fs::read_to_string(&file).unwrap(), output);
            fs::remove_file(file).unwrap();
        })
        .await;
    }
}

#[tokio::test]
async fn a_model_can_stop_a_command_in_the_background_with_all_that_it_started() {
    let desk = Desk::new();
    let pulse = desk.pulse();
    let command = "exec 3>pulse; echo ready >&3; set -m; sleep 1000 & wait";
    let model = Rc::new(Scripted::new([]));
    let agent = desk.agent(model.clone()).await;
    let chat = agent.root();
    talk(&agent, async {
        let arguments = json!({"command": command, "background": true});
        let file = start_in_background(&chat, &model, arguments).await;
        let alive = pulse.felt().await;
        let live = chat.watch().next().await.unwrap().unwrap();
        let number = live.background[0].id.0;
        let stop = |id| Turn::call(id, "stop", json!({"number": number}));
        model.add([stop("b"), stop("c"), Turn::say("Done.")]);
        chat.submit(Input::text("stop it")).await.unwrap();
        all_ended(&chat).await;
        assert_eq!(alive.ended().await, "");
        let requests = model.requests();
        let results = requests[4]
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::ToolResult(result) => Some(texts(result)[0].to_owned()),
                _ => None,
            });
        let results: Vec<String> = results.skip(1).collect();
        let stopped = format!("{number} was stopped.");
        let nothing = format!("Nothing runs in the background as {number}.");
        assert_eq!(results, [stopped, nothing]);
        fs::remove_file(file).unwrap();
    })
    .await;
}

#[tokio::test]
async fn a_model_still_knows_a_command_in_the_background_after_a_summary() {
    let command = format!("# wait\nexec  sleep 1000 # {}", "é".repeat(300));
    for arguments in [
        json!({"command": command, "background": true}),
        json!({"command": command, "description": "Wait for a signal", "background": true}),
    ] {
        let desk = Desk::new();
        let model = Rc::new(Scripted::new([]));
        let agent = desk.agent(model.clone()).await;
        let chat = agent.root();
        talk(&agent, async {
            let file = start_in_background(&chat, &model, arguments).await;
            let number = chat.watch().next().await.unwrap().unwrap().background[0]
                .id
                .0;
            let turns = ["Long.", "The summary.", "Next."];
            model.add(turns.map(Turn::say));
            // This alone fills what stays, so all before it goes.
            let long = Input::text("x".repeat(90_000));
            chat.submit(long).await.unwrap();
            chat.compact(Compact::default()).await.unwrap();
            chat.submit(Input::text("next")).await.unwrap();
            chat.wait_until_idle().await.unwrap();
            let requests = model.requests();
            let messages = requests.last().unwrap().messages.iter();
            let first = messages.filter_map(|message| match message {
                Message::User(user) => Some(user.content[0].clone()),
                _ => None,
            });
            let Some(Part::Text { text }) = first.into_iter().next() else {
                panic!("the model got no summary");
            };
            let (_, list) = text.split_once("</summary>\n\n").expect(&text);
            let expected = format!(
                "These commands still run in the background. A message comes when one ends.\n\
                 - {number}: `# wait exec sleep 1000 # {}`, output in {}",
                "é".repeat(175),
                file.display()
            );
            assert_eq!(list, expected);
            fs::remove_file(file).unwrap();
        })
        .await;
    }
}

#[tokio::test]
async fn codemode_bash_returns_exit_code_and_up_to_one_mib_head_tail() {
    let desk = Desk::new();
    let code = r#"
        const fail = await tools.bash({ command: "echo hi; exit 3" });
        const mid = await tools.bash({ command: "seq 20000" });
        const huge = await tools.bash({ command: "seq 250000" });
        const timedOut = await tools.bash({ command: "sleep 10", timeout: 0.2 })
            .then(() => "unexpected", (error) => error.message);
        const aliased = await tools.Bash({ command: "echo alias" });
        return {
            fail,
            midOk: !mid.truncated && !("fullOutputPath" in mid) && mid.exitCode === 0
                && mid.output.startsWith("1\n") && mid.output.endsWith("\n20000\n"),
            hugeTruncated: huge.truncated,
            hugeExit: huge.exitCode,
            hugePath: huge.fullOutputPath,
            hugeHasHeadTail: huge.output.startsWith("1\n")
                && huge.output.includes("bytes omitted")
                && huge.output.endsWith("\n250000\n"),
            timedOut: timedOut.includes("took longer than 0.2 seconds"),
            aliased: aliased.output,
        };
    "#;
    let result = desk.one("codemode", json!({"code": code})).await;
    assert!(!result.is_error, "{result:?}");
    let parts = texts(&result);
    assert_eq!(parts.len(), 1, "unexpected extra notes: {parts:?}");
    let parsed: Value = serde_json::from_str(parts[0]).unwrap();
    assert_eq!(
        parsed["fail"],
        json!({"output": "hi\n", "exitCode": 3, "truncated": false})
    );
    assert_eq!(parsed["midOk"], true);
    assert_eq!(parsed["hugeTruncated"], true);
    assert_eq!(parsed["hugeExit"], 0);
    assert_eq!(parsed["hugeHasHeadTail"], true);
    assert_eq!(parsed["timedOut"], true);
    assert_eq!(parsed["aliased"], "alias\n");
    let full_path = PathBuf::from(parsed["hugePath"].as_str().unwrap());
    let full_content = fs::read_to_string(&full_path).unwrap();
    assert!(full_content.starts_with("1\n2\n") && full_content.ends_with("\n250000\n"));
    fs::remove_file(full_path).unwrap();
}

#[tokio::test]
async fn codemode_read_handles_up_to_one_mib_and_truthful_truncation() {
    let desk = Desk::new();
    desk.put("empty.txt", "");
    let medium: String = (1..=4000).map(|n| format!("line-{n:04}\n")).collect();
    desk.put("medium.txt", &medium);
    let huge: String = (1..=30_000)
        .map(|n| format!("row-{n:05}-{}\n", "x".repeat(32)))
        .collect();
    assert!(huge.len() > 1024 * 1024);
    desk.put("huge.txt", &huge);
    // UTF-8 BOM file where an explicit limit still hits the 1 MiB cap, and blank lines sit before cut.
    let bom_huge = format!("\u{feff}hello\n\n\n{}\nend\n", "x".repeat(1024 * 1024));
    desk.put("bom_huge.txt", &bom_huge);

    let code = r#"
        const empty = await tools.read({ path: "empty.txt" });
        const med = await tools.read({ path: "medium.txt" });
        const slice = await tools.read({ path: "medium.txt", offset: 10, limit: 5 });
        const part1 = await tools.read({ path: "huge.txt" });
        const match = part1.match(/Go on with offset (\d+)\./);
        const offset = match ? Number(match[1]) : 0;
        const part2 = offset ? await tools.read({ path: "huge.txt", offset }) : "";
        const bomPart = await tools.read({ path: "bom_huge.txt", offset: 1, limit: 5 });
        return {
            empty,
            medLines: med.trimEnd().split("\n").length,
            medEnds: med.endsWith("line-4000\n"),
            slice,
            hasOffset: offset > 2000,
            part2Ends: part2.endsWith(`row-30000-${"x".repeat(32)}\n`),
            bomPreservesBlankAndHint: bomPart === "hello\n\n[These are lines 1 to 2 of 5. Go on with offset 3.]",
        };
    "#;
    let result = desk.one("codemode", json!({"code": code})).await;
    assert!(!result.is_error, "{result:?}");
    let parts = texts(&result);
    assert_eq!(parts.len(), 1, "unexpected extra notes: {parts:?}");
    let parsed: Value = serde_json::from_str(parts[0]).unwrap();
    assert_eq!(parsed["empty"], "");
    assert_eq!(parsed["medLines"], 4000);
    assert_eq!(parsed["medEnds"], true);
    assert_eq!(
        parsed["slice"],
        "line-0010\nline-0011\nline-0012\nline-0013\nline-0014\n"
    );
    assert_eq!(parsed["hasOffset"], true);
    assert_eq!(parsed["part2Ends"], true);
    assert_eq!(parsed["bomPreservesBlankAndHint"], true);
}
