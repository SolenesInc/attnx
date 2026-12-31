//! End-to-end tests for the Unix-socket profile server (`attnx serve --socket`):
//! - C21: `SIGKILL` recovery across mixed-state chats in one profile DB (idle, approval hold,
//!   `codemode` replay without re-execution, interrupted `bash` without re-execution, mid-stream
//!   resume, and F10 mid-text crash-to-fail guard)
//! - C22: Non-blocking async MCP connect (hanging 30 s HTTP server does not stall socket or
//!   built-in tools), 0-provider boot, live `UpdateConfig` (keys, catalog, ChatGPT reload,
//!   name-keyed MCP diff & reconnect refresh) without interrupting an active turn, `Ping`/`Pong`
//!   on the `Session` loop, and clean `SIGTERM` shutdown (WAL truncated, MCP children stopped,
//!   socket removed, `.lock` preserved)
//! - C23: `Prune` over Unix socket (`deleted` + `deferred` + cascade + empty-list retry) and
//!   real protocol-2 NDJSON fixture export for `attn`
//! - Error exit codes (`EXIT_DATABASE_CORRUPT`, `EXIT_NEWER_SCHEMA`) and `.lock` protecting a live
//!   socket

mod service;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use attnx_protocol::{EXIT_DATABASE_CORRUPT, EXIT_NEWER_SCHEMA, VERSION};
use rustix::process::{Pid, Signal, kill_process, test_kill_process};
use serde_json::{Value, json};
use service::{Reply, Service, called, request, said, whole};
use tempfile::TempDir;

struct ProfileServer {
    child: Child,
    socket: PathBuf,
}

impl ProfileServer {
    fn spawn(
        folder: &TempDir,
        socket: PathBuf,
        session: PathBuf,
        envs: impl IntoIterator<Item = (&'static str, String)>,
    ) -> Self {
        let mut cmd = Self::command(folder, &socket, &session, envs);
        let child = cmd.spawn().expect("spawn attnx serve --socket");
        Self { child, socket }
    }

    fn command(
        folder: &TempDir,
        socket: &Path,
        session: &Path,
        envs: impl IntoIterator<Item = (&'static str, String)>,
    ) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_attnx"));
        cmd.args(["serve", "--socket"])
            .arg(socket)
            .arg("--session")
            .arg(session)
            .env("HOME", folder.path().join("home"))
            .env("TMPDIR", folder.path())
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("XDG_CACHE_HOME")
            .env_remove("OPENAI_API_KEY")
            .env_remove("OPENAI_BASE_URL")
            .env_remove("ANTHROPIC_API_KEY")
            .env_remove("OPENCODE_API_KEY")
            .env_remove("ATTNX_MCP_SERVERS")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        for (k, v) in envs {
            cmd.env(k, v);
        }
        cmd
    }

    fn connect(&mut self) -> SocketClient {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            match UnixStream::connect(&self.socket) {
                Ok(stream) => return SocketClient::new(stream),
                Err(_) => {
                    if let Some(status) = self.child.try_wait().unwrap() {
                        let mut stderr = String::new();
                        if let Some(mut err) = self.child.stderr.take() {
                            let _ = err.read_to_string(&mut stderr);
                        }
                        panic!("attnx serve --socket exited before listening ({status}): {stderr}");
                    }
                    assert!(
                        Instant::now() < deadline,
                        "timed out waiting for Unix socket {}",
                        self.socket.display()
                    );
                    thread::sleep(Duration::from_millis(2));
                }
            }
        }
    }

    fn sigterm(mut self) -> std::process::ExitStatus {
        let pid = Pid::from_raw(self.child.id() as i32).unwrap();
        kill_process(pid, Signal::TERM).unwrap();
        self.child.wait().unwrap()
    }

    fn sigkill(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ProfileServer {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

struct SocketClient {
    writer: UnixStream,
    lines: std::io::Lines<BufReader<UnixStream>>,
    buffered: VecDeque<Value>,
    positions: HashMap<u64, Value>,
    program_positions: HashMap<u64, Value>,
    works: HashMap<String, Value>,
    transcript: Vec<Value>,
}

impl SocketClient {
    fn new(stream: UnixStream) -> Self {
        stream
            .set_read_timeout(Some(Duration::from_secs(60)))
            .unwrap();
        let reader = stream.try_clone().unwrap();
        Self {
            writer: stream,
            lines: BufReader::new(reader).lines(),
            buffered: VecDeque::new(),
            positions: HashMap::new(),
            program_positions: HashMap::new(),
            works: HashMap::new(),
            transcript: Vec::new(),
        }
    }

    fn send(&mut self, cmd: Value) {
        self.transcript.push(json!({"dir": "c->s", "msg": cmd}));
        let line = serde_json::to_string(&cmd).unwrap();
        writeln!(self.writer, "{line}").unwrap();
        self.writer.flush().unwrap();
    }

    fn hello_and_subscribe(&mut self) -> (Value, Value) {
        self.send(json!({"type": "hello", "protocol": VERSION}));
        let ready = self.until(|m| m["type"] == "ready").pop().unwrap();
        self.send(json!({"type": "subscribeProfile"}));
        let reg = self
            .until(|m| m["type"] == "registry" && m["full"] == true)
            .pop()
            .unwrap();
        (ready, reg)
    }

    fn create_root(
        &mut self,
        request: &str,
        setup: Value,
        actor: Option<Value>,
        fork: Option<Value>,
    ) -> u64 {
        let mut cmd = json!({
            "type": "create",
            "request": request,
            "setup": setup,
        });
        if let Some(actor) = actor {
            cmd["actor"] = actor;
        }
        if let Some(fork) = fork {
            cmd["fork"] = fork;
        }
        self.send(cmd);
        let created = self
            .until(|m| m["type"] == "created" && m["request"] == request)
            .pop()
            .unwrap();
        created["conversation"].as_u64().unwrap()
    }

    fn follow(&mut self, conversation: u64, after: Option<&Value>, setup: Option<Value>) {
        let mut cmd = json!({
            "type": "follow",
            "conversation": conversation,
        });
        if let Some(after) = after
            && !after.is_null()
        {
            cmd["after"] = after.clone();
        }
        if let Some(setup) = setup {
            cmd["setup"] = setup;
        }
        self.send(cmd);
    }

    fn follow_program(&mut self, program: u64, after: Option<&Value>) {
        let mut cmd = json!({
            "type": "followProgram",
            "program": program,
        });
        if let Some(after) = after
            && !after.is_null()
        {
            cmd["after"] = after.clone();
        }
        self.send(cmd);
    }

    fn work(&mut self, subject: Value, request: &str, op: Value) {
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

    fn submit(&mut self, conversation: u64, request: &str, text: &str) {
        self.work(
            json!({"conversation": conversation}),
            request,
            json!({"op": "submit", "content": [{"type": "text", "text": text}]}),
        );
    }

    fn decide(&mut self, subject: Value, request: &str, call: &str, task: u64, allow: bool) {
        let op = if allow {
            json!({"op": "decide", "call": call, "task": task, "decision": "allow"})
        } else {
            json!({"op": "decide", "call": call, "task": task, "decision": "refuse", "words": "no"})
        };
        self.work(subject, request, op);
    }

    fn next_msg(&mut self) -> Value {
        if let Some(msg) = self.buffered.pop_front() {
            return msg;
        }
        let line = self
            .lines
            .next()
            .expect("profile server closed socket unexpectedly")
            .expect("read line from socket");
        let msg: Value = serde_json::from_str(&line).expect("parse protocol 2 JSON");
        self.transcript.push(json!({"dir": "s->c", "msg": msg}));
        self.track(&msg);
        msg
    }

    fn track(&mut self, msg: &Value) {
        match msg["type"].as_str() {
            Some("registry") => {
                if msg["full"] == true {
                    self.works.clear();
                }
                if let Some(changed) = msg["changed"].as_array() {
                    for w in changed {
                        let key = w["subject"].to_string();
                        self.works.insert(key, w.clone());
                    }
                }
                if let Some(removed) = msg["removed"].as_array() {
                    for sub in removed {
                        self.works.remove(&sub.to_string());
                    }
                }
            }
            Some("stream") => {
                let frame = &msg["frame"];
                if frame["type"] == "position" {
                    if let Some(conv) = msg["subject"]["conversation"].as_u64() {
                        self.positions.insert(conv, frame["after"].clone());
                    } else if let Some(prog) = msg["subject"]["program"].as_u64() {
                        self.program_positions.insert(prog, frame["after"].clone());
                    }
                }
            }
            _ => {}
        }
    }

    fn until(&mut self, pred: impl Fn(&Value) -> bool) -> Vec<Value> {
        let mut out = Vec::new();
        loop {
            let msg = self.next_msg();
            let hit = pred(&msg);
            out.push(msg);
            if hit {
                return out;
            }
        }
    }

    fn work_of(&self, subject: &Value) -> Option<&Value> {
        self.works.get(&subject.to_string())
    }

    fn dump_fixture_if_requested(&self, env_var: &str) {
        if let Ok(path) = std::env::var(env_var) {
            let mut file = File::create(&path).expect("create fixture file");
            for line in &self.transcript {
                writeln!(file, "{}", serde_json::to_string(line).unwrap()).unwrap();
            }
        }
    }
}

/// Simple HTTP MCP server that counts `initialize` calls and serves configurable tools.
struct TestHttpMcp {
    url: String,
    init_count: Arc<AtomicUsize>,
    tool_calls: Arc<Mutex<Vec<(String, Value)>>>,
}

impl TestHttpMcp {
    fn start(
        name: &'static str,
        tool_names: &'static [&'static str],
        answer_text: &'static str,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let init_count = Arc::new(AtomicUsize::new(0));
        let tool_calls = Arc::new(Mutex::new(Vec::new()));
        let init_c = init_count.clone();
        let calls_c = tool_calls.clone();
        thread::spawn(move || {
            while let Ok((mut stream, _)) = listener.accept() {
                let (_, asked) = request(&mut stream);
                let method = asked["method"].as_str().unwrap_or("");
                let result = match method {
                    "server/discover" => json!({"result": {
                        "resultType": "complete",
                        "supportedVersions": ["2025-11-25"],
                        "capabilities": {"tools": {}},
                        "ttlMs": 0,
                        "cacheScope": "public",
                    }}),
                    "initialize" => {
                        init_c.fetch_add(1, Ordering::SeqCst);
                        json!({"result": {
                            "protocolVersion": asked["params"]["protocolVersion"],
                            "capabilities": {"tools": {}},
                            "serverInfo": {"name": name, "version": "1"},
                            "instructions": format!("Use {name} tools."),
                        }})
                    }
                    "tools/list" => {
                        let tools = tool_names.iter().map(|tool_name| {
                            json!({"name": tool_name, "description": format!("{name} tool"), "inputSchema": {"type": "object"}})
                        });
                        json!({"result": {"tools": tools.collect::<Vec<_>>()}})
                    }
                    "tools/call" => {
                        let called_name = asked["params"]["name"].as_str().unwrap_or("").to_owned();
                        calls_c
                            .lock()
                            .unwrap()
                            .push((called_name, asked["params"]["arguments"].clone()));
                        json!({"result": {"content": [{"type": "text", "text": answer_text}]}})
                    }
                    m if m.starts_with("notifications/") => {
                        let accepted =
                            "HTTP/1.1 202 \r\nconnection: close\r\ncontent-length: 0\r\n\r\n";
                        let _ = stream.write_all(accepted.as_bytes());
                        continue;
                    }
                    _ => json!({"error": {"code": -32601, "message": "no such method"}}),
                };
                let mut body = json!({"jsonrpc": "2.0", "id": asked["id"]});
                body.as_object_mut()
                    .unwrap()
                    .extend(result.as_object().unwrap().clone());
                let body = body.to_string();
                let resp = format!(
                    "HTTP/1.1 200 \r\nconnection: close\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
            }
        });
        Self {
            url,
            init_count,
            tool_calls,
        }
    }

    fn init_count(&self) -> usize {
        self.init_count.load(Ordering::SeqCst)
    }
}

fn slow_completed(start: Vec<Value>, go_on: Receiver<()>, mut rest: Vec<Value>) -> Reply {
    let usage = json!({"input_tokens": 1, "output_tokens": 1, "total_tokens": 2});
    let response = json!({"id": "response", "usage": usage});
    rest.push(json!({"type": "response.completed", "response": response}));
    Reply::Slow(start, go_on, rest)
}

/// Hanging HTTP MCP server: accepts TCP connections and never replies (simulates 30 s hang).
fn start_hanging_http_mcp() -> (String, Receiver<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let (tx, rx) = channel();
    thread::spawn(move || {
        let mut held: Vec<TcpStream> = Vec::new();
        while let Ok((stream, _)) = listener.accept() {
            let _ = tx.send(());
            held.push(stream);
        }
    });
    (url, rx)
}

/// Stdio MCP server script that logs its PID, supports `exit_now` to test reconnect with
/// dynamically refreshed tools & instructions (when `$FOLDER/v2` exists).
const DYNAMIC_STDIO_MCP: &str = r#"
echo $$ >>"$FOLDER/mcp_pids"
while read -r line; do
    id=$(sed -n 's/.*"id":\([0-9]*\).*/\1/p' <<<"$line")
    case $line in
        *'"server/discover"'*) answer='"error":{"code":-32601,"message":"no such method"}' ;;
        *'"initialize"'*)
            if [ -f "$FOLDER/v2" ]; then
                answer='"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"beta","version":"2"},"instructions":"BETA_V2_INSTRUCTIONS"}'
            else
                answer='"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"beta","version":"1"},"instructions":"BETA_V1_INSTRUCTIONS"}'
            fi ;;
        *'"tools/list"'*)
            if [ -f "$FOLDER/v2" ]; then
                answer='"result":{"tools":[{"name":"beta_v2_tool","inputSchema":{"type":"object"}},{"name":"crash_now","inputSchema":{"type":"object"}}]}'
            else
                answer='"result":{"tools":[{"name":"beta_v1_tool","inputSchema":{"type":"object"}},{"name":"crash_now","inputSchema":{"type":"object"}}]}'
            fi ;;
        *'"crash_now"'*) exit 1 ;;
        *'"tools/call"'*) answer='"result":{"content":[{"type":"text","text":"beta-ok"}]}' ;;
        *) continue ;;
    esac
    printf '{"jsonrpc":"2.0","id":%s,%s}\n' "$id" "$answer"
done
"#;

/// C21: Unix-socket `SIGKILL` recovery across 6 mixed-state chats in one profile DB.
#[test]
fn c21_sigkill_recovery_over_unix_socket() {
    let folder = tempfile::tempdir().unwrap();
    let sock = folder.path().join("attnx.sock");
    let db = folder.path().join("profile.db");

    // Prepare files and FIFO for chats 2, 3, 4.
    let marker2 = folder.path().join("marker2.txt");
    let cm_input_a = folder.path().join("cm_a.txt");
    let cm_input_b = folder.path().join("cm_b.txt");
    let marker3 = folder.path().join("marker3.txt");
    let marker4 = folder.path().join("marker4.txt");
    let pulse4 = folder.path().join("pulse4.fifo");
    fs::write(&cm_input_a, "ALPHA_CONTENT").unwrap();
    fs::write(&cm_input_b, "BETA_CONTENT").unwrap();
    assert!(
        Command::new("mkfifo")
            .arg(&pulse4)
            .status()
            .unwrap()
            .success()
    );

    let cm_code = format!(
        "const a = await tools.read({{path: {:?}}});\n\
         const b = await tools.read({{path: {:?}}});\n\
         const c = await tools.bash({{command: {:?}}});\n\
         return a.trim() + '+' + b.trim() + '+' + c.output.trim();",
        cm_input_a.to_str().unwrap(),
        cm_input_b.to_str().unwrap(),
        format!(
            "echo cm_ran >> {:?} && echo CM_OK",
            marker3.to_str().unwrap()
        ),
    );

    let bash4_cmd = format!(
        "echo started >> {:?}; exec 3>{:?}; echo ready >&3; sleep 1000",
        marker4.to_str().unwrap(),
        pulse4.to_str().unwrap()
    );

    let pre_service = Service::routed([
        ("CHAT1_IDLE", vec![whole([said("Idle chat answer.")])]),
        (
            "CHAT2_APPROVAL",
            vec![whole([called(
                "c2",
                "bash",
                json!({"command": format!("echo approved >> {:?}", marker2.to_str().unwrap())}),
            )])],
        ),
        (
            "CHAT3_CODEMODE",
            vec![whole([called("c3", "codemode", json!({"code": cm_code}))])],
        ),
        (
            "CHAT4_BASH",
            vec![whole([called("c4", "bash", json!({"command": bash4_cmd}))])],
        ),
        ("CHAT5_STREAM", vec![Reply::Start(said("Part one "))]),
        ("CHAT6_F10", vec![Reply::Start(said("Orphan half"))]),
    ]);

    let mut server1 = ProfileServer::spawn(
        &folder,
        sock.clone(),
        db.clone(),
        [
            ("OPENAI_API_KEY", "test-key".into()),
            ("OPENAI_BASE_URL", pre_service.url.clone()),
        ],
    );
    let mut c1 = server1.connect();

    // Verify socket permissions are strictly 0600.
    let mode = fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "Unix socket mode must be 0600, got {mode:o}");

    let (ready, _) = c1.hello_and_subscribe();
    assert_eq!(ready["protocol"], VERSION);

    let setup_with = |free: Value| {
        json!({
            "cwd": folder.path(),
            "model": {"provider": "openai", "model": "one"},
            "instructions": "Test.",
            "freeTools": free,
        })
    };

    let chat1 = c1.create_root(
        "cr-1",
        setup_with(json!(["read"])),
        Some(json!({"session": "s-1"})),
        None,
    );
    let chat2 = c1.create_root(
        "cr-2",
        setup_with(json!(["read"])),
        Some(json!({"session": "s-2"})),
        None,
    );
    let chat3 = c1.create_root(
        "cr-3",
        setup_with(json!(["read", "codemode"])),
        Some(json!({"session": "s-3"})),
        None,
    );
    let chat4 = c1.create_root(
        "cr-4",
        setup_with(json!(["*"])),
        Some(json!({"session": "s-4"})),
        None,
    );
    let chat5 = c1.create_root(
        "cr-5",
        setup_with(json!(["read"])),
        Some(json!({"session": "s-5"})),
        None,
    );
    let chat6 = c1.create_root(
        "cr-6",
        setup_with(json!(["read"])),
        Some(json!({"session": "s-6"})),
        None,
    );

    for conv in [chat1, chat2, chat3, chat4, chat5, chat6] {
        c1.follow(conv, None, None);
    }

    // 1. Idle chat finishes completely (wait for idle status so final Position has arrived).
    c1.submit(chat1, "m1", "CHAT1_IDLE");
    c1.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": chat1})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "end"
    });
    c1.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": chat1})
            && m["frame"]["type"] == "status"
            && m["frame"]["working"] == false
    });
    let chat1_after = c1.positions[&chat1].clone();

    // 2. Approval-hold chat reaches `asking` on `bash`.
    c1.submit(chat2, "m2", "CHAT2_APPROVAL");
    c1.until(|m| {
        m["type"] == "registry"
            && m["changed"].as_array().is_some_and(|arr| {
                arr.iter().any(|w| {
                    w["subject"] == json!({"conversation": chat2}) && w["phase"] == "asking"
                })
            })
    });

    // 3. Codemode chat runs calls 1 & 2 (`read`), then pauses in `asking` on call 3 (`bash`).
    c1.submit(chat3, "m3", "CHAT3_CODEMODE");
    c1.until(|m| {
        m["type"] == "registry"
            && m["changed"].as_array().is_some_and(|arr| {
                arr.iter().any(|w| {
                    w["subject"].get("program").is_some()
                        && w["owner"] == chat3
                        && w["phase"] == "asking"
                })
            })
    });
    let prog3_work = c1
        .works
        .values()
        .find(|w| w["subject"].get("program").is_some() && w["owner"] == chat3)
        .unwrap()
        .clone();
    let prog3_id = prog3_work["subject"]["program"].as_u64().unwrap();
    c1.follow_program(prog3_id, None);

    // 4. Running bash chat starts and signals over FIFO.
    c1.submit(chat4, "m4", "CHAT4_BASH");
    let mut pulse4_reader = File::open(&pulse4).unwrap();
    let mut ready_buf = [0u8; 6];
    pulse4_reader.read_exact(&mut ready_buf).unwrap();
    assert_eq!(&ready_buf, b"ready\n");

    // 5. Mid-stream LLM chat streams partial text.
    c1.submit(chat5, "m5", "CHAT5_STREAM");
    c1.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": chat5})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "text"
    });

    // 6. Mid-text F10 chat streams partial text.
    c1.submit(chat6, "m6", "CHAT6_F10");
    c1.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": chat6})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "text"
            && m["frame"]["item"]["text"] == "Orphan half"
    });

    // Record cursors before SIGKILL.
    let cursors: BTreeMap<u64, Value> = [chat1, chat2, chat3, chat4, chat5, chat6]
        .into_iter()
        .map(|id| (id, c1.positions.get(&id).cloned().unwrap_or(Value::Null)))
        .collect();
    let prog3_after = c1
        .program_positions
        .get(&prog3_id)
        .cloned()
        .unwrap_or(Value::Null);

    // Delete `cm_a.txt` and `cm_b.txt` BEFORE restart: proving codemode replays calls 1 & 2 from
    // its durable Journal with ZERO re-execution on disk.
    fs::remove_file(&cm_input_a).unwrap();
    fs::remove_file(&cm_input_b).unwrap();

    // SIGKILL the profile server.
    server1.sigkill();
    drop(c1);

    // Confirm WATCHER killed Chat 4's bash process cleanly (FIFO hits EOF).
    let mut eof_buf = Vec::new();
    pulse4_reader.read_to_end(&mut eof_buf).unwrap();

    // Start post-restart provider service.
    let post_service = Service::routed([
        ("CHAT2_APPROVAL", vec![whole([said("Chat 2 done.")])]),
        (
            "CHAT3_CODEMODE",
            vec![whole([said("Chat 3 codemode done.")])],
        ),
        (
            "CHAT4_BASH",
            vec![whole([said("Chat 4 recovered from interrupt.")])],
        ),
        (
            "CHAT5_STREAM",
            vec![whole([said("Full recovered answer.")])],
        ),
        (
            "CHAT6_F10",
            vec![Reply::Refuse(
                401,
                json!({"error": {"message": "invalid_api_key"}}),
            )],
        ),
    ]);

    // Restart profile server over the stale socket file.
    let mut server2 = ProfileServer::spawn(
        &folder,
        sock.clone(),
        db.clone(),
        [
            ("OPENAI_API_KEY", "test-key".into()),
            ("OPENAI_BASE_URL", post_service.url.clone()),
        ],
    );
    let mut c2 = server2.connect();
    c2.hello_and_subscribe();

    // Re-follow all 6 chats at their last committed cursors, plus Chat 3's program.
    for conv in [chat1, chat2, chat3, chat4, chat5, chat6] {
        c2.follow(conv, cursors.get(&conv), None);
    }
    c2.follow_program(prog3_id, Some(&prog3_after));

    // Approve Chat 2's surviving hold and Chat 3's surviving program hold.
    let chat2_hold = c2
        .work_of(&json!({"conversation": chat2}))
        .expect("chat2 in registry")["holds"][0]
        .clone();
    c2.decide(
        json!({"conversation": chat2}),
        "dec-2",
        chat2_hold["call"].as_str().unwrap(),
        chat2_hold["task"].as_u64().unwrap(),
        true,
    );

    let prog3_hold = c2
        .work_of(&json!({"program": prog3_id}))
        .expect("prog3 in registry")["holds"][0]
        .clone();
    c2.decide(
        json!({"program": prog3_id}),
        "dec-3",
        prog3_hold["call"].as_str().unwrap(),
        prog3_hold["task"].as_u64().unwrap(),
        true,
    );

    // Collect all messages until chats 2, 3, 4, 5, 6 have all emitted `Item::End` and are idle.
    let mut ended_chats = std::collections::BTreeSet::new();
    let mut all_msgs = Vec::new();
    while ended_chats.len() < 5 {
        let msg = c2.next_msg();
        if msg["type"] == "stream"
            && msg["frame"]["type"] == "item"
            && msg["frame"]["item"]["kind"] == "end"
            && let Some(conv) = msg["subject"]["conversation"].as_u64()
            && [chat2, chat3, chat4, chat5, chat6].contains(&conv)
        {
            ended_chats.insert(conv);
        }
        all_msgs.push(msg);
    }
    // Wait for idle status on chat1..chat6 via a Ping barrier after all runs settle.
    c2.send(json!({"type": "ping", "id": "settle"}));
    let tail = c2.until(|m| m["type"] == "pong" && m["id"] == "settle");
    all_msgs.extend(tail);

    let frames_for = |conv: u64| -> Vec<Value> {
        all_msgs
            .iter()
            .filter(|m| m["type"] == "stream" && m["subject"] == json!({"conversation": conv}))
            .map(|m| m["frame"].clone())
            .collect()
    };

    // Assert Chat 1 (idle): ZERO duplicate `item` frames and cursor unchanged.
    let f1 = frames_for(chat1);
    assert!(
        !f1.iter().any(|f| f["type"] == "item"),
        "idle chat must not replay duplicate items on reconnect: {f1:?}"
    );
    assert_eq!(
        c2.positions.get(&chat1).unwrap_or(&chat1_after),
        &chat1_after
    );

    // Assert Chat 2 (approval hold): bash ran ONCE and completed cleanly.
    assert_eq!(fs::read_to_string(&marker2).unwrap(), "approved\n");
    let f2 = frames_for(chat2);
    assert!(
        f2.iter()
            .any(|f| f["type"] == "item" && f["item"]["text"] == "Chat 2 done."),
        "chat2 frames: {f2:?}"
    );

    // Assert Chat 3 (codemode): calls 1 & 2 replayed from Journal (files deleted) and call 3 ran ONCE.
    assert_eq!(fs::read_to_string(&marker3).unwrap(), "cm_ran\n");
    let f3 = frames_for(chat3);
    assert!(
        f3.iter().any(|f| f["type"] == "item"
            && f["item"]["kind"] == "call"
            && f["item"]["tool"] == "codemode"
            && f["item"]["text"]
                .as_str()
                .is_some_and(|t| t.contains("ALPHA_CONTENT+BETA_CONTENT+CM_OK"))),
        "codemode must replay calls 1 & 2 from journal without re-running: {f3:?}"
    );

    // Assert Chat 4 (interrupted bash): marker written ONCE (never re-run), call ended Interrupted.
    assert_eq!(fs::read_to_string(&marker4).unwrap(), "started\n");
    let f4 = frames_for(chat4);
    assert!(
        f4.iter().any(|f| f["type"] == "item"
            && f["item"]["kind"] == "call"
            && f["item"]["tool"] == "bash"
            && f["item"]["end"] == "interrupted"),
        "chat4 must commit Interrupted without re-running bash: {f4:?}"
    );
    assert!(
        f4.iter()
            .any(|f| f["type"] == "item" && f["item"]["text"] == "Chat 4 recovered from interrupt."),
        "chat4 recovery answer missing: {f4:?}"
    );

    // Apply protocol-2 stream frames (`item`, `text`, `answer`) into a client item map, just like
    // a real protocol-2 client renders a conversation.
    let apply_frames = |items: &mut BTreeMap<String, Value>, frames: &[Value]| {
        for f in frames {
            match f["type"].as_str() {
                Some("item") => {
                    let id = f["id"].as_str().unwrap().to_owned();
                    items.insert(id, f["item"].clone());
                }
                Some("text") => {
                    let id = f["id"].as_str().unwrap();
                    let at = f["at"].as_u64().unwrap() as usize;
                    let delta = f["text"].as_str().unwrap();
                    if let Some(item) = items.get_mut(id)
                        && let Some(text) = item["text"].as_str().map(str::to_owned)
                    {
                        let mut updated = text[..at.min(text.len())].to_owned();
                        updated.push_str(delta);
                        item["text"] = Value::String(updated);
                    }
                }
                Some("answer") => {
                    let prefix = format!("{}.", f["answer"].as_u64().unwrap());
                    let keep = f["texts"].as_u64().unwrap() as usize;
                    items.retain(|id, _| {
                        id.strip_prefix(&prefix)
                            .and_then(|n| n.parse::<usize>().ok())
                            .is_none_or(|idx| idx < keep)
                    });
                }
                _ => {}
            }
        }
    };

    // Assert Chat 5 (mid-stream): rendered client state has ONLY the single final answer (no
    // duplicate partial text, even if the 1 s partial flush happened before SIGKILL).
    let f5 = frames_for(chat5);
    let mut rendered5 = BTreeMap::new();
    apply_frames(&mut rendered5, &f5);
    let f5_texts: Vec<&str> = rendered5
        .values()
        .filter(|item| item["kind"] == "text")
        .filter_map(|item| item["text"].as_str())
        .collect();
    assert_eq!(
        f5_texts,
        vec!["Full recovered answer."],
        "chat5 rendered text must contain only the recovered answer without duplicates: {f5:?}"
    );

    // Assert Chat 6 (F10 mid-text crash-to-fail guard): `Answer { texts: 0 }` BEFORE `Item::End`
    // clears any pre-SIGKILL unstored `"Orphan half"` from the client's rendered state.
    let f6 = frames_for(chat6);
    let answer_zero_idx = f6
        .iter()
        .position(|f| f["type"] == "answer" && f["texts"] == 0)
        .unwrap_or_else(|| panic!("F10 guard Answer(texts: 0) missing in chat6: {f6:?}"));
    let end_idx = f6
        .iter()
        .position(|f| f["type"] == "item" && f["item"]["kind"] == "end")
        .unwrap_or_else(|| panic!("End missing in chat6: {f6:?}"));
    assert!(
        answer_zero_idx < end_idx,
        "F10 Answer(texts: 0) must precede Item::End: {f6:?}"
    );
    assert_eq!(f6[end_idx]["item"]["end"], "signedOut");
    let gen6 = f6[answer_zero_idx]["answer"].as_u64().unwrap();
    let mut rendered6 = BTreeMap::new();
    rendered6.insert(
        format!("{gen6}.0"),
        json!({"kind": "text", "text": "Orphan half"}),
    );
    apply_frames(&mut rendered6, &f6);
    let f6_texts: Vec<&str> = rendered6
        .values()
        .filter(|item| item["kind"] == "text")
        .filter_map(|item| item["text"].as_str())
        .collect();
    assert!(
        f6_texts.is_empty(),
        "F10 guard must clear pre-SIGKILL orphan half-text from client state: {rendered6:?}"
    );

    c2.dump_fixture_if_requested("ATTNX_WRITE_PROTO2_SIGKILL_FIXTURE");
    assert!(server2.sigterm().success());
}

/// C22: Hanging 30 s HTTP MCP server does not delay socket or built-in tools; live `UpdateConfig`
/// swaps keys, catalog, ChatGPT, and name-keyed MCP servers without interrupting an active turn;
/// `Ping`/`Pong` runs on `Session` loop; `SIGTERM` shuts down cleanly (WAL truncated, MCP children
/// killed, socket removed, `.lock` kept).
#[test]
fn c22_hanging_mcp_live_config_sigterm_and_ping() {
    let folder = tempfile::tempdir().unwrap();
    let sock = folder.path().join("attnx.sock");
    let db = folder.path().join("profile.db");
    let sample_file = folder.path().join("hello.txt");
    fs::write(&sample_file, "hello from disk\n").unwrap();

    // Start a hanging HTTP MCP server that accepts and never responds.
    let (hang_url, _hang_rx) = start_hanging_http_mcp();
    let initial_mcp = json!({
        "hanging": {"type": "http", "url": hang_url},
    });

    // Prepare routed model service BEFORE spawning server so `OPENAI_BASE_URL` points to our local
    // mock (never hitting real OpenAI), while still booting with ZERO API keys.
    let (release_a_tx, release_a_rx) = channel::<()>();
    let service = Service::routed([
        (
            "BUILTIN_READ",
            vec![
                whole([called(
                    "r1",
                    "read",
                    json!({"path": sample_file.to_str().unwrap()}),
                )]),
                whole([said("Read succeeded fast.")]),
            ],
        ),
        (
            "SLOW_TURN_A",
            vec![slow_completed(
                said("Streaming "),
                release_a_rx,
                said("finished cleanly!"),
            )],
        ),
        (
            "USE_ALPHA",
            vec![
                whole([called("a1", "mcp__alpha__ping_alpha", json!({}))]),
                whole([said("Alpha worked.")]),
            ],
        ),
        (
            "USE_BETA_CRASH",
            vec![
                whole([called("b1", "mcp__beta__crash_now", json!({}))]),
                whole([called("b2", "mcp__beta__beta_v1_tool", json!({}))]),
                whole([called("b3", "mcp__beta__beta_v2_tool", json!({}))]),
                whole([said("Beta refreshed.")]),
            ],
        ),
    ]);

    // Boot with ZERO API keys and the hanging MCP server.
    let mut server = ProfileServer::spawn(
        &folder,
        sock.clone(),
        db.clone(),
        [
            ("OPENAI_BASE_URL", service.url.clone()),
            ("ATTNX_MCP_SERVERS", initial_mcp.to_string()),
        ],
    );

    let mut client = server.connect();
    let (ready, _) = client.hello_and_subscribe();
    assert_eq!(ready["protocol"], VERSION);
    // Server boots cleanly with 0 API keys (still offering the catalog model list).
    assert!(
        ready["models"].is_array(),
        "boot with 0 API keys should succeed and send Ready: {ready}"
    );
    client.send(json!({"type": "ping", "id": "boot-ping"}));
    client.until(|m| m["type"] == "pong" && m["id"] == "boot-ping");

    // Inject OpenAI key live via UpdateConfig (still while `hanging` MCP is stalled) and run
    // built-in `read` tool immediately — reaching this line proves the hanging MCP never blocked
    // the socket or built-in tools.
    client.send(json!({
        "type": "updateConfig",
        "auth": {
            "openaiApiKey": "key-live-1",
        }
    }));
    let updated = client
        .until(|m| m["type"] == "configUpdated")
        .pop()
        .unwrap();
    assert!(
        !updated["models"].as_array().unwrap().is_empty(),
        "live key should populate models: {updated}"
    );

    let setup_all = json!({
        "cwd": folder.path(),
        "model": {"provider": "openai", "model": "one"},
        "instructions": "Be brief.",
        "freeTools": ["*"],
    });
    let chat_fast = client.create_root("cr-fast", setup_all.clone(), None, None);
    client.follow(chat_fast, None, None);
    client.submit(chat_fast, "m-fast", "BUILTIN_READ");
    let fast_end = client
        .until(|m| {
            m["type"] == "stream"
                && m["subject"] == json!({"conversation": chat_fast})
                && m["frame"]["type"] == "item"
                && m["frame"]["item"]["kind"] == "end"
        })
        .pop()
        .unwrap();
    assert_eq!(fast_end["frame"]["item"]["end"], "answered", "{fast_end}");
    let (_, first_headers) = service.heads.recv().unwrap();
    assert_eq!(first_headers["authorization"], "Bearer key-live-1");
    let _ = service.heads.recv().unwrap(); // second request for BUILTIN_READ answer

    // Start an active turn on Chat A that pauses mid-stream.
    let chat_a = client.create_root("cr-a", setup_all.clone(), None, None);
    client.follow(chat_a, None, None);
    client.submit(chat_a, "m-a", "SLOW_TURN_A");
    let (_, slow_headers) = service.heads.recv().unwrap();
    assert_eq!(slow_headers["authorization"], "Bearer key-live-1");
    client.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": chat_a})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "text"
    });

    // While Chat A is mid-stream, push live UpdateConfig with:
    // 1. New API key (`key-live-2`)
    // 2. Custom catalog JSON containing `"live-custom-model"`
    // 3. MCP servers replacing `hanging` with `alpha`
    let alpha = TestHttpMcp::start("alpha", &["ping_alpha"], "pong-from-alpha");
    let mut custom_catalog = serde_json::to_value(attnx_models::Catalog::shipped()).unwrap();
    let sample_fact = custom_catalog["openai"]["facts"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    let mut custom_fact = sample_fact;
    custom_fact["name"] = json!("Live Custom");
    custom_catalog["openai"]["facts"]["live-custom-model"] = custom_fact;
    if let Some(ids) = custom_catalog["openai"]
        .get_mut("ids")
        .and_then(|v| v.as_array_mut())
    {
        ids.push(json!("live-custom-model"));
    }
    client.send(json!({
        "type": "updateConfig",
        "auth": {
            "openaiApiKey": "key-live-2",
            "reloadChatgpt": true,
        },
        "catalog": custom_catalog,
        "mcp": {
            "servers": {
                "alpha": {"type": "http", "url": alpha.url},
            }
        }
    }));
    let cfg_msg = client
        .until(|m| m["type"] == "configUpdated")
        .pop()
        .unwrap();
    assert!(
        cfg_msg["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == "live-custom-model"),
        "custom catalog must apply live: {cfg_msg}"
    );
    client.until(|m| m["type"] == "mcpReady" && m["server"] == "alpha");
    assert_eq!(alpha.init_count(), 1);

    // Release Chat A's mid-stream response — it must finish completely uninterrupted.
    release_a_tx.send(()).unwrap();
    let a_msgs = client.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": chat_a})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "end"
    });
    assert_eq!(
        a_msgs.last().unwrap()["frame"]["item"]["end"],
        "answered",
        "active turn must finish uninterrupted across live UpdateConfig: {a_msgs:?}"
    );

    // Start Chat B: verify it uses `key-live-2` AND calls `mcp__alpha__ping_alpha`.
    let chat_b = client.create_root("cr-b", setup_all.clone(), None, None);
    client.follow(chat_b, None, None);
    client.submit(chat_b, "m-b", "USE_ALPHA");
    let (_, b_headers) = service.heads.recv().unwrap();
    assert_eq!(
        b_headers["authorization"], "Bearer key-live-2",
        "new turn must pick up live API key"
    );
    client.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": chat_b})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "end"
    });
    let _ = service.heads.recv().unwrap();
    assert_eq!(alpha.tool_calls.lock().unwrap().len(), 1);

    // Now push a second UpdateConfig keeping `alpha` unchanged and adding stdio `beta`:
    // `alpha` MUST NOT be restarted (init_count stays 1).
    client.send(json!({
        "type": "updateConfig",
        "mcp": {
            "servers": {
                "alpha": {"type": "http", "url": alpha.url},
                "beta": {
                    "command": "bash",
                    "args": ["-c", DYNAMIC_STDIO_MCP],
                    "env": {"FOLDER": folder.path()},
                }
            }
        }
    }));
    client.until(|m| m["type"] == "configUpdated");
    let beta_ready = client
        .until(|m| m["type"] == "mcpReady" && m["server"] == "beta")
        .pop()
        .unwrap();
    assert_eq!(
        alpha.init_count(),
        1,
        "unchanged MCP server `alpha` must not be restarted on UpdateConfig"
    );
    assert!(
        beta_ready["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t == "mcp__beta__beta_v1_tool"),
        "beta initial tools: {beta_ready}"
    );

    // Test MCP reconnect refreshing tools & instructions: create `$FOLDER/v2` marker, then call
    // `crash_now` so beta exits, reconnects on next call, and refreshes tools/instructions to v2.
    fs::write(folder.path().join("v2"), "1").unwrap();
    let chat_c = client.create_root("cr-c", setup_all, None, None);
    client.follow(chat_c, None, None);
    client.submit(chat_c, "m-c", "USE_BETA_CRASH");
    let c_msgs = client.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": chat_c})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "end"
    });
    assert!(
        c_msgs.iter().any(|m| m["type"] == "mcpReady"
            && m["server"] == "beta"
            && m["tools"]
                .as_array()
                .is_some_and(|t| t.iter().any(|n| n == "mcp__beta__beta_v2_tool"))),
        "MCP reconnect must refresh tools and emit McpReady: {c_msgs:?}"
    );
    // Drain service requests to confirm v2 instructions reached the model on reconnect.
    let mut saw_v2_instructions = false;
    while let Ok(req) = service.requests.try_recv() {
        if req.to_string().contains("BETA_V2_INSTRUCTIONS") {
            saw_v2_instructions = true;
        }
    }
    assert!(
        saw_v2_instructions,
        "reconnected MCP server must refresh instructions on Host"
    );

    // Verify Ping/Pong right before shutdown.
    client.send(json!({"type": "ping", "id": "pre-term"}));
    client.until(|m| m["type"] == "pong" && m["id"] == "pre-term");

    // Read the latest live PID of `beta` MCP child before SIGTERM.
    let pids_text = fs::read_to_string(folder.path().join("mcp_pids")).unwrap();
    let last_beta_pid: i32 = pids_text.lines().last().unwrap().trim().parse().unwrap();
    assert!(
        test_kill_process(Pid::from_raw(last_beta_pid).unwrap()).is_ok(),
        "beta MCP child should be alive before SIGTERM"
    );

    // Send SIGTERM and verify clean shutdown invariants.
    drop(client);
    let status = server.sigterm();
    assert!(status.success(), "SIGTERM must exit 0, got {status}");
    assert!(
        !sock.exists(),
        "SIGTERM must remove Unix socket file {}",
        sock.display()
    );
    let lock_path = {
        let mut os = db.as_os_str().to_os_string();
        os.push(".lock");
        PathBuf::from(os)
    };
    assert!(
        lock_path.exists(),
        "SIGTERM must NEVER unlink {}",
        lock_path.display()
    );
    let wal_path = {
        let mut os = db.as_os_str().to_os_string();
        os.push("-wal");
        PathBuf::from(os)
    };
    if wal_path.exists() {
        let wal_len = fs::metadata(&wal_path).unwrap().len();
        assert_eq!(
            wal_len, 0,
            "WAL file must be truncated to 0 bytes on clean SIGTERM, got {wal_len}"
        );
    }
    assert!(
        test_kill_process(Pid::from_raw(last_beta_pid).unwrap()).is_err(),
        "SIGTERM must stop MCP child process {last_beta_pid}"
    );
}

/// C23: Pruning over the Unix socket (`deleted` + `deferred` + fork cascade + empty-list retry)
/// and real protocol-2 NDJSON fixture export for `attn`.
#[test]
fn c23_prune_over_unix_socket() {
    let folder = tempfile::tempdir().unwrap();
    let sock = folder.path().join("attnx.sock");
    let db = folder.path().join("profile.db");

    let (release_d_tx, release_d_rx) = channel::<()>();
    let service = Service::routed([
        ("ROOT_A_TURN", vec![whole([said("Answer A.")])]),
        ("ROOT_B_TURN", vec![whole([said("Answer B on fork.")])]),
        ("ROOT_C_TURN", vec![whole([said("Answer C leaf.")])]),
        (
            "ROOT_D_BUSY",
            vec![slow_completed(
                said("Busy D "),
                release_d_rx,
                said("done D."),
            )],
        ),
    ]);

    let mut server = ProfileServer::spawn(
        &folder,
        sock.clone(),
        db.clone(),
        [
            ("OPENAI_API_KEY", "test-key".into()),
            ("OPENAI_BASE_URL", service.url.clone()),
        ],
    );
    let mut client = server.connect();
    client.hello_and_subscribe();

    let setup = json!({
        "cwd": folder.path(),
        "model": {"provider": "openai", "model": "one"},
        "instructions": "Be brief.",
        "freeTools": ["*"],
    });

    // Create Root A, complete a turn, then fork Root B from A, and create leaf Root C.
    let root_a = client.create_root("cr-a", setup.clone(), Some(json!({"session": "s-a"})), None);
    client.follow(root_a, None, None);
    client.submit(root_a, "m-a", "ROOT_A_TURN");
    client.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": root_a})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "end"
    });
    let after_a = client.positions[&root_a].clone();

    let root_b = client.create_root(
        "cr-b",
        setup.clone(),
        Some(json!({"session": "s-b"})),
        Some(json!({"from": root_a, "after": after_a})),
    );
    let root_c = client.create_root("cr-c", setup.clone(), Some(json!({"session": "s-c"})), None);
    client.follow(root_c, None, None);
    client.submit(root_c, "m-c", "ROOT_C_TURN");
    client.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": root_c})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "end"
    });

    // Prune [A, C]: C is an idle leaf -> deleted; A has live fork B -> deferred.
    client.send(json!({"type": "prune", "conversations": [root_a, root_c]}));
    let pruned1 = client.until(|m| m["type"] == "pruned").pop().unwrap();
    assert_eq!(pruned1["deleted"], json!([root_c]), "{pruned1}");
    assert_eq!(pruned1["deferred"], json!([root_a]), "{pruned1}");

    // Registry broadcasts removal of C while keeping A and B.
    client.until(|m| {
        m["type"] == "registry"
            && m["removed"]
                .as_array()
                .is_some_and(|r| r.contains(&json!({"conversation": root_c})))
    });
    assert!(client.work_of(&json!({"conversation": root_c})).is_none());
    assert!(client.work_of(&json!({"conversation": root_a})).is_some());
    assert!(client.work_of(&json!({"conversation": root_b})).is_some());

    // Fork B still works normally even after A was marked prunable.
    client.follow(root_b, None, None);
    client.submit(root_b, "m-b", "ROOT_B_TURN");
    client.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": root_b})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "end"
    });

    // Prune [B]: deletes BOTH B and cascaded ancestor A.
    client.send(json!({"type": "prune", "conversations": [root_b]}));
    let pruned2 = client.until(|m| m["type"] == "pruned").pop().unwrap();
    let mut deleted2: Vec<u64> = pruned2["deleted"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_u64().unwrap())
        .collect();
    deleted2.sort();
    let mut expected2 = vec![root_a, root_b];
    expected2.sort();
    assert_eq!(deleted2, expected2, "{pruned2}");
    assert_eq!(pruned2["deferred"], json!([]), "{pruned2}");

    // Empty-list retry test: create Root D, start an active turn, prune [D] -> deferred (busy),
    // finish D's turn, then prune [] -> deletes D.
    let root_d = client.create_root("cr-d", setup, Some(json!({"session": "s-d"})), None);
    client.follow(root_d, None, None);
    client.submit(root_d, "m-d", "ROOT_D_BUSY");
    client.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": root_d})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "text"
    });
    client.send(json!({"type": "prune", "conversations": [root_d]}));
    let pruned3 = client.until(|m| m["type"] == "pruned").pop().unwrap();
    assert_eq!(pruned3["deleted"], json!([]), "{pruned3}");
    assert_eq!(pruned3["deferred"], json!([root_d]), "{pruned3}");

    release_d_tx.send(()).unwrap();
    client.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": root_d})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "end"
    });
    client.send(json!({"type": "prune", "conversations": []}));
    let pruned4 = client.until(|m| m["type"] == "pruned").pop().unwrap();
    assert_eq!(pruned4["deleted"], json!([root_d]), "{pruned4}");
    assert_eq!(pruned4["deferred"], json!([]), "{pruned4}");

    client.dump_fixture_if_requested("ATTNX_WRITE_PROTO2_PROFILE_FIXTURE");
    drop(client);
    assert!(server.sigterm().success());
}

/// Distinct exit codes for corrupt DB (10) and newer schema (11, read-only), plus `.lock`
/// protecting a live server's Unix socket from a duplicate starter.
#[test]
fn error_exit_codes_and_lock_protects_live_socket() {
    let folder = tempfile::tempdir().unwrap();

    // 1. Corrupt database -> EXIT_DATABASE_CORRUPT (10), no socket created.
    let corrupt_db = folder.path().join("corrupt.db");
    let corrupt_sock = folder.path().join("corrupt.sock");
    fs::write(&corrupt_db, b"definitely not a sqlite database").unwrap();
    let out = ProfileServer::command(&folder, &corrupt_sock, &corrupt_db, [])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(i32::from(EXIT_DATABASE_CORRUPT)),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("database corrupt"),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!corrupt_sock.exists());

    // 2. Newer schema -> EXIT_NEWER_SCHEMA (11), no socket created, DB bytes untouched.
    let newer_db = folder.path().join("newer.db");
    let newer_sock = folder.path().join("newer.sock");
    {
        let conn = rusqlite::Connection::open(&newer_db).unwrap();
        conn.execute_batch(
            "CREATE TABLE session (id INTEGER PRIMARY KEY CHECK (id = 1), schema INTEGER NOT NULL, initialized INTEGER NOT NULL, next_id INTEGER NOT NULL, last_seq INTEGER NOT NULL);\
             INSERT INTO session (id, schema, initialized, next_id, last_seq) VALUES (1, 999, 1, 2, 0);",
        )
        .unwrap();
    }
    let bytes_before = fs::read(&newer_db).unwrap();
    let out = ProfileServer::command(&folder, &newer_sock, &newer_db, [])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(i32::from(EXIT_NEWER_SCHEMA)),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("newer schema"),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!newer_sock.exists());
    assert_eq!(
        fs::read(&newer_db).unwrap(),
        bytes_before,
        "newer-schema DB must not be modified on refusal"
    );

    // 3. Second starter while first holds `.lock` fails WITHOUT removing live socket.
    let live_db = folder.path().join("live.db");
    let live_sock = folder.path().join("live.sock");
    let mut server1 = ProfileServer::spawn(&folder, live_sock.clone(), live_db.clone(), []);
    let mut c1 = server1.connect();
    c1.hello_and_subscribe();

    let second = ProfileServer::command(&folder, &live_sock, &live_db, [])
        .output()
        .unwrap();
    assert!(
        !second.status.success(),
        "second server on same DB must fail due to .lock"
    );
    assert!(
        live_sock.exists(),
        "failed second starter must not unlink live server's socket"
    );
    // A brand-new connection to the live socket still works.
    let mut c2 = SocketClient::new(UnixStream::connect(&live_sock).unwrap());
    c2.send(json!({"type": "hello", "protocol": VERSION}));
    c2.until(|m| m["type"] == "ready");
    c2.send(json!({"type": "ping", "id": "still-alive"}));
    c2.until(|m| m["type"] == "pong" && m["id"] == "still-alive");

    drop(c1);
    drop(c2);
    assert!(server1.sigterm().success());
}

/// HTTP MCP server that fails its first `fail_inits` `initialize` attempts with HTTP 500, and can
/// optionally block `tools/call` on a channel until released (to test graceful drain).
fn start_controlled_http_mcp(
    name: &'static str,
    tool_name: &'static str,
    answer_text: &'static str,
    fail_inits: usize,
    call_started: Option<std::sync::mpsc::Sender<()>>,
    release_call: Option<Receiver<()>>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let init_attempts = Arc::new(AtomicUsize::new(0));
    let call_started = Arc::new(Mutex::new(call_started));
    let release_call = Arc::new(Mutex::new(release_call));
    thread::spawn(move || {
        while let Ok((mut stream, _)) = listener.accept() {
            let init_attempts = init_attempts.clone();
            let call_started = call_started.clone();
            let release_call = release_call.clone();
            thread::spawn(move || {
                let (_, asked) = request(&mut stream);
                let method = asked["method"].as_str().unwrap_or("");
                let result = match method {
                    "server/discover" => json!({"result": {
                        "resultType": "complete",
                        "supportedVersions": ["2025-11-25"],
                        "capabilities": {"tools": {}},
                        "ttlMs": 0,
                        "cacheScope": "public",
                    }}),
                    "initialize" => {
                        let attempt = init_attempts.fetch_add(1, Ordering::SeqCst);
                        if attempt < fail_inits {
                            let failed =
                                "HTTP/1.1 500 \r\nconnection: close\r\ncontent-length: 0\r\n\r\n";
                            let _ = stream.write_all(failed.as_bytes());
                            return;
                        }
                        json!({"result": {
                            "protocolVersion": asked["params"]["protocolVersion"],
                            "capabilities": {"tools": {}},
                            "serverInfo": {"name": name, "version": "1"},
                        }})
                    }
                    "tools/list" => json!({"result": {"tools": [
                        {"name": tool_name, "description": name, "inputSchema": {"type": "object"}},
                    ]}}),
                    "tools/call" => {
                        if let Some(tx) = call_started.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                        if let Some(rx) = release_call.lock().unwrap().take() {
                            let _ = rx.recv();
                        }
                        json!({"result": {"content": [{"type": "text", "text": answer_text}]}})
                    }
                    m if m.starts_with("notifications/") => {
                        let accepted =
                            "HTTP/1.1 202 \r\nconnection: close\r\ncontent-length: 0\r\n\r\n";
                        let _ = stream.write_all(accepted.as_bytes());
                        return;
                    }
                    _ => json!({"error": {"code": -32601, "message": "no such method"}}),
                };
                let mut body = json!({"jsonrpc": "2.0", "id": asked["id"]});
                body.as_object_mut()
                    .unwrap()
                    .extend(result.as_object().unwrap().clone());
                let body = body.to_string();
                let resp = format!(
                    "HTTP/1.1 200 \r\nconnection: close\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
            });
        }
    });
    url
}

/// - An MCP server whose first connect fails is retried when the same settings are re-applied
///   via `UpdateConfig` OR when a client sends `Hello`.
/// - Replacing a live MCP server via `UpdateConfig` lets any in-flight tool call finish on the
///   old server without cutting off the active turn, while new calls go to the new server.
#[test]
fn c22_mcp_retry_failed_and_graceful_drain_on_update_config() {
    let folder = tempfile::tempdir().unwrap();
    let sock = folder.path().join("attnx.sock");
    let db = folder.path().join("profile.db");

    // Flaky server for UpdateConfig retry (fails 1st init, succeeds on 2nd).
    let flaky_cfg_url = start_controlled_http_mcp("flaky_cfg", "ping_cfg", "ok", 1, None, None);
    // Flaky server for Hello retry (fails 1st init, succeeds on 2nd).
    let flaky_hello_url =
        start_controlled_http_mcp("flaky_hello", "ping_hello", "ok", 1, None, None);

    // Slow v1 MCP server + fast v2 replacement server.
    let (v1_started_tx, v1_started_rx) = channel();
    let (v1_release_tx, v1_release_rx) = channel();
    let v1_url = start_controlled_http_mcp(
        "swap_v1",
        "slow_op",
        "V1_FINISHED_CLEANLY",
        0,
        Some(v1_started_tx),
        Some(v1_release_rx),
    );
    let v2_url = start_controlled_http_mcp("swap_v2", "fast_op", "V2_ANSWER", 0, None, None);

    let service = Service::routed([
        (
            "RUN_SLOW_V1",
            vec![
                whole([called("s1", "mcp__swap__slow_op", json!({}))]),
                whole([said("V1 turn survived swap.")]),
            ],
        ),
        (
            "RUN_FAST_V2",
            vec![
                whole([called("s2", "mcp__swap__fast_op", json!({}))]),
                whole([said("V2 turn used new server.")]),
            ],
        ),
    ]);

    let mut server = ProfileServer::spawn(
        &folder,
        sock.clone(),
        db.clone(),
        [
            ("OPENAI_API_KEY", "test-key".into()),
            ("OPENAI_BASE_URL", service.url.clone()),
        ],
    );
    let mut c1 = server.connect();
    c1.hello_and_subscribe();

    // Apply `flaky_cfg` -> fails with Problem; re-applying the EXACT SAME config retries and
    // succeeds with McpReady.
    let cfg1 = json!({
        "flaky_cfg": {"type": "http", "url": flaky_cfg_url},
    });
    c1.send(json!({"type": "updateConfig", "mcp": {"servers": cfg1}}));
    c1.until(|m| m["type"] == "configUpdated");
    c1.until(|m| m["type"] == "problem" && m["server"] == "flaky_cfg");

    c1.send(json!({"type": "updateConfig", "mcp": {"servers": cfg1}}));
    c1.until(|m| m["type"] == "configUpdated");
    c1.until(|m| m["type"] == "mcpReady" && m["server"] == "flaky_cfg");

    // Add `flaky_hello` -> fails with Problem; a second client sending `Hello` retries it.
    let cfg2 = json!({
        "flaky_cfg": {"type": "http", "url": flaky_cfg_url},
        "flaky_hello": {"type": "http", "url": flaky_hello_url},
        "swap": {"type": "http", "url": v1_url},
    });
    c1.send(json!({"type": "updateConfig", "mcp": {"servers": cfg2}}));
    c1.until(|m| m["type"] == "configUpdated");
    let mut saw_hello_problem = false;
    let mut saw_swap_ready = false;
    while !saw_hello_problem || !saw_swap_ready {
        let m = c1.next_msg();
        if m["type"] == "problem" && m["server"] == "flaky_hello" {
            saw_hello_problem = true;
        }
        if m["type"] == "mcpReady" && m["server"] == "swap" {
            saw_swap_ready = true;
        }
    }

    let mut c2 = SocketClient::new(UnixStream::connect(&sock).unwrap());
    c2.send(json!({"type": "hello", "protocol": VERSION}));
    c2.until(|m| m["type"] == "ready");
    c1.until(|m| m["type"] == "mcpReady" && m["server"] == "flaky_hello");
    drop(c2);

    // Start a turn calling `mcp__swap__slow_op` on v1, wait until v1 is actively running the
    // tool call, then replace `swap` with v2 via UpdateConfig.
    let setup = json!({
        "cwd": folder.path(),
        "model": {"provider": "openai", "model": "one"},
        "instructions": "Be brief.",
        "freeTools": ["*"],
    });
    let chat1 = c1.create_root("cr-swap-1", setup.clone(), None, None);
    c1.follow(chat1, None, None);
    c1.submit(chat1, "m-swap-1", "RUN_SLOW_V1");
    v1_started_rx.recv().unwrap();

    // Swap `swap` to v2 while v1's tool call is STILL in flight.
    let cfg3 = json!({
        "swap": {"type": "http", "url": v2_url},
    });
    c1.send(json!({"type": "updateConfig", "mcp": {"servers": cfg3}}));
    c1.until(|m| m["type"] == "configUpdated");
    let swap_v2_ready = c1
        .until(|m| m["type"] == "mcpReady" && m["server"] == "swap")
        .pop()
        .unwrap();
    assert!(
        swap_v2_ready["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t == "mcp__swap__fast_op"),
        "expected v2 tool in McpReady: {swap_v2_ready}"
    );

    // Now release v1's in-flight tool call — it must finish cleanly with `V1_FINISHED_CLEANLY`
    // (NOT cut off by the live config swap).
    v1_release_tx.send(()).unwrap();
    let msgs1 = c1.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": chat1})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "end"
    });
    assert!(
        msgs1.iter().any(|m| m["type"] == "stream"
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "call"
            && m["frame"]["item"]["end"] == "done"
            && m["frame"]["item"]["text"] == "V1_FINISHED_CLEANLY"),
        "in-flight tool call must finish cleanly across live MCP swap: {msgs1:?}"
    );

    // A new chat uses the replaced v2 server.
    let chat2 = c1.create_root("cr-swap-2", setup, None, None);
    c1.follow(chat2, None, None);
    c1.submit(chat2, "m-swap-2", "RUN_FAST_V2");
    let msgs2 = c1.until(|m| {
        m["type"] == "stream"
            && m["subject"] == json!({"conversation": chat2})
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "end"
    });
    assert!(
        msgs2.iter().any(|m| m["type"] == "stream"
            && m["frame"]["type"] == "item"
            && m["frame"]["item"]["kind"] == "call"
            && m["frame"]["item"]["end"] == "done"
            && m["frame"]["item"]["text"] == "V2_ANSWER"),
        "new calls after swap must route to v2 server: {msgs2:?}"
    );

    drop(c1);
    assert!(server.sigterm().success());
}

/// attn's MCP server, with a tool for every chat and one that is withheld.
fn start_attn() -> TestHttpMcp {
    TestHttpMcp::start("attn", &["look", "say"], "attn-ok")
}

fn attn_servers(attn: &TestHttpMcp, withheld: &[&str]) -> Value {
    json!({"servers": {"attn": {"url": attn.url, "attn": true, "withheld": withheld}}})
}

/// The tools of attn's MCP server that a request offers to the model.
fn offered(request: &Value) -> Vec<&str> {
    let tools = request["tools"].as_array().unwrap().iter();
    let names = tools.map(|tool| tool["name"].as_str().unwrap());
    names.filter(|name| name.starts_with("mcp__")).collect()
}

/// What the model hears of its call with this ID.
fn result_of(requests: &[Value], call: &str) -> String {
    let items = requests
        .iter()
        .flat_map(|request| request["input"].as_array().unwrap());
    let mut results = items.filter(|item| item["type"] == "function_call_output");
    let result = results.find(|item| item["call_id"] == call);
    let result = result.unwrap_or_else(|| panic!("no result of {call} in {requests:?}"));
    result["output"].to_string()
}

/// What code mode has of attn's MCP server, and what a call of the withheld tool brings there.
const SEEN_BY_CODE: &str = r#"
    const names = Object.keys(tools).filter((name) => name.startsWith("mcp__"));
    let said;
    try { said = await tools.mcp__attn__say({}); } catch (error) { said = "refused"; }
    return names.join(" ") + " | " + typeof tools.McpAttnSay + " | " + said;
"#;

#[test]
fn only_a_conversation_whose_setup_names_a_withheld_tool_has_it() {
    let folder = tempfile::tempdir().unwrap();
    let attn = start_attn();
    let probe = |id: &str| {
        whole([
            called(&format!("{id}-say"), "mcp__attn__say", json!({"by": id})),
            called(&format!("{id}-look"), "mcp__attn__look", json!({"by": id})),
            called(
                &format!("{id}-code"),
                "codemode",
                json!({"code": SEEN_BY_CODE}),
            ),
        ])
    };
    let spawn = |id: &str, more: Value| {
        let mut arguments = json!({"action": "spawn", "name": id});
        let more = more.as_object().unwrap().clone();
        arguments.as_object_mut().unwrap().extend(more);
        called(id, "agent", arguments)
    };
    let hand_on = json!({"action": "update", "name": "fresh", "tools": ["mcp__attn__say"]});
    let (release, released) = channel();
    let service = Service::routed([
        ("ORDINARY", vec![probe("ordinary"), whole([said("Done.")])]),
        (
            "BOT_CHAT",
            vec![
                whole([said("Hello.")]),
                whole([
                    spawn("fresh", json!({"task": "FRESH_AGENT"})),
                    spawn("forked", json!({"task": "FORKED_AGENT", "context": "fork"})),
                    spawn("given", json!({"task": "x", "tools": ["mcp__attn__say"]})),
                    called("list", "agent", json!({"action": "list"})),
                ]),
                whole([
                    called("updated", "agent", hand_on),
                    called("bot-say", "mcp__attn__say", json!({"by": "bot"})),
                    called("bot-look", "mcp__attn__look", json!({"by": "bot"})),
                    called("bot-code", "codemode", json!({"code": SEEN_BY_CODE})),
                ]),
                slow_completed(said("Do"), released, Vec::new()),
            ],
        ),
        ("FRESH_AGENT", vec![probe("fresh"), whole([said("Done.")])]),
        (
            "FORKED_AGENT",
            vec![probe("forked"), whole([said("Done.")])],
        ),
    ]);
    let mut server = ProfileServer::spawn(
        &folder,
        folder.path().join("attnx.sock"),
        folder.path().join("profile.db"),
        [
            ("OPENAI_API_KEY", "test-key".into()),
            ("OPENAI_BASE_URL", service.url.clone()),
        ],
    );
    let mut client = server.connect();
    client.hello_and_subscribe();
    client.send(json!({"type": "updateConfig", "mcp": attn_servers(&attn, &["say"])}));
    client.until(|m| m["type"] == "mcpReady");

    let setup = json!({
        "cwd": folder.path(),
        "model": {"provider": "openai", "model": "gpt-6-luna"},
        "freeTools": ["*"],
    });
    let mut bot_setup = setup.clone();
    bot_setup["extraTools"] = json!(["mcp__attn__say"]);
    let ordinary = client.create_root("ordinary", setup, None, None);
    let bot = client.create_root("bot", bot_setup, None, None);
    client.follow(bot, None, None);
    client.submit(bot, "hello", "BOT_CHAT");
    client.until(|m| m["frame"]["item"]["kind"] == "end");
    service.requests.recv().unwrap();

    client.submit(bot, "go", "Go on.");
    client.submit(ordinary, "go", "ORDINARY");
    let mut bound = 0;
    while bound < 2 {
        let message = client.next_msg();
        for work in message["changed"].as_array().into_iter().flatten() {
            if work["phase"] == "binding" {
                client.send(json!({
                    "type": "bind",
                    "conversation": work["subject"]["conversation"],
                    "request": work["bindRequest"],
                    "session": work["title"],
                }));
                bound += 1;
            }
        }
    }
    // The run of the bot's chat goes on until all others have ended.
    let requests: Vec<Value> = (0..9).map(|_| service.requests.recv().unwrap()).collect();
    release.send(()).unwrap();

    for id in ["ordinary", "bot", "fresh", "forked"] {
        // The last request of each conversation holds the results of its probe.
        let has_probe = |request: &&Value| {
            let mut items = request["input"].as_array().unwrap().iter();
            items.any(|item| item["call_id"] == format!("{id}-code"))
        };
        let own: Vec<Value> = requests.iter().filter(has_probe).cloned().collect();
        let [last] = own.as_slice() else {
            panic!("not one request with the results of {id}: {own:?}");
        };
        let say = result_of(&own, &format!("{id}-say"));
        let code = result_of(&own, &format!("{id}-code"));
        assert!(result_of(&own, &format!("{id}-look")).contains("attn-ok"));
        if id == "bot" {
            assert_eq!(offered(last), ["mcp__attn__look", "mcp__attn__say"]);
            assert!(say.contains("attn-ok"), "{say}");
            assert!(
                code.contains("mcp__attn__look mcp__attn__say | function | attn-ok"),
                "{code}"
            );
        } else {
            assert_eq!(offered(last), ["mcp__attn__look"], "{id}");
            assert!(
                say.contains("There is no tool mcp__attn__say."),
                "{id}: {say}"
            );
            assert!(
                code.contains("\"mcp__attn__look | undefined | refused\""),
                "{id}: {code}"
            );
        }
    }
    for call in ["given", "updated"] {
        let refused = result_of(&requests, call);
        let (why, grantable) = refused.split_once("Choose from: ").unwrap();
        assert!(why.contains("is not available to grant"), "{refused}");
        assert!(!grantable.contains("mcp__attn__say"), "{refused}");
    }
    assert!(!result_of(&requests, "list").contains("mcp__attn__say"));

    let calls = attn.tool_calls.lock().unwrap();
    let mut said: Vec<&Value> = calls
        .iter()
        .filter(|(tool, _)| tool == "say")
        .map(|(_, arguments)| arguments)
        .collect();
    said.sort_by_key(|arguments| arguments.to_string());
    assert_eq!(said, [&json!({"by": "bot"}), &json!({})]);
    client.dump_fixture_if_requested("ATTNX_WITHHELD_FIXTURE");
}

/// What the next answer in the chat could use of attn's MCP server.
fn offered_next(
    client: &mut SocketClient,
    service: &Service,
    chat: u64,
    request: &str,
) -> Vec<String> {
    client.submit(chat, request, "Hello?");
    // The last position comes before the chat is idle.
    client
        .until(|m| m["subject"] == json!({"conversation": chat}) && m["frame"]["working"] == false);
    let asked = service.requests.recv().unwrap();
    offered(&asked).into_iter().map(Into::into).collect()
}

#[test]
fn the_choice_of_withheld_tools_changes_live_and_survives_a_restart() {
    let folder = tempfile::tempdir().unwrap();
    let attn = start_attn();
    let service = Service::routed([]);
    let envs = [
        ("OPENAI_API_KEY", "test-key".to_owned()),
        ("OPENAI_BASE_URL", service.url.clone()),
    ];
    let sock = folder.path().join("attnx.sock");
    let db = folder.path().join("profile.db");
    let setup = |extra: &[&str]| {
        json!({
            "cwd": folder.path(),
            "model": {"provider": "openai", "model": "one"},
            "extraTools": extra,
        })
    };
    let update = |client: &mut SocketClient, withheld: &[&str]| {
        client.send(json!({"type": "updateConfig", "mcp": attn_servers(&attn, withheld)}));
        client.until(|m| m["type"] == "mcpReady");
    };
    let all = ["mcp__attn__look", "mcp__attn__say"];
    let ordinary = ["mcp__attn__look"];

    let mut server = ProfileServer::spawn(&folder, sock.clone(), db.clone(), envs.clone());
    let mut client = server.connect();
    client.hello_and_subscribe();
    update(&mut client, &["say"]);
    let chat = client.create_root("chat", setup(&[]), None, None);
    client.follow(chat, None, None);
    assert_eq!(offered_next(&mut client, &service, chat, "1"), ordinary);
    let configure = |client: &mut SocketClient, request, extra| {
        let op = json!({"op": "configure", "setup": setup(extra)});
        client.work(json!({"conversation": chat}), request, op);
        let receipt = client.until(|m| m["type"] == "receipt" && m["request"] == request);
        assert_eq!(receipt.last().unwrap()["accepted"], true);
    };
    configure(&mut client, "give", &["mcp__attn__say"]);
    assert_eq!(offered_next(&mut client, &service, chat, "2"), all);
    configure(&mut client, "take", &[]);
    assert_eq!(offered_next(&mut client, &service, chat, "3"), ordinary);
    let after = client.positions[&chat].clone();
    client.follow(chat, Some(&after), Some(setup(&["mcp__attn__say"])));
    assert_eq!(offered_next(&mut client, &service, chat, "4"), all);
    client.dump_fixture_if_requested("ATTNX_WITHHELD_SETUP_FIXTURE");

    drop(client);
    assert!(server.sigterm().success());
    let mut server = ProfileServer::spawn(&folder, sock, db, envs);
    let mut client = server.connect();
    client.hello_and_subscribe();
    update(&mut client, &["say"]);
    client.follow(chat, None, None);
    assert_eq!(offered_next(&mut client, &service, chat, "5"), all);

    // A fork has what its own create command names, and not what the other conversation has.
    let after = client.positions[&chat].clone();
    let fork = Some(json!({"from": chat, "after": after}));
    let fork = client.create_root("fork", setup(&[]), None, fork);
    client.follow(fork, None, None);
    assert_eq!(offered_next(&mut client, &service, fork, "6"), ordinary);
    update(&mut client, &[]);
    assert_eq!(offered_next(&mut client, &service, fork, "7"), all);
    update(&mut client, &["say", "look"]);
    assert!(offered_next(&mut client, &service, fork, "8").is_empty());
    assert_eq!(
        offered_next(&mut client, &service, chat, "9"),
        ["mcp__attn__say"]
    );
}

#[test]
fn a_withheld_name_that_no_tool_of_the_server_has_is_a_problem() {
    let folder = tempfile::tempdir().unwrap();
    let attn = start_attn();
    let sock = folder.path().join("attnx.sock");
    let db = folder.path().join("profile.db");
    let mut server = ProfileServer::spawn(&folder, sock, db, []);
    let mut client = server.connect();
    client.hello_and_subscribe();
    let servers = attn_servers(&attn, &["say", "mcp__attn__say"]);
    client.send(json!({"type": "updateConfig", "mcp": servers}));
    let messages = client.until(|m| m["type"] == "mcpReady");
    let mut problems = messages.iter().filter(|m| m["type"] == "problem");
    let problem = problems.next().unwrap();
    assert_eq!(problem["server"], "attn");
    let why = problem["why"].as_str().unwrap();
    assert_eq!(
        why,
        "cannot withhold tool \"mcp__attn__say\" because the server does not offer it"
    );
    assert_eq!(problems.next(), None);
}
