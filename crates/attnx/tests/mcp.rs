//! The tools of MCP servers, as `attnx serve` gives them to a model.

mod client;
mod service;

use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{Receiver, channel};
use std::{fs, thread};

use client::{Client, is_call, is_idle};
use rustix::process::{Pid, test_kill_process};
use serde_json::{Value, json};
use service::{Service, called, request, said, whole};

/// One pixel.
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";

/// An MCP server as attn has it: each request gets its answer at once, and nothing is kept.
struct Notes {
    url: String,
    /// What it was asked, with the key that came along.
    heard: Receiver<(String, Value)>,
}

impl Notes {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let (hear, heard) = channel();
        thread::spawn(move || {
            while let Ok((mut stream, _)) = listener.accept() {
                let (headers, asked) = request(&mut stream);
                let key = headers.get("authorization").cloned().unwrap_or_default();
                let is_hanging = asked["params"]["name"] == "hang";
                if !is_hanging {
                    answer(&stream, &asked);
                }
                if hear.send((key, asked)).is_err() {
                    return;
                }
                if is_hanging {
                    thread::spawn(move || request(&mut stream));
                }
            }
        });
        Notes { url, heard }
    }

    fn servers(&self) -> Value {
        let headers = json!({"Authorization": "Bearer sesame"});
        json!({"notes": {"type": "http", "url": self.url, "headers": headers}})
    }

    fn hears(&self, method: &str) -> (String, Value) {
        let mut heard = self.heard.iter();
        heard.find(|(_, asked)| asked["method"] == method).unwrap()
    }
}

fn answer(mut stream: &TcpStream, asked: &Value) {
    let result = match asked["method"].as_str().unwrap() {
        // The official Go server says this while it keeps sessions.
        "server/discover" => json!({"result": {
            "resultType": "complete",
            "supportedVersions": ["2025-11-25"],
            "capabilities": {"tools": {}},
            "ttlMs": 0,
            "cacheScope": "public",
        }}),
        "initialize" => json!({"result": {
            "protocolVersion": asked["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "notes", "version": "1"},
            "instructions": "Notes are short.",
        }}),
        "tools/list" => json!({"result": {"tools": [
            {"name": "find.all", "description": "Finds notes", "inputSchema": {
                "type": "object",
                "properties": {"words": {"type": "array", "default": {"type": "array"}}},
            }},
            {"name": "count", "inputSchema": {"type": "object"}},
            {"name": "big_json", "inputSchema": {"type": "object"}},
            {"name": "struct_ok", "inputSchema": {"type": "object"}},
            {"name": "huge_text", "inputSchema": {"type": "object"}},
            {"name": "hang", "inputSchema": {"type": "object"}},
            {"name": "fail", "inputSchema": {"type": "object"}},
        ]}}),
        "tools/call" if asked["params"]["name"] == "fail" => {
            let failed = "HTTP/1.1 500 \r\nconnection: close\r\ncontent-length: 0\r\n\r\n";
            return stream.write_all(failed.as_bytes()).unwrap();
        }
        "tools/call" if asked["params"]["name"] == "count" => json!({"result": {
            "content": [], "structuredContent": {"notes": 2}, "isError": true,
        }}),
        "tools/call" if asked["params"]["name"] == "big_json" => {
            let items: Vec<String> = (0..2000)
                .map(|i| format!("item-{i:04}-payload-text-padding-value"))
                .collect();
            let payload = json!({"count": items.len(), "items": items}).to_string();
            assert!(payload.len() > 70_000);
            json!({"result": {"content": [{"type": "text", "text": payload}]}})
        }
        "tools/call" if asked["params"]["name"] == "struct_ok" => json!({"result": {
            "content": [], "structuredContent": {"ok": true, "n": 42},
        }}),
        "tools/call" if asked["params"]["name"] == "huge_text" => json!({"result": {
            "content": [{"type": "text", "text": "a".repeat(1_200_000)}],
        }}),
        "tools/call" => json!({"result": {"content": [
            {"type": "text", "text": "Two notes here"},
            {"type": "image", "mimeType": "image/png", "data": PNG},
            {"type": "text", "text": "Möre. ".repeat(10_000)},
        ]}}),
        method if method.starts_with("notifications/") => {
            let accepted = "HTTP/1.1 202 \r\nconnection: close\r\ncontent-length: 0\r\n\r\n";
            return stream.write_all(accepted.as_bytes()).unwrap();
        }
        _ => json!({"error": {"code": -32601, "message": "there is no such method"}}),
    };
    let mut body = json!({"jsonrpc": "2.0", "id": asked["id"]});
    body.as_object_mut()
        .unwrap()
        .extend(result.as_object().unwrap().clone());
    let body = body.to_string();
    let length = body.len();
    let head = format!(
        "HTTP/1.1 200 \r\nconnection: close\r\ncontent-type: application/json\r\ncontent-length: {length}\r\n\r\n"
    );
    stream.write_all((head + &body).as_bytes()).unwrap();
}

/// Lets the call run that asks next.
fn allow(client: &mut Client) {
    let asked = client.until(is_call("asking"));
    let call = asked.last().unwrap()["id"].clone();
    client.allow_main(&call);
}

fn done(client: &mut Client) -> Value {
    client.until(is_call("done")).pop().unwrap()["item"].take()
}

fn allow_until_done(client: &mut Client) -> Value {
    allow(client);
    done(client)
}

#[test]
fn a_model_uses_the_tools_of_a_server() {
    let folder = tempfile::tempdir().unwrap();
    let notes = Notes::new();
    let call = called("a", "mcp__notes__find_all", json!({"words": ["tea"]}));
    let count = called("b", "mcp__notes__count", json!({}));
    let service = Service::new([whole([call]), whole([count]), whole([said("Two.")])]);
    let mut client = Client::start_with(&folder, &service, &Value::Null, &notes.servers());
    client.wait_mcp_ready("notes");
    client.ask("r1", "Which notes are about tea?");
    let request = service.requests.recv().unwrap();
    let mut tools = request["tools"].as_array().unwrap().iter();
    let tool = tools.find(|tool| tool["name"] == "mcp__notes__find_all");
    assert_eq!(tool.unwrap()["description"], "Finds notes");
    // Without these two, OpenAI refuses the request.
    assert_eq!(
        tool.unwrap()["parameters"]["properties"]["words"],
        json!({"type": "array", "items": {}, "default": {"type": "array"}})
    );
    let mut tools = request["tools"].as_array().unwrap().iter();
    let bare = tools
        .find(|tool| tool["name"] == "mcp__notes__hang")
        .unwrap();
    assert_eq!(bare["parameters"]["properties"], json!({}));
    let setup = request["input"][0]["content"][0]["text"].as_str().unwrap();
    assert!(setup.contains("Notes are short."), "{setup}");

    let found = allow_until_done(&mut client);
    let text = found["text"].as_str().unwrap();
    assert!(text.starts_with("Two notes here"), "{found}");
    // 70,014 bytes came. A model gets 50 KB, which would end inside an ö.
    assert!(text.contains(" 18815 bytes are missing"), "{found}");
    assert_eq!(found["images"], 1);
    let (key, asked) = notes.hears("tools/call");
    assert_eq!(key, "Bearer sesame");
    assert_eq!(asked["params"]["name"], "find.all");
    assert_eq!(asked["params"]["arguments"], json!({"words": ["tea"]}));
    let request = service.requests.recv().unwrap().to_string();
    assert!(request.contains("Two notes here") && request.contains(PNG));

    let counted = allow_until_done(&mut client);
    assert_eq!(counted["text"], r#"{"notes":2}"#);
    assert_eq!(counted["end"], "failed");
}

#[test]
fn a_server_that_fails_at_a_call_keeps_its_session() {
    let folder = tempfile::tempdir().unwrap();
    let notes = Notes::new();
    let call = |id, tool: &str| whole([called(id, &format!("mcp__notes__{tool}"), json!({}))]);
    let service = Service::new([call("a", "fail"), call("b", "count"), whole([said("Two.")])]);
    let mut client = Client::start_with(&folder, &service, &Value::Null, &notes.servers());
    client.wait_mcp_ready("notes");
    client.ask("r1", "go");
    let failed = allow_until_done(&mut client);
    assert!(failed["text"].as_str().unwrap().contains("500"), "{failed}");
    assert_eq!(allow_until_done(&mut client)["text"], r#"{"notes":2}"#);
    client.until(is_idle);
    let heard = notes.heard.try_iter();
    let started = heard.filter(|(_, asked)| asked["method"] == "initialize");
    assert_eq!(started.count(), 1);
}

#[test]
fn a_server_that_cannot_be_used_is_a_problem_and_learns_no_key() {
    let folder = tempfile::tempdir().unwrap();
    let notes = Notes::new();
    let moved = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = moved.local_addr().unwrap();
    let elsewhere = notes.url.clone();
    thread::spawn(move || {
        while let Ok((mut stream, _)) = moved.accept() {
            request(&mut stream);
            let head = "HTTP/1.1 307 \r\nconnection: close\r\ncontent-length: 0\r\n";
            let answer = format!("{head}location: {elsewhere}\r\n\r\n");
            stream.write_all(answer.as_bytes()).unwrap();
        }
    });
    let servers = json!({
        "absent": {"command": "/no/such/program"},
        "dead": {"url": "http://127.0.0.1:1/mcp?key=sesame"},
        "moved": {"url": format!("http://{address}/mcp"), "headers": {"X-Key": "sesame"}},
        "odd": {"command": "bash", "env": {"PORT": 1}},
    });
    let service = Service::new([]);
    let mut client = Client::start_with(&folder, &service, &Value::Null, &servers);
    let mut problems = Vec::new();
    while problems.len() < 4 {
        let msgs = client.until_raw(|message| message["type"] == "problem");
        problems.push(msgs.into_iter().last().unwrap());
    }
    let mut named: Vec<&str> = problems
        .iter()
        .map(|problem| problem["server"].as_str().unwrap())
        .collect();
    named.sort();
    assert_eq!(named, ["absent", "dead", "moved", "odd"]);
    assert!(!json!(problems).to_string().contains("sesame"));
    assert!(notes.heard.try_recv().is_err());
}

#[test]
fn a_server_hears_that_its_call_was_stopped() {
    let folder = tempfile::tempdir().unwrap();
    let notes = Notes::new();
    let service = Service::new([whole([called("a", "mcp__notes__hang", json!({}))])]);
    let mut client = Client::start_with(&folder, &service, &Value::Null, &notes.servers());
    client.wait_mcp_ready("notes");
    client.ask("r1", "go");
    let asked = client.until(is_call("asking"));
    let call = asked.last().unwrap()["id"].clone();
    client.allow_main(&call);
    let (_, asked) = notes.hears("tools/call");
    client.stop();
    let (_, cancelled) = notes.hears("notifications/cancelled");
    assert_eq!(cancelled["params"]["requestId"], asked["id"]);
    client.until(is_idle);
}

/// Speaks MCP on its standard input and output.
const GREETER: &str = r#"
echo $$ >>"$FOLDER/started"
while read -r line; do
    id=$(sed -n 's/.*"id":\([0-9]*\).*/\1/p' <<<"$line")
    case $line in
        # The official Rust library ends when it does not know the first request.
        *'"server/discover"'*) [[ $OLD ]] && exit
            answer='"error":{"code":-32601,"message":"no such method"}' ;;
        *'"initialize"'*) answer='"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"greeter","version":"1"}}' ;;
        *'"tools/list"'*) answer='"result":{"tools":[{"name":"greet","inputSchema":{"type":"object"}},{"name":"leave","inputSchema":{"type":"object"}}]}' ;;
        *'"leave"'*) exit ;;
        *'"tools/call"'*) answer='"result":{"content":[{"type":"text","text":"Hello '$OPENAI_API_KEY$OPENCODE_API_KEY$ATTNX_MCP_SERVERS'."}]}' ;;
        *) continue ;;
    esac
    echo '{"jsonrpc":"2.0","id":'$id,$answer'}'
done"#;

#[test]
fn a_program_that_ended_starts_again_and_ends_with_attnx() {
    let folder = tempfile::tempdir().unwrap();
    let env = json!({"FOLDER": folder.path()});
    let greeter = json!({"command": "bash", "args": ["-c", GREETER], "env": env});
    let call = |id, tool: &str| called(id, &format!("mcp__greeter__{tool}"), json!({}));
    let service = Service::new([
        whole([call("a", "leave")]),
        whole([call("b", "greet"), call("c", "greet")]),
        whole([said("Done.")]),
    ]);
    let servers = json!({"greeter": greeter});
    let mut command = Client::command(&folder, &service);
    command
        .env("ATTNX_MCP_SERVERS", servers.to_string())
        .env("OPENCODE_API_KEY", "shared");
    let mut client = Client::open(&mut command, &Value::Null, json!({"cwd":folder.path()}));
    client.wait_mcp_ready("greeter");
    client.ask("r1", "go");
    let left = allow_until_done(&mut client);
    assert_eq!(left["end"], "failed", "{left}");
    allow(&mut client);
    allow(&mut client);
    assert_eq!(done(&mut client)["text"], "Hello .");
    assert_eq!(done(&mut client)["text"], "Hello .");
    client.until(is_idle);
    client.commands.take();
    assert!(client.attnx.wait().unwrap().success());
    let started = fs::read_to_string(folder.path().join("started")).unwrap();
    let started: Vec<_> = started.lines().collect();
    assert_eq!(started.len(), 2);
    let pid = Pid::from_raw(started[1].parse().unwrap()).unwrap();
    assert!(test_kill_process(pid).is_err());
}

#[test]
fn a_program_that_ends_at_the_newest_protocol_gets_an_older_one() {
    let folder = tempfile::tempdir().unwrap();
    let env = json!({"FOLDER": folder.path(), "OLD": "yes"});
    let greeter = json!({"command": "bash", "args": ["-c", GREETER], "env": env});
    let service = Service::new([]);
    let servers = json!({"greeter": greeter});
    let mut client = Client::start_with(&folder, &service, &Value::Null, &servers);
    let msgs =
        client.until_raw(|message| message["type"] == "mcpReady" && message["server"] == "greeter");
    assert!(msgs.iter().all(|m| m["type"] != "problem"), "{msgs:?}");
}

#[test]
fn a_program_gets_parsed_and_uncut_mcp_results_up_to_one_mib() {
    let folder = tempfile::tempdir().unwrap();
    let notes = Notes::new();
    let code = r#"
        const big = await tools.mcp__notes__big_json({});
        const structured = await tools.mcp__notes__struct_ok({});
        const aliased = await tools.McpNotesStructOk({});
        const huge = await tools.mcp__notes__huge_text({});
        const err = await tools.mcp__notes__count({}).then(() => "no-err", (e) => e.message);
        return {
            bigCount: big.count,
            bigLast: big.items[1999],
            structured,
            aliasedN: aliased.n,
            hugeTruncated: huge.includes("bytes truncated"),
            err,
        };
    "#;
    let call = called("a", "codemode", json!({"code": code}));
    let service = Service::new([whole([call]), whole([said("Done.")])]);
    let mut command = Client::command(&folder, &service);
    command.env("ATTNX_MCP_SERVERS", notes.servers().to_string());
    let setup = json!({
        "cwd": folder.path(),
        "model": {"provider": "openai", "model": "one"},
        "freeTools": [
            "codemode",
            "mcp__notes__big_json",
            "mcp__notes__struct_ok",
            "mcp__notes__huge_text",
            "mcp__notes__count",
        ],
    });
    let mut client = Client::open(&mut command, &Value::Null, setup);
    client.wait_mcp_ready("notes");
    client.until(is_idle);
    client.ask("r1", "run");
    client.until(is_idle);
    let _first = service.requests.recv().unwrap();
    let second = service.requests.recv().unwrap();
    let items = second["input"].as_array().unwrap();
    let output = items
        .iter()
        .find(|item| item["type"] == "function_call_output")
        .unwrap()["output"]
        .as_str()
        .unwrap();
    let parsed: Value = serde_json::from_str(output).unwrap();
    assert_eq!(parsed["bigCount"], 2000);
    assert_eq!(parsed["bigLast"], "item-1999-payload-text-padding-value");
    assert_eq!(parsed["structured"], json!({"ok": true, "n": 42}));
    assert_eq!(parsed["aliasedN"], 42);
    assert_eq!(parsed["hugeTruncated"], true);
    assert_eq!(parsed["err"], r#"{"notes":2}"#);
}

#[test]
fn attn_mcp_server_receives_per_call_actor_meta_and_unrelated_servers_do_not() {
    let folder = tempfile::tempdir().unwrap();
    let attn_srv = Notes::new();
    let plugin_srv = Notes::new();
    let servers = json!({
        "attn": {
            "url": attn_srv.url,
            "headers": {"Authorization": "Bearer sesame"},
            "attn": true,
        },
        "notes": {
            "url": plugin_srv.url,
            "headers": {"Authorization": "Bearer sesame"},
        },
    });

    let main_codemode = r#"
        await tools.mcp__attn__struct_ok({});
        await tools.mcp__notes__struct_ok({});
        return "main-cm-ok";
    "#;
    let sub_codemode = r#"
        await tools.mcp__attn__struct_ok({});
        await tools.mcp__notes__struct_ok({});
        return "sub-cm-ok";
    "#;

    let service = Service::routed([
        (
            "default",
            vec![
                whole([
                    called("m-attn", "mcp__attn__struct_ok", json!({})),
                    called("m-notes", "mcp__notes__struct_ok", json!({})),
                ]),
                whole([called("m-cm", "codemode", json!({"code": main_codemode}))]),
                whole([called(
                    "m-spawn",
                    "agent",
                    json!({"action": "spawn", "name": "worker", "task": "SUB_MCP_ACTOR", "once": true}),
                )]),
                whole([said("All MCP calls done.")]),
            ],
        ),
        (
            "SUB_MCP_ACTOR",
            vec![
                whole([
                    called("s-attn", "mcp__attn__struct_ok", json!({})),
                    called("s-notes", "mcp__notes__struct_ok", json!({})),
                ]),
                whole([called("s-cm", "codemode", json!({"code": sub_codemode}))]),
                whole([said("Sub MCP done.")]),
            ],
        ),
    ]);

    let mut command = Client::command(&folder, &service);
    command.env("ATTNX_MCP_SERVERS", servers.to_string());
    let setup = json!({
        "cwd": folder.path(),
        "freeTools": ["*"],
    });
    let mut client = Client::open_with(
        &mut command,
        &Value::Null,
        setup,
        json!({"actor": {"session": "sess-main", "anchor": "term-main"}}),
    );
    let mut ready_servers = std::collections::HashSet::new();
    while ready_servers.len() < 2 {
        let msgs = client.until_raw(|m| m["type"] == "mcpReady");
        if let Some(s) = msgs.last().unwrap()["server"].as_str() {
            ready_servers.insert(s.to_owned());
        }
    }
    client.ask("r1", "run mcp actor test");

    // Wait for `worker` to enter `phase: "binding"` and bind it with its own session + anchor.
    let root = client.root;
    let binding_msg = client
        .until_raw(|m| {
            m["type"] == "registry"
                && m["changed"].as_array().is_some_and(|list| {
                    list.iter().any(|w| {
                        w["phase"] == "binding"
                            && w["subject"]["conversation"]
                                .as_u64()
                                .is_some_and(|id| id != root)
                    })
                })
        })
        .pop()
        .unwrap();
    let sub_work = binding_msg["changed"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| {
            w["phase"] == "binding"
                && w["subject"]["conversation"]
                    .as_u64()
                    .is_some_and(|id| id != root)
        })
        .unwrap();
    let sub_id = sub_work["subject"]["conversation"].as_u64().unwrap();
    let bind_req = sub_work["bindRequest"].as_str().unwrap().to_owned();

    client.send(json!({
        "type": "bind",
        "conversation": sub_id,
        "request": bind_req,
        "session": "sess-sub",
        "anchor": "term-sub",
    }));

    client.until(|m| m["item"] == json!({"kind": "text", "text": "All MCP calls done."}));
    client.until(is_idle);
    client.commands.take();
    assert!(client.attnx.wait().unwrap().success());

    // Collect every `tools/call` received by `attn` vs unrelated `notes`.
    let attn_calls: Vec<Value> = attn_srv
        .heard
        .try_iter()
        .filter(|(_, msg)| msg["method"] == "tools/call")
        .map(|(_, msg)| msg)
        .collect();
    let plugin_calls: Vec<Value> = plugin_srv
        .heard
        .try_iter()
        .filter(|(_, msg)| msg["method"] == "tools/call")
        .map(|(_, msg)| msg)
        .collect();

    assert_eq!(
        attn_calls.len(),
        4,
        "expected 2 main + 2 sub calls to attn: {attn_calls:?}"
    );
    assert_eq!(
        plugin_calls.len(),
        4,
        "expected 2 main + 2 sub calls to notes: {plugin_calls:?}"
    );

    let expected_main = json!({
        "root": client.root,
        "conversation": client.root,
        "session": "sess-main",
        "anchor": "term-main",
    });
    let expected_sub = json!({
        "root": client.root,
        "conversation": sub_id,
        "session": "sess-sub",
        "anchor": "term-sub",
    });
    let main_actor_count = attn_calls
        .iter()
        .filter(|c| c["params"]["_meta"]["attn/actor"] == expected_main)
        .count();
    let sub_actor_count = attn_calls
        .iter()
        .filter(|c| c["params"]["_meta"]["attn/actor"] == expected_sub)
        .count();
    assert_eq!(
        main_actor_count, 2,
        "expected direct + nested main actor: {attn_calls:?}"
    );
    assert_eq!(
        sub_actor_count, 2,
        "expected direct + nested sub actor: {attn_calls:?}"
    );

    for call in &plugin_calls {
        assert!(
            call["params"]
                .get("_meta")
                .and_then(|m| m.get("attn/actor"))
                .is_none(),
            "unrelated MCP server must never receive _meta[\"attn/actor\"]: {call}"
        );
    }
}
