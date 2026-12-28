//! Both OpenCode routes through `serve`, including the second request after a real tool ran.

mod client;
mod service;

use client::{Client, is_idle};
use serde_json::{Value, json};
use service::{Reply, Service, called, said, whole};
use tempfile::TempDir;

fn folder() -> TempDir {
    let folder = tempfile::tempdir().unwrap();
    service::catalog::install(&folder.path().join("home"));
    folder
}

fn setup(folder: &TempDir, provider: &str, model: &str) -> Value {
    json!({"cwd": folder.path(), "model": {"provider": provider, "model": model},
        "effort":"low", "instructions":"First setup", "freeTools":["read"]})
}

fn open(folder: &TempDir, service: &Service, setup: Value) -> Client {
    let mut command = Client::command(folder, service);
    command
        .env_remove("OPENAI_API_KEY")
        .env("OPENCODE_API_KEY", "shared");
    Client::open(&mut command, &Value::Null, setup)
}

fn session(service: &Service, path: &str) -> String {
    let (what, headers) = service.heads.recv().unwrap();
    assert_eq!(what, format!("POST /inference{path}"));
    assert_eq!(headers["authorization"], "Bearer shared");
    assert_eq!(
        headers["user-agent"],
        concat!("attnx/", env!("CARGO_PKG_VERSION"))
    );
    if path.ends_with("messages") {
        assert_eq!(headers["x-api-key"], "shared");
        assert!(headers.contains_key("anthropic-version"));
    }
    let session = &headers["x-opencode-session"];
    assert!(!session.is_empty());
    session.clone()
}

fn ask(client: &mut Client, request: &str, text: &str) -> Vec<Value> {
    client.ask(request, text);
    let lines = client.until(is_idle);
    let end = ending(&lines);
    assert_eq!(end["end"], "answered", "{end}");
    lines
}

#[test]
fn one_key_offers_both_prefixes_last_and_never_chooses_them() {
    let folder = folder();
    let service = Service::new([]);
    let mut client = open(&folder, &service, json!({"cwd": folder.path()}));
    let lines = client.until(is_idle);
    let opened = lines.iter().find(|line| line["type"] == "opened").unwrap();
    assert_eq!(opened["protocol"], 1);
    let mut providers: Vec<_> = opened["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| &m["provider"])
        .collect();
    providers.dedup();
    assert_eq!(
        providers,
        ["openai", "anthropic", "opencode-go", "opencode"]
    );
    client.ask("r1", "hello");
    let end = client
        .until(|line| line["item"]["kind"] == "end")
        .pop()
        .unwrap();
    assert!(
        end["item"]["detail"]
            .as_str()
            .unwrap()
            .contains("OPENAI_API_KEY")
    );
}

#[test]
fn translated_responses_return_reasoning_and_an_image_only_to_the_right_plan() {
    let folder = folder();
    image::RgbImage::new(1, 1)
        .save(folder.path().join("pixel.png"))
        .unwrap();
    let reasoning = json!({"type":"reasoning", "summary":[], "encrypted_content":"seal",
        "content":[{"type":"reasoning_text","text":"Check the image."}]});
    let thought = vec![
        json!({"type":"response.output_item.added","item":{"type":"reasoning","summary":[]}}),
        json!({"type":"response.reasoning_text.delta","delta":"Check the image."}),
        json!({"type":"response.output_item.done","item":reasoning}),
    ];
    let service = Service::new([
        whole([thought, called("a", "read", json!({"path":"pixel.png"}))]),
        whole([said("Black.")]),
        whole([said("Yes.")]),
    ]);
    let model = "deepseek-v4.1-flash";
    let mut client = open(&folder, &service, setup(&folder, "opencode-go", model));
    client.until(is_idle);
    let lines = ask(&mut client, "r1", "Read the pixel");
    assert!(
        lines
            .iter()
            .any(|line| line["item"] == json!({"kind":"thinking","text":"Check the image."}))
    );
    let path = "/go/openai/v1/responses";
    let conversation = session(&service, path);
    assert_eq!(session(&service, path), conversation);
    let first = service.requests.recv().unwrap();
    assert_eq!(first["model"], model);
    assert_eq!(first["prompt_cache_key"], conversation);
    assert_eq!(first["reasoning"]["effort"], "low");
    let second = service.requests.recv().unwrap();
    let items = second["input"].as_array().unwrap();
    assert!(items.contains(&reasoning));
    let output = items.last().unwrap();
    assert_eq!(output["call_id"], "a");
    assert!(
        output["output"]
            .as_array()
            .unwrap()
            .iter()
            .any(|part| part["type"] == "input_image")
    );

    client.send(json!({"type":"configure", "setup":setup(&folder, "opencode", model)}));
    ask(&mut client, "r2", "Are you sure?");
    assert_eq!(session(&service, "/openai/v1/responses"), conversation);
    let third = service.requests.recv().unwrap();
    assert!(!third.to_string().contains("\"seal\""));
}

fn messages(blocks: Vec<Value>, reason: &str) -> Reply {
    let mut events = vec![json!({"type":"message_start","message":{"id":"msg_1"}})];
    events.extend(blocks);
    events.push(
        json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":{"output_tokens":20, "cost":0.00412,
            "opencode":{"billing_source":"balance", "list_cost":0.00412}}}),
    );
    events.push(json!({"type":"message_stop"}));
    Reply::Whole(events)
}

#[test]
fn messages_keep_signed_thinking_and_observe_the_output_limit() {
    let folder = folder();
    image::RgbImage::new(1, 1)
        .save(folder.path().join("pixel.png"))
        .unwrap();
    let call = messages(
        vec![
            json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"Look."}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"signed"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"a","name":"read"}}),
            json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"pixel.png\"}"}}),
            json!({"type":"content_block_stop","index":1}),
        ],
        "tool_use",
    );
    let answer = || {
        messages(
            vec![
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"Black."}}),
                json!({"type":"content_block_stop","index":0}),
            ],
            "end_turn",
        )
    };
    let service = Service::new([call, answer(), answer(), answer()]);
    let mut client = open(
        &folder,
        &service,
        setup(&folder, "opencode", "claude-haiku-5-5"),
    );
    client.until(is_idle);
    let lines = ask(&mut client, "r1", "Read the pixel");
    let call = client::model_call(&lines);
    assert_eq!(call["payer"], "balance");
    assert_eq!(call["cost"], 0.00412);
    assert_eq!(call["listCost"], 0.00412);
    let path = "/anthropic/v1/messages";
    let conversation = session(&service, path);
    assert_eq!(session(&service, path), conversation);
    let first = service.requests.recv().unwrap();
    assert_eq!(first["max_tokens"], 128_000);
    let second = service.requests.recv().unwrap();
    assert_eq!(second["messages"][1]["content"][0]["signature"], "signed");
    let result = &second["messages"][2]["content"][0];
    assert_eq!(result["tool_use_id"], "a");
    assert!(
        result["content"]
            .as_array()
            .unwrap()
            .iter()
            .any(|part| part["type"] == "image")
    );

    let mut next = setup(&folder, "opencode", "claude-haiku-4-5");
    next["instructions"] = json!("New setup");
    client.send(json!({"type":"configure", "setup":next}));
    ask(&mut client, "r2", "Try again");
    let third = service.requests.recv().unwrap();
    assert_eq!(third["max_tokens"], 64_000);
    assert!(third.get("thinking").is_none());
    assert!(third.get("output_config").is_none());
    assert!(third["system"].to_string().contains("New setup"));
    assert!(!third["messages"].to_string().contains("setup"));
    assert!(!third.to_string().contains("\"signed\""));

    let opus = setup(&folder, "opencode", "claude-opus-4-5");
    client.send(json!({"type":"configure", "setup":opus}));
    ask(&mut client, "r3", "And again");
    let fourth = service.requests.recv().unwrap();
    assert!(fourth.get("thinking").is_none());
    assert_eq!(fourth["output_config"]["effort"], "low");
}

#[test]
fn go_reads_the_conversation_from_its_cache_for_a_summary() {
    let folder = folder();
    // Each answer alone is longer than the 20,000 tokens left after a summary.
    let service = Service::new([
        whole([said(&"a".repeat(105_000))]),
        whole([said(&"b".repeat(105_000))]),
        whole([said("Summary.")]),
    ]);
    let mut client = open(
        &folder,
        &service,
        setup(&folder, "opencode-go", "gpt-6-luna"),
    );
    client.until(is_idle);
    ask(&mut client, "r1", "One");
    ask(&mut client, "r2", "Two");
    client.send(json!({"type":"compact", "request":"r3"}));
    let lines = client.until(is_idle);
    assert!(lines.iter().any(|line| line["item"]["end"] == "compacted"));
    let path = "/go/openai/v1/responses";
    let conversation = session(&service, path);
    assert_eq!(session(&service, path), conversation);
    assert_eq!(session(&service, path), conversation);
    let requests: Vec<Value> = service.requests.iter().collect();
    let [_, second, summary] = &requests[..] else {
        panic!("{} requests", requests.len());
    };
    assert!(second["prompt_cache_key"].is_string());
    for same in ["prompt_cache_key", "tools"] {
        assert_eq!(summary[same], second[same], "{same}");
    }
    let (sent, asked) = (&second["input"], &summary["input"]);
    let sent = sent.as_array().unwrap();
    assert!(asked.as_array().unwrap().starts_with(sent));
}

fn ending(lines: &[Value]) -> &Value {
    &lines
        .iter()
        .find(|line| line["item"]["kind"] == "end")
        .unwrap()["item"]
}

#[test]
fn a_refusal_keeps_the_protocol_one_end_and_survives_reopening() {
    let go = "deepseek-v4.1-flash";
    let claude = "claude-haiku-5-5";
    let refused = |status, kind| {
        Reply::Refuse(
            status,
            json!({"error":{"type":kind, "message":"Their words"}}),
        )
    };
    let budget = json!({"type":"error", "error":{"type":"BudgetLimitError", "message":"Their words"},
        "metadata":{"coverage":"models", "resetsAt":"2026-11-01T00:00:00.000Z"}});
    let limit = json!({"type":"response.failed", "response":{"error":{"type":"GoUsageLimitError", "message":"Their words"}}});
    for (model, reply, failure) in [
        (
            go,
            refused(401, "authentication_error"),
            json!({"kind":"keyRefused"}),
        ),
        (
            claude,
            refused(403, "RegionError"),
            json!({"kind":"notOffered"}),
        ),
        (go, refused(402, "server_error"), json!({"kind":"noCredit"})),
        (
            claude,
            refused(429, "CreditLimitExceeded"),
            json!({"kind":"noCredit"}),
        ),
        (
            go,
            refused(429, "GoUsageLimitError"),
            json!({"kind":"limit"}),
        ),
        (
            claude,
            Reply::Refuse(429, budget.clone()),
            json!({"kind":"limit", "resetsAt":1793491200000_u64}),
        ),
        (
            claude,
            Reply::Whole(vec![budget]),
            json!({"kind":"limit", "resetsAt":1793491200000_u64}),
        ),
        (go, Reply::Whole(vec![limit]), json!({"kind":"limit"})),
    ] {
        let folder = folder();
        let service = Service::new([reply]);
        let setup = setup(&folder, "opencode-go", model);
        let mut client = open(&folder, &service, setup.clone());
        client.until(is_idle);
        client.ask("r1", "Go");
        let lines = client.until(is_idle);
        let call = client::model_call(&lines);
        assert_eq!(call["payer"], "other");
        assert!(call.get("cost").is_none());
        assert!(call.get("listCost").is_none());
        let end = ending(&lines);
        let old = if failure["kind"] == "keyRefused" {
            "signedOut"
        } else {
            "modelError"
        };
        assert_eq!(end["end"], old, "{end}");
        assert_eq!(end["failure"], failure, "{end}");
        assert!(
            end["detail"]
                .as_str()
                .unwrap()
                .starts_with("OpenCode: Their words")
        );
        assert!(!lines.iter().any(|line| line.get("retry").is_some()));
        drop(client.commands.take());
        assert!(client.attnx.wait().unwrap().success());
        let mut reopened = open(&folder, &service, setup);
        assert_eq!(ending(&reopened.until(is_idle)), end);
    }
}

#[test]
fn an_opencode_model_without_facts_is_not_sent_to_a_guessed_endpoint() {
    let folder = folder();
    let service = Service::new([]);
    let mut client = open(&folder, &service, setup(&folder, "opencode", "gone"));
    client.until(is_idle);
    client.ask("r1", "Go");
    let lines = client.until(is_idle);
    let end = ending(&lines);
    assert_eq!(end["end"], "modelError");
    assert_eq!(end["failure"], json!({"kind":"notOffered"}));
    assert!(service.requests.try_recv().is_err());
}

#[test]
fn go_reports_the_actual_payer_even_when_it_used_the_balance() {
    let folder = folder();
    let cases = [
        ("go", "go", Some(0.0)),
        ("go-plus", "go-plus", Some(0.0)),
        ("balance", "balance", Some(0.00412)),
        ("byok", "byok", None),
        ("free", "free", Some(0.0)),
        ("PRIVATE SOURCE", "other", None),
    ];
    let replies = cases.map(|(source, _, cost)| {
        let mut usage = json!({"input_tokens":1200, "output_tokens":300,
            "opencode":{"billing_source":source, "list_cost":0.00412, "allowance":0.003}});
        if let Some(cost) = cost {
            usage["cost"] = json!(cost);
        }
        let mut events = said("OK");
        events.push(json!({"type":"response.completed", "response":{"usage":usage}}));
        Reply::Whole(events)
    });
    let service = Service::new(replies);
    let mut client = open(
        &folder,
        &service,
        setup(&folder, "opencode-go", "deepseek-v4.1-flash"),
    );
    client.until(is_idle);
    for (index, (_, payer, cost)) in cases.into_iter().enumerate() {
        let lines = ask(&mut client, &index.to_string(), "Go");
        let call = client::model_call(&lines);
        assert_eq!(call["payer"], payer, "{call}");
        assert_eq!(call["listCost"], 0.00412);
        assert_eq!(call.get("cost").cloned(), cost.map(|value| json!(value)));
        assert_eq!(call["usage"]["input"], 1200);
        assert!(!json!(lines).to_string().contains("PRIVATE SOURCE"));
    }
}
