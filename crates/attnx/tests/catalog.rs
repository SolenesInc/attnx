//! The catalog through `attnx models` and `attnx refresh`. All services are on loopback.

mod service;

use std::fs;
use std::process::Command;

use serde_json::{Value, json};
use service::catalog::*;
use tempfile::TempDir;

fn attnx(home: &TempDir) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_attnx"));
    command.env_clear().env("HOME", home.path());
    command
}

fn run(command: &mut Command) -> Value {
    let output = command.output().unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

fn models(home: &TempDir) -> Vec<Value> {
    let list = run(attnx(home).args(["models", "--all"]));
    list.as_array().unwrap().clone()
}

fn offered(models: &[Value], provider: &str) -> Vec<String> {
    models
        .iter()
        .filter(|model| model["provider"] == provider)
        .map(|model| model["id"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn offline_the_shipped_catalog_keeps_the_windows_and_compaction_points_of_the_first_eight() {
    let home = tempfile::tempdir().unwrap();
    let shipped = models(&home);
    for (provider, id, window, compact) in [
        ("openai", "gpt-6.1-terra", 1_050_000, 272_000),
        ("openai", "gpt-6.3-astra", 1_050_000, 272_000),
        ("openai", "gpt-6.2-sol", 1_050_000, 272_000),
        ("openai", "gpt-6-luna", 1_050_000, 272_000),
        ("anthropic", "claude-opus-5-6", 1_000_000, 872_000),
        ("anthropic", "claude-fable-5-2", 1_000_000, 872_000),
        ("anthropic", "claude-sonnet-5-6", 1_000_000, 872_000),
        ("anthropic", "claude-haiku-5-5", 1_000_000, 100_000),
    ] {
        let model = shipped
            .iter()
            .find(|m| m["provider"] == provider && m["id"] == id)
            .unwrap();
        assert_eq!(model["contextWindow"], window, "{id}");
        assert_eq!(model["compactAt"], compact, "{id}");
    }
    for provider in ["opencode", "opencode-go"] {
        let ids = offered(&shipped, provider);
        assert!(!ids.is_empty());
        assert!(!ids.iter().any(|id| id.ends_with("-free")));
    }
    let cache = home.path().join(".cache/attnx");
    fs::create_dir_all(&cache).unwrap();
    fs::write(cache.join("catalog.json"), "{").unwrap();
    assert_eq!(models(&home), shipped);
}

#[test]
fn refresh_uses_etags_and_replaces_ids_per_key_without_merging_old_lists() {
    let home = tempfile::tempdir().unwrap();
    let facts = json!({"id":"opencode-go", "models": {
        "sample-5": chat("sample-5", "2026-02-01"),
        "sample-5-6": chat("sample-5-6", "2026-03-01"),
        "sample-5-fast": chat("sample-5-fast", "2026-04-01"),
        "not-on-this-key": chat("not-on-this-key", "2026-05-01"),
    }});
    let key = ids(&["sample-5", "sample-5-fast", "sample-5-6", "not-in-facts"]);
    let paid = ids(&["glm-5.3"]);
    let (result, sent) = refresh(
        home.path(),
        &[
            (GO, ok(facts)),
            (GO_IDS, key.clone()),
            (PAID_IDS, paid.clone()),
            ("/openai/v1/models", ids(&["gpt-6-luna"])),
            (
                "/anthropic/v1/models",
                ok(
                    json!({"data":[{"id":"claude-opus-5-6"}],"has_more":true,"last_id":"claude-opus-5-6"}),
                ),
            ),
            (
                "/anthropic/v1/models?after_id=claude-opus-5-6",
                ids(&["claude-haiku-5-5", "claude-sonnet-4-6"]),
            ),
        ],
    );
    assert_eq!(result, json!({"changed":true, "failed":{}}));
    for (path, request) in sent {
        let headers = request.headers;
        match path.as_str() {
            GO_IDS | PAID_IDS => assert_eq!(headers["authorization"], "Bearer shared"),
            "/openai/v1/models" => assert_eq!(headers["authorization"], "Bearer open-key"),
            path if path.starts_with("/anthropic/") => {
                assert_eq!(headers["x-api-key"], "claude-key")
            }
            _ => {
                assert!(
                    !headers.contains_key("authorization") && !headers.contains_key("x-api-key")
                );
                assert!(!headers.contains_key("if-none-match"));
            }
        }
    }
    let cached = fs::read_to_string(home.path().join(".cache/attnx/catalog.json")).unwrap();
    assert!(!cached.contains("shared") && !cached.contains("wrong.example"));
    let all = models(&home);
    assert_eq!(offered(&all, "openai"), ["gpt-6-luna"]);
    assert_eq!(
        offered(&all, "anthropic"),
        ["claude-opus-5-6", "claude-haiku-5-5"]
    );
    assert_eq!(offered(&all, "opencode"), ["glm-5.3"]);
    let go: Vec<_> = all
        .iter()
        .filter(|m| m["provider"] == "opencode-go")
        .collect();
    assert_eq!(go.len(), 3);
    assert_eq!(
        go[0],
        &json!({"id":"sample-5-6", "provider":"opencode-go", "name":"The sample",
        "efforts":["low", "high"],"contextWindow":500_000,"compactAt":420_000,
        "price":{"input":0.125,"output":0.5},"more":false})
    );
    assert!(go[1..].iter().all(|model| model["more"] == true));

    let (result, sent) = refresh(
        home.path(),
        &[(GO, SAME.into()), (GO_IDS, key), (PAID_IDS, paid.clone())],
    );
    assert_eq!(sent[GO].headers["if-none-match"], "\"new\"");
    assert_eq!(result, json!({"changed":false,"failed":{}}));
    let (result, _) = refresh(
        home.path(),
        &[
            (GO, SAME.into()),
            (GO_IDS, ids(&["sample-5"])),
            (PAID_IDS, paid),
        ],
    );
    assert_eq!(result["changed"], true);
    assert_eq!(offered(&models(&home), "opencode-go"), ["sample-5"]);
}

#[test]
fn empty_broken_and_cut_off_answers_never_replace_a_good_copy() {
    let home = tempfile::tempdir().unwrap();
    let good = ok(json!({"id":"opencode-go","models":{"new":chat("new", "2026-12-01")}}));
    let (result, _) = refresh(
        home.path(),
        &[
            (GO, good.clone()),
            (GO_IDS, ids(&["new"])),
            (PAID_IDS, ids(&["glm-5.3"])),
        ],
    );
    assert_eq!(result["failed"], json!({}));
    let saved = models(&home);
    for (path, bad) in [
        (GO, ok(json!({"id":"opencode-go", "models":{}}))),
        (
            GO,
            ok(json!({"id":"opencode-go", "models":{"new": {"type":"chat", "name":"broken"}}})),
        ),
        (GO, "200 OK\r\n\r\n{\"models\":".to_owned()),
        (GO_IDS, ids(&[])),
        (GO_IDS, ok(json!({"data":[{"name":"no id"}]}))),
        (GO_IDS, ids(&["unknown"])),
        // Syntactically complete JSON in an incomplete HTTP body.
        (
            GO_IDS,
            "200 OK\r\nContent-Length: 100\r\n\r\n{\"data\":[{\"id\":\"new\"}]}".to_owned(),
        ),
        (GO_IDS, "401 Unauthorized\r\n\r\nshared".to_owned()),
    ] {
        let (result, _) = refresh(
            home.path(),
            &[
                (GO_IDS, ids(&["new"])),
                (PAID_IDS, ids(&["glm-5.3"])),
                (GO, SAME.into()),
                (path, bad),
            ],
        );
        assert_eq!(result["changed"], false, "{result}");
        assert!(result["failed"]["opencode-go"].is_string(), "{result}");
        assert!(!result.to_string().contains("shared"));
        assert_eq!(models(&home), saved);
    }
}

#[test]
fn a_release_starts_with_its_own_facts_and_no_etags_or_key_filters() {
    let home = tempfile::tempdir().unwrap();
    let shipped = models(&home);
    let (result, _) = refresh(
        home.path(),
        &[
            (GO_IDS, ids(&["gpt-6-luna"])),
            (PAID_IDS, ids(&["glm-5.3"])),
        ],
    );
    assert_eq!(result["failed"], json!({}));
    assert_eq!(offered(&models(&home), "opencode-go"), ["gpt-6-luna"]);
    let file = home.path().join(".cache/attnx/catalog.json");
    let mut cached: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    assert_eq!(cached["version"], env!("CARGO_PKG_VERSION"));
    cached["version"] = json!("0.0.0");
    fs::write(file, cached.to_string()).unwrap();
    assert_eq!(models(&home), shipped);
    let (_, sent) = refresh(home.path(), &[]);
    assert!(!sent[GO].headers.contains_key("if-none-match"));
}

#[test]
fn an_odd_entry_does_not_hide_the_other_models() {
    let home = tempfile::tempdir().unwrap();
    let mut big = chat("big", "2026-02-01");
    big["limit"]["output"] = json!(250_000);
    big["api"] = json!({"messages":{}});
    let mut tiny = chat("tiny", "2026-02-01");
    tiny["limit"]["context"] = json!(0);
    let mut old = chat("old", "2026-02-01");
    old["status"] = json!("deprecated");
    let mut beta = chat("beta", "2026-02-01");
    beta["status"] = json!("beta");
    let data = json!({"id":"opencode-go", "models": {
        "big":big, "tiny":tiny, "old":old, "beta":beta, "wrong":chat("other", "2026-02-01"),
        "no-limits":{"type":"chat", "id":"no-limits"}, "another":null,
    }});
    let (result, _) = refresh(
        home.path(),
        &[
            (GO, ok(data)),
            (
                GO_IDS,
                ok(json!({"data":[{"id":"big"},{"id":"old"},{"id":"beta"},{"id":""},{}]})),
            ),
            (PAID_IDS, ids(&["glm-5.3"])),
        ],
    );
    assert_eq!(result["failed"], json!({}));
    let models = models(&home);
    assert_eq!(offered(&models, "opencode-go"), ["big"]);
    let model = models.iter().find(|m| m["id"] == "big").unwrap();
    assert_eq!(model["compactAt"], 500_000 - 128_000);
}
