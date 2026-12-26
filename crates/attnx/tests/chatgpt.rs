//! `attnx sign-in` and what comes after it, with a service in place of OpenAI's and a browser that
//! the test plays.

mod client;
mod service;

use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread;

use attnx::ChatGptAccount;
use attnx_models::Plan;
use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD as BASE64;
use form_urlencoded::{Serializer, parse};
use ruzstd::decoding::StreamingDecoder;
use serde_json::{Value, json};
use service::{Asked, Reply, lines, said, whole};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

type Pairs = HashMap<String, String>;

fn pairs(text: &str) -> Pairs {
    parse(text.as_bytes()).into_owned().collect()
}

impl Asked {
    fn form(&self) -> Pairs {
        pairs(std::str::from_utf8(&self.body).unwrap())
    }

    fn json(&self) -> Value {
        assert_eq!(self.headers["content-encoding"], "zstd");
        let mut json = String::new();
        let mut body = StreamingDecoder::new(&self.body[..]).unwrap();
        body.read_to_string(&mut json).unwrap();
        serde_json::from_str(&json).unwrap()
    }
}

/// What OpenAI knows, and what it does with the next requests.
struct Known {
    asked: Vec<Asked>,
    /// What the browser brought to the page of the sign-in.
    sign_in: Pairs,
    scope: &'static str,
    /// How many seconds the next tokens live.
    lives: u64,
    /// Counts the tokens. Only the last ones are good.
    tokens: u32,
    models: Value,
    /// Says that the next request for tokens is there, and waits before it is answered.
    hold: Option<(Sender<()>, Receiver<()>)>,
}

#[derive(Clone)]
struct OpenAi {
    url: String,
    known: Arc<Mutex<Known>>,
}

const HOUR: u64 = 3600;

impl OpenAi {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let known = Known {
            asked: Vec::new(),
            sign_in: Pairs::new(),
            scope: "chatgpt.tokens.use.direct email offline_access openid",
            lives: HOUR,
            tokens: 0,
            models: json!([{
                "slug": "gpt-7", "display_name": "GPT-7", "visibility": "list",
                "supported_in_api": true, "context_window": 272_000,
                "supported_reasoning_levels": [{"effort": "low"}, {"effort": "ultra"}],
            }]),
            hold: None,
        };
        let openai = OpenAi {
            url: format!("http://{}", listener.local_addr().unwrap()),
            known: Arc::new(Mutex::new(known)),
        };
        let service = openai.clone();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let service = service.clone();
                thread::spawn(move || service.answer(stream.unwrap()));
            }
        });
        openai
    }

    fn answer(&self, mut stream: TcpStream) {
        let asked = Asked::read(&stream);
        let hold = self.know(|known| known.hold.take_if(|_| asked.what == TOKEN));
        if let Some((came, go_on)) = hold {
            came.send(()).unwrap();
            go_on.recv().unwrap();
        }
        let mut known = self.known.lock().unwrap();
        let (status, body) = known.answer(&asked);
        known.asked.push(asked);
        drop(known);
        let head = format!("HTTP/1.1 {status} \r\nconnection: close\r\n\r\n");
        stream.write_all((head + &body).as_bytes()).unwrap();
    }

    fn know<T>(&self, change: impl FnOnce(&mut Known) -> T) -> T {
        change(&mut self.known.lock().unwrap())
    }

    /// The requests of one kind so far.
    fn asked<T>(&self, what: &str, read: impl Fn(&Asked) -> T) -> Vec<T> {
        self.know(|known| {
            let asked = known.asked.iter().filter(|asked| asked.what == what);
            asked.map(read).collect()
        })
    }
}

const TOKEN: &str = "POST /api/accounts/oauth/token";
const REVOKE: &str = "POST /api/accounts/oauth/revoke";
const RESPONSES: &str = "POST /v1/responses";

impl Known {
    fn answer(&mut self, asked: &Asked) -> (u16, String) {
        let bearer = format!("Bearer access-{}", self.tokens);
        let may = asked.headers.get("authorization") == Some(&bearer);
        match asked.what.as_str() {
            TOKEN if self.grants(&asked.form()) => {
                self.tokens += 1;
                let claims = json!({"nonce": self.sign_in["nonce"], "email": "a@example.com"});
                let claims = BASE64.encode(claims.to_string());
                let granted = json!({
                    "access_token": format!("access-{}", self.tokens),
                    "refresh_token": format!("refresh-{}", self.tokens),
                    "expires_in": self.lives,
                    "scope": self.scope,
                    "id_token": format!("head.{claims}.signature"),
                });
                (200, granted.to_string())
            }
            TOKEN => (400, json!({"error": "invalid_grant"}).to_string()),
            REVOKE => (200, String::new()),
            _ if !may => (401, json!({"detail": "Who are you?"}).to_string()),
            "GET /v1/models" => (200, json!({"models": self.models}).to_string()),
            RESPONSES => match whole([said("Done.")]) {
                Reply::Whole(events) => (200, lines(&events)),
                _ => unreachable!(),
            },
            other => panic!("nobody knows {other}"),
        }
    }

    fn grants(&self, form: &Pairs) -> bool {
        let is = |name: &str, value: &str| form.get(name).is_some_and(|given| given == value);
        let is_client = is("client_id", "client-1") && is("resource", "https://api.openai.com/v1");
        is_client
            && if is("grant_type", "refresh_token") {
                is("refresh_token", &format!("refresh-{}", self.tokens))
            } else {
                let verifier = BASE64.encode(Sha256::digest(&form["code_verifier"]));
                is("code", "yes")
                    && is("redirect_uri", &self.sign_in["redirect_uri"])
                    && self.sign_in["code_challenge"] == verifier
            }
    }
}

/// The user's machine, with a browser that only writes down what it is to open.
struct Machine {
    home: TempDir,
    openai: OpenAi,
}

impl Machine {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        for name in ["open", "xdg-open"] {
            let browser = home.path().join(name);
            fs::write(&browser, "#!/bin/sh\nprintf %s \"$1\" >\"$HOME/opened\"\n").unwrap();
            fs::set_permissions(browser, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let opened = Command::new("mkfifo")
            .arg(home.path().join("opened"))
            .status();
        assert!(opened.unwrap().success());
        let openai = OpenAi::new();
        Machine { home, openai }
    }

    fn signed_in() -> Self {
        let machine = Machine::new();
        let signed_in = machine.sign_in(|answer| answer.append_pair("code", "yes"));
        assert!(signed_in.status.success(), "{signed_in:?}");
        machine
    }

    fn path(&self, name: &str) -> PathBuf {
        self.home.path().join(name)
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut attnx = Command::new(env!("CARGO_BIN_EXE_attnx"));
        let path = std::env::var("PATH").unwrap();
        attnx
            .args(args)
            .current_dir(self.home.path())
            .env("HOME", self.home.path())
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("XDG_CACHE_HOME")
            .env_remove("OPENCODE_API_KEY")
            .env("PATH", format!("{}:{path}", self.home.path().display()))
            .env("ATTNX_CHATGPT_URL", &self.openai.url)
            // Neither is for a plan.
            .env("OPENAI_API_KEY", "secret key")
            .env("OPENAI_BASE_URL", "http://127.0.0.1:1")
            .env_remove("ANTHROPIC_API_KEY")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        attnx
    }

    fn attnx(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    fn account(&self) -> Value {
        serde_json::from_slice(&self.attnx(&["account"]).stdout).unwrap()
    }

    /// Starts a sign-in, and returns what the page in the browser got.
    fn begin(&self) -> (Child, Pairs) {
        let attnx = self.command(&["sign-in"]).stdin(Stdio::piped()).spawn();
        let opened = fs::read_to_string(self.path("opened")).unwrap();
        let page = format!("{}/api/accounts/authorize?", self.openai.url);
        let sign_in = pairs(opened.strip_prefix(&page).unwrap());
        self.openai.know(|known| known.sign_in = sign_in.clone());
        (attnx.unwrap(), sign_in)
    }

    fn sign_in(&self, answer: impl Fn(&mut Answer) -> &mut Answer) -> Output {
        let (attnx, sign_in) = self.begin();
        browse(&address(&sign_in, answer));
        attnx.wait_with_output().unwrap()
    }
}

type Answer = Serializer<'static, String>;

/// Where the browser ends up, with OpenAI's answer.
fn address(sign_in: &Pairs, answer: impl Fn(&mut Answer) -> &mut Answer) -> String {
    let mut query = Serializer::new(String::new());
    query.append_pair("state", &sign_in["state"]);
    if sign_in["client_id"] == "dynamic_agent_client" {
        query.append_pair("client_id", "client-1");
    }
    answer(&mut query);
    format!("{}?{}", sign_in["redirect_uri"], query.finish())
}

/// Opens an address, and returns the page.
fn browse(address: &str) -> String {
    let address = address.strip_prefix("http://").unwrap();
    let (host, path) = address.split_once('/').unwrap();
    let mut browser = TcpStream::connect(host).unwrap();
    write!(browser, "GET /{path} HTTP/1.1\r\nhost: {host}\r\n\r\n").unwrap();
    let mut page = String::new();
    browser.read_to_string(&mut page).unwrap();
    page
}

fn text(output: &[u8]) -> &str {
    std::str::from_utf8(output).unwrap()
}

#[test]
fn a_sign_in_has_openais_models_answer_on_the_plan() {
    let machine = Machine::new();
    assert_eq!(machine.account(), json!({"chatgpt": null}));
    let (attnx, sign_in) = machine.begin();
    for (name, value) in [
        ("client_id", "dynamic_agent_client"),
        ("agent_name_hint", "attnx"),
        ("response_type", "code"),
        ("resource", "https://api.openai.com/v1"),
        ("code_challenge_method", "S256"),
    ] {
        assert_eq!(sign_in[name], value);
    }
    let id = sign_in["ext_agent_host_id"].strip_prefix("urn:uuid:");
    assert_eq!(id.unwrap().len(), 36);
    let scopes: Vec<_> = sign_in["scope"].split(' ').collect();
    assert!(scopes.contains(&"chatgpt.tokens.use.direct"), "{scopes:?}");
    // Browsers open connections that they do not use, and ask for an icon.
    let redirect = sign_in["redirect_uri"].strip_prefix("http://").unwrap();
    let _unused = TcpStream::connect(redirect.split_once('/').unwrap().0).unwrap();
    let icon = format!("{}/favicon.ico", sign_in["redirect_uri"]);
    assert!(browse(&icon).starts_with("HTTP/1.1 404"));
    let page = browse(&address(&sign_in, |answer| {
        answer.append_pair("code", "yes")
    }));
    assert!(page.contains("attnx is signed in"), "{page}");
    let output = attnx.wait_with_output().unwrap();
    let shown = text(&output.stdout);
    assert!(output.status.success(), "{shown}");
    assert!(shown.contains("Signed in as a@example.com."), "{shown}");
    let account = json!({"chatgpt": {"email": "a@example.com", "ended": false}});
    assert_eq!(machine.account(), account);
    let kept = fs::metadata(machine.path(".config/attnx/chatgpt.json")).unwrap();
    assert_eq!(kept.permissions().mode() & 0o777, 0o600);

    let output = machine.attnx(&["run", "Go."]);
    assert_eq!(text(&output.stdout), "Done.\n", "{output:?}");
    let requests = machine.openai.asked(RESPONSES, |asked| {
        assert!(asked.headers["session-id"].len() > 1);
        asked.json()
    });
    let [request] = &requests[..] else {
        panic!("{requests:?}")
    };
    assert_eq!(request["model"], "gpt-7");
    assert_eq!(request["store"], false);
    assert_eq!(request.get("tools"), None);
    let tools = &request["input"][0];
    assert_eq!(tools["type"], "additional_tools");
    assert_eq!(tools["role"], "developer");
    assert!(tools["tools"].as_array().unwrap().len() > 3, "{tools}");
}

#[test]
fn persistent_mode_lasts_until_another_effort_is_chosen() {
    let machine = Machine::signed_in();
    for effort in ["persistent", "low"] {
        let output = machine.attnx(&["run", "--session", "s.db", "--effort", effort, "Go."]);
        assert_eq!(text(&output.stdout), "Done.\n", "{output:?}");
    }
    let requests = machine.openai.asked(RESPONSES, Asked::json);
    let [persistent, low] = &requests[..] else {
        panic!("{requests:?}")
    };
    let told = |request: &Value| {
        let input = request["input"].as_array().unwrap().iter();
        let texts = input.filter(|item| item["type"] == "message" && item["role"] == "developer");
        let texts = texts.map(|item| item["content"][0]["text"].as_str().unwrap().to_owned());
        texts.collect::<Vec<_>>()
    };
    assert_eq!(persistent["reasoning"]["effort"], "disabled");
    let [setup] = &told(persistent)[..] else {
        panic!("{persistent}")
    };
    assert!(setup.contains("The user chose persistent mode"), "{setup}");
    assert_eq!(low["reasoning"]["effort"], "low");
    let [same, change] = &told(low)[..] else {
        panic!("{low}")
    };
    assert_eq!(same, setup);
    assert!(change.contains("persistence"), "{change}");
}

#[test]
fn the_address_can_be_pasted_when_the_browser_is_elsewhere() {
    let machine = Machine::new();
    let (mut attnx, sign_in) = machine.begin();
    let right = address(&sign_in, |answer| answer.append_pair("code", "yes"));
    let wrong = right.replace(&sign_in["state"], "another");
    let mut typed = attnx.stdin.take().unwrap();
    write!(typed, "{wrong}\n\n {right} \n").unwrap();
    let output = attnx.wait_with_output().unwrap();
    let shown = text(&output.stdout);
    assert!(output.status.success(), "{output:?}");
    let refused = shown.matches("does not belong to this sign-in");
    assert_eq!(refused.count(), 1, "{shown}");
    assert_eq!(machine.account()["chatgpt"]["ended"], false);
}

#[test]
fn a_sign_in_without_the_plan_changes_nothing() {
    let machine = Machine::new();
    let refused = machine.sign_in(|answer| answer.append_pair("error", "access_denied"));
    assert!(!refused.status.success());
    assert!(
        text(&refused.stderr).contains("access_denied"),
        "{refused:?}"
    );
    machine.openai.know(|known| known.scope = "openid email");
    let withheld = machine.sign_in(|answer| answer.append_pair("code", "yes"));
    assert!(!withheld.status.success());
    assert!(
        text(&withheld.stderr).contains("ChatGPT plan"),
        "{withheld:?}"
    );
    assert_eq!(machine.account(), json!({"chatgpt": null}));
}

#[test]
fn two_processes_renew_a_token_once() {
    let machine = Machine::new();
    machine.openai.know(|known| known.lives = 0);
    machine.sign_in(|answer| answer.append_pair("code", "yes"));
    machine.openai.know(|known| known.lives = HOUR);
    let start = || machine.command(&["run", "Go."]).spawn().unwrap();
    for attnx in [start(), start()] {
        let output = attnx.wait_with_output().unwrap();
        assert_eq!(text(&output.stdout), "Done.\n", "{output:?}");
    }
    let grants = |asked: &Asked| asked.form()["grant_type"].clone();
    let grants = machine.openai.asked(TOKEN, grants);
    assert_eq!(grants, ["authorization_code", "refresh_token"]);
}

#[test]
fn a_token_that_nobody_waits_for_any_more_is_kept() {
    let machine = Machine::new();
    machine.openai.know(|known| known.lives = 0);
    machine.sign_in(|answer| answer.append_pair("code", "yes"));
    let (came, is_there) = channel();
    let (go_on, may_go_on) = channel();
    machine.openai.know(|known| {
        known.lives = HOUR;
        known.hold = Some((came, may_go_on));
    });
    let account = ChatGptAccount::in_folder(machine.path(".config/attnx"));
    let account = account.at(&machine.openai.url);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let token = runtime.block_on(async {
        let mut stopped = account.token(None);
        assert!(futures::poll!(&mut stopped).is_pending());
        is_there.recv().unwrap();
        drop(stopped);
        go_on.send(()).unwrap();
        account.token(None).await
    });
    assert_eq!(token.unwrap(), "access-2");
}

#[test]
fn a_run_that_is_stopped_waits_for_the_token_that_it_asked_for() {
    let machine = Machine::new();
    machine.openai.know(|known| known.lives = 0);
    machine.sign_in(|answer| answer.append_pair("code", "yes"));
    let (came, is_there) = channel();
    let (go_on, may_go_on) = channel();
    machine.openai.know(|known| {
        known.lives = HOUR;
        known.hold = Some((came, may_go_on));
    });
    let mut attnx = machine.command(&["run", "Go."]).spawn().unwrap();
    is_there.recv().unwrap();
    let stopped = Command::new("kill")
        .args(["-INT", &attnx.id().to_string()])
        .status();
    assert!(stopped.unwrap().success());
    let shown = BufReader::new(attnx.stderr.take().unwrap()).lines();
    assert!(
        shown
            .map_while(Result::ok)
            .any(|line| line.starts_with("Go on with"))
    );
    go_on.send(()).unwrap();
    attnx.wait().unwrap();

    let output = machine.attnx(&["run", "Go."]);
    assert_eq!(text(&output.stdout), "Done.\n", "{output:?}");
}

#[test]
fn an_ended_sign_in_asks_for_another_one_and_does_not_use_the_key() {
    let machine = Machine::new();
    machine.openai.know(|known| known.lives = 0);
    let first = machine.begin();
    browse(&address(&first.1, |answer| {
        answer.append_pair("code", "yes")
    }));
    first.0.wait_with_output().unwrap();
    // As when the user disconnects attnx in the settings of ChatGPT.
    machine.openai.know(|known| known.tokens += 1);
    let output = machine.attnx(&["run", "Go."]);
    assert!(!output.status.success());
    let shown = text(&output.stderr);
    assert!(shown.contains("has ended. Sign in again."), "{shown}");
    assert_eq!(machine.account()["chatgpt"]["ended"], true);

    let (attnx, again) = machine.begin();
    assert_eq!(again["client_id"], "client-1");
    assert_eq!(again["login_hint"], "a@example.com");
    assert_eq!(again.get("agent_name_hint"), None);
    assert_eq!(again["ext_agent_host_id"], first.1["ext_agent_host_id"]);
    browse(&address(&again, |answer| answer.append_pair("code", "yes")));
    assert!(attnx.wait_with_output().unwrap().status.success());
    assert_eq!(machine.account()["chatgpt"]["ended"], false);
}

#[test]
fn a_disconnected_sign_in_is_known_to_have_ended() {
    let machine = Machine::signed_in();
    // The token has not run out, but OpenAI takes neither it nor the one that gets the next.
    machine.openai.know(|known| known.tokens += 1);
    let output = machine.attnx(&["run", "Go."]);
    assert!(
        text(&output.stderr).contains("has ended. Sign in again."),
        "{output:?}"
    );
    assert_eq!(machine.account()["chatgpt"]["ended"], true);
}

#[test]
fn a_sign_out_ends_the_sign_in_at_openai_too() {
    let machine = Machine::signed_in();
    assert!(machine.attnx(&["sign-out"]).status.success());
    let revoked = machine
        .openai
        .asked(REVOKE, |asked| asked.form()["token"].clone());
    assert_eq!(revoked, ["refresh-1"]);
    assert_eq!(machine.account(), json!({"chatgpt": null}));
    let kept = fs::read_to_string(machine.path(".config/attnx/chatgpt.json")).unwrap();
    assert!(!kept.contains("access-1"), "{kept}");
    // Another account can sign in then.
    let (mut attnx, sign_in) = machine.begin();
    assert_eq!(sign_in["client_id"], "dynamic_agent_client");
    attnx.kill().unwrap();
}

#[test]
fn the_models_are_those_of_the_account() {
    let machine = Machine::new();
    let model = |id: &str, shown: &str| {
        json!({
            "slug": id, "display_name": id.to_uppercase(), "visibility": shown,
            "supported_in_api": true, "context_window": 500_000,
            "supported_reasoning_levels": [{"effort": "high"}, {"effort": "persistent"}],
        })
    };
    let models = [("a", "list"), ("b", "hide"), ("gpt-5.5", "list")];
    let models = models.map(|(id, shown)| model(id, shown));
    machine.openai.know(|known| known.models = json!(models));
    machine.sign_in(|answer| answer.append_pair("code", "yes"));
    let listed = machine.attnx(&["models"]).stdout;
    let listed: Vec<Value> = serde_json::from_slice(&listed).unwrap();
    let of_openai = listed.iter().filter(|model| model["provider"] == "openai");
    let expected = json!({
        "provider": "openai", "id": "a", "name": "A",
        "contextWindow": 500_000, "compactAt": 450_000, "more": false, "efforts": ["high", "persistent"],
    });
    assert_eq!(of_openai.collect::<Vec<_>>(), [&expected]);
}

#[test]
fn the_plan_pays_even_with_a_key_in_the_environment() {
    let machine = Machine::signed_in();
    let mut command = machine.command(&["serve", "--stdio", "--session", "chat.db"]);
    command.stdin(Stdio::piped());
    let setup = json!({"cwd":machine.home.path(), "model":{"provider":"openai", "model":"gpt-7"}});
    let mut client = client::Client::open(&mut command, &Value::Null, setup);
    client.until(client::is_idle);
    client.ask("r1", "Go");
    let lines = client.until(client::is_idle);
    let call = client::model_call(&lines);
    assert_eq!(call["end"], "answered");
    assert_eq!(call["payer"], "plan");
    assert!(call.get("cost").is_none());
}

#[test]
fn an_unreadable_plan_list_offers_only_known_plan_models_even_with_a_key() {
    let machine = Machine::new();
    let (result, _) = service::catalog::refresh(
        machine.home.path(),
        &[("/openai/v1/models", service::catalog::ids(&["gpt-5.5"]))],
    );
    assert_eq!(result["failed"], json!({}));
    machine.openai.know(|known| known.models = Value::Null);
    assert!(
        machine
            .sign_in(|answer| answer.append_pair("code", "yes"))
            .status
            .success()
    );
    let listed = machine.attnx(&["models"]).stdout;
    let listed: Vec<Value> = serde_json::from_slice(&listed).unwrap();
    let ids: Vec<_> = listed
        .iter()
        .filter(|model| model["provider"] == "openai")
        .map(|model| &model["id"])
        .collect();
    assert_eq!(
        ids,
        [
            "gpt-6.1-terra",
            "gpt-6.3-astra",
            "gpt-6.2-sol",
            "gpt-6-luna"
        ]
    );
}
