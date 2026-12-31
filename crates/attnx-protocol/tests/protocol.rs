//! What a client can rely on: it can apply every message twice, and it loses nothing when it opens
//! the conversation again after a crash.

#[path = "../../attnx-sqlite/tests/host/mod.rs"]
mod machine;

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use attnx_agent::*;
use attnx_kernel::{Clock, EntryId, TaskId};
use attnx_models::*;
use attnx_protocol::{Frame, Item, Message, Subject, VERSION, serve};
use attnx_telemetry::Telemetry;
use futures::FutureExt;
use futures::channel::mpsc::{UnboundedSender, unbounded};
use futures::future::LocalBoxFuture;
use machine::Host as Machine;
use serde_json::{Value, json};

/// A client, and the server that it talks to.
struct Lab {
    machine: Machine,
    commands: UnboundedSender<String>,
    client: Rc<RefCell<Client>>,
    model: Rc<Scripted>,
}

type SkillFinder = Box<dyn Fn(&Settings) -> SkillList>;

/// What a client keeps.
#[derive(Default)]
struct Client {
    root: u64,
    next_req: u64,
    items: Vec<(String, Item)>,
    after: Option<EntryId>,
    positions: Vec<EntryId>,
    /// The IDs of all items that ever came.
    known: HashSet<String>,
    /// The calls whose end came since the client opened the conversation.
    ended: HashSet<String>,
    /// The calls that go on in the background.
    background: Vec<String>,
    /// Current approval holds on main, keyed by item call ID -> task ID.
    holds: HashMap<String, TaskId>,
    /// All else that is no item (stream frames unwrapped for main, plus non-stream messages).
    heard: Vec<Value>,
    /// The type of each message/frame that is no event.
    types: Vec<String>,
    /// After so many messages the client gets no more, until it opens the conversation again.
    cut_off_after: Option<usize>,
}

impl Client {
    fn main_subject(&self) -> Subject {
        let id = if self.root == 0 { 1 } else { self.root };
        Subject::conversation(attnx_kernel::ConversationId(id))
    }

    fn take(&mut self, message: Message) {
        let main_sub = self.main_subject();
        match message {
            Message::Event { .. } => {}
            Message::Ready { .. } => {
                self.types.push("ready".into());
                let v = json!(message);
                if self.heard.last() != Some(&v) {
                    self.heard.push(v);
                }
            }
            Message::Created { conversation, .. } => {
                self.root = conversation.0;
                self.types.push("created".into());
                let v = json!(message);
                if self.heard.last() != Some(&v) {
                    self.heard.push(v);
                }
            }
            Message::Registry {
                full,
                changed,
                removed,
                ..
            } => {
                if full {
                    self.holds.clear();
                }
                for work in changed {
                    if work.subject == main_sub {
                        self.holds.clear();
                        for hold in work.holds {
                            self.holds.insert(hold.call, hold.task);
                        }
                    }
                }
                for sub in removed {
                    if sub == main_sub {
                        self.holds.clear();
                    }
                }
            }
            Message::Receipt { accepted, .. } => {
                if !accepted {
                    self.types.push("receipt_rejected".into());
                    let v = json!(message);
                    if self.heard.last() != Some(&v) {
                        self.heard.push(v);
                    }
                }
            }
            Message::Stream { subject, frame } if subject == main_sub => {
                let kind = json!(&frame)["type"].as_str().unwrap().to_owned();
                if kind != "usageRecord" {
                    self.types.push(kind);
                }
                match frame {
                    Frame::Item { id, item } => match self.place(&id) {
                        Some(at) => {
                            let before = std::mem::replace(&mut self.items[at].1, item);
                            if self.ended.contains(&id) {
                                assert_eq!(self.items[at].1, before, "{id} had ended");
                            }
                            if let Item::Call { end: Some(_), .. }
                            | Item::Compaction { end: Some(_), .. } = self.items[at].1
                            {
                                self.ended.insert(id);
                            }
                        }
                        None => {
                            let end = |(id, item): &(String, Item)| {
                                matches!(item, Item::End(_)).then(|| number(id))
                            };
                            let last_end = self.items.iter().filter_map(end).max();
                            // A client that did not get the position after an item gets the item again.
                            let is_new = self.known.insert(id.clone());
                            assert!(
                                !is_new || Some(number(&id)) > last_end,
                                "{id} is new after {last_end:?}"
                            );
                            self.items.push((id, item));
                        }
                    },
                    Frame::Text { id, at, text } => {
                        let place = self.place(&id).expect("the client knows the item");
                        let old = text_of(&mut self.items[place].1);
                        assert!(
                            at <= old.len(),
                            "{id} has {old:?}, and gets {text:?} at {at}"
                        );
                        old.truncate(at);
                        old.push_str(&text);
                    }
                    Frame::Answer { answer, texts } => {
                        let is_gone = |id: &str| {
                            let (of, number) = id.split_once('.')?;
                            Some(
                                of == answer.to_string()
                                    && number.parse::<usize>().unwrap() >= texts,
                            )
                        };
                        self.items.retain(|(id, _)| is_gone(id) != Some(true));
                    }
                    Frame::Position { after } => {
                        self.after = Some(after);
                        self.positions.push(after);
                    }
                    Frame::Background { calls } => self.background = calls,
                    Frame::UsageRecord { .. } => {}
                    other => {
                        let other = json!(other);
                        if self.heard.last() != Some(&other) {
                            self.heard.push(other);
                        }
                    }
                }
            }
            Message::Stream { .. } => {}
            other => {
                let kind = json!(&other)["type"].as_str().unwrap().to_owned();
                self.types.push(kind);
                let other = json!(other);
                if self.heard.last() != Some(&other) {
                    self.heard.push(other);
                }
            }
        }
    }

    fn place(&self, id: &str) -> Option<usize> {
        self.items.iter().position(|(known, _)| known == id)
    }

    /// The conversation as the client shows it.
    fn shown(&self) -> Vec<String> {
        self.items.iter().map(|(_, item)| line(item)).collect()
    }

    /// The same, but the calls that a call made follow it in the order in which it made them.
    fn in_order(&self) -> Vec<String> {
        let place = |(id, item): &(String, Item)| match maker(id, item) {
            Some((by, number)) => (self.top_level(&by), number + 1),
            None => (self.top_level(id), 0),
        };
        let mut items: Vec<_> = self.items.iter().collect();
        items.sort_by_key(|item| place(item));
        items.into_iter().map(|(_, item)| line(item)).collect()
    }

    /// Which of the items this one is that no call made.
    fn top_level(&self, id: &str) -> Option<usize> {
        let mut items = self
            .items
            .iter()
            .filter(|(id, item)| maker(id, item).is_none());
        items.position(|(known, _)| known == id)
    }
}

/// The numbers at the start of the IDs grow from run to run.
fn number(id: &str) -> u64 {
    id.split(['.', '/']).next().unwrap().parse().unwrap()
}

/// The call that made this one, and which of its calls it is.
fn maker(id: &str, item: &Item) -> Option<(String, usize)> {
    let Item::Call { by: Some(by), .. } = item else {
        return None;
    };
    let number = id.rsplit('/').next().unwrap();
    Some((by.clone(), number.parse().unwrap()))
}

fn text_of(item: &mut Item) -> &mut String {
    match item {
        Item::User { text, .. }
        | Item::Background { text, .. }
        | Item::Text { text }
        | Item::Thinking { text }
        | Item::Call { text, .. } => text,
        Item::Compaction { .. } | Item::End(_) => panic!("{item:?} has no text"),
    }
}

fn line(item: &Item) -> String {
    match item {
        Item::User { request, text, .. } => {
            format!("{} asks {text}", request.as_deref().unwrap_or("nobody"))
        }
        Item::Background { call, end, .. } => {
            let end = json!(end);
            format!("model hears that {call} is {}", end.as_str().unwrap())
        }
        Item::Text { text } => format!("model says {text}"),
        Item::Thinking { text } => format!("model thinks {text}"),
        Item::Call {
            tool,
            status,
            end,
            text,
            ..
        } => {
            let now = end.map_or(json!(status), |end| json!(end));
            format!("{tool} {} {text}", now.as_str().unwrap())
        }
        Item::Compaction { reason, end } => {
            let now = match end {
                None => "goes on",
                Some(CompactionEnd::Compacted { .. }) => "is done",
                Some(CompactionEnd::Failed { why }) => why,
                Some(CompactionEnd::Aborted) => "was stopped",
            };
            format!("{reason:?} summary {now}")
        }
        Item::End(report) => format!(
            "{} after {}",
            json!(report.end).as_str().unwrap(),
            report.rounds
        ),
    }
}

impl Lab {
    fn new(turns: impl IntoIterator<Item = Turn>) -> Self {
        Lab::open(Machine::new(), Rc::default(), turns)
    }

    fn open(
        machine: Machine,
        client: Rc<RefCell<Client>>,
        turns: impl IntoIterator<Item = Turn>,
    ) -> Self {
        client.borrow_mut().ended.clear();
        let after = client.borrow().after;
        let conv = {
            let r = client.borrow().root;
            if r == 0 { 1 } else { r }
        };
        client.borrow_mut().root = conv;
        let lab = Lab::start(machine, client, turns);
        lab.send(json!({"type": "hello", "protocol": VERSION}));
        lab.send(json!({"type": "subscribeProfile"}));
        lab.send(json!({
            "type": "follow",
            "conversation": conv,
            "after": after,
            "setup": setup(&["nap"]),
        }));
        lab
    }

    fn start(
        machine: Machine,
        client: Rc<RefCell<Client>>,
        turns: impl IntoIterator<Item = Turn>,
    ) -> Self {
        Lab::start_with(machine, client, turns, None)
    }

    fn start_with(
        machine: Machine,
        client: Rc<RefCell<Client>>,
        turns: impl IntoIterator<Item = Turn>,
        skills: Option<SkillFinder>,
    ) -> Self {
        let clock = Rc::new(machine.clock());
        let send = {
            let client = client.clone();
            move |message: Message| {
                let line = json!(message).to_string();
                let mut client = client.borrow_mut();
                match &mut client.cut_off_after {
                    Some(0) => return,
                    Some(left) => *left -= 1,
                    None => {}
                }
                // A client that takes everything twice ends up with the same.
                for _ in 0..2 {
                    client.take(serde_json::from_str(&line).unwrap());
                }
            }
        };
        let telemetry = Telemetry::to({
            let send = send.clone();
            move |event| send(Message::Event { event })
        });
        let model = Rc::new(Scripted::new(turns));
        let mut host = Host::default()
            .provider(model.clone())
            .tool(Nap(clock))
            .tool(Each)
            .telemetry(telemetry);
        if let Some(skills) = skills {
            host = host.skills(skills);
        }
        let agent = machine.run(Agent::open(machine.storage(), machine.clock(), host));
        let (commands, lines) = unbounded();
        machine.spawn(async move { drop(serve(&agent.unwrap(), lines, send).await) });
        Lab {
            machine,
            commands,
            client,
            model,
        }
    }

    fn root(&self) -> u64 {
        let r = self.client.borrow().root;
        if r == 0 { 1 } else { r }
    }

    fn req(&self) -> String {
        let mut client = self.client.borrow_mut();
        client.next_req += 1;
        format!("auto-{}", client.next_req)
    }

    fn work(&self, request: impl Into<String>, op: Value) {
        let mut cmd = json!({
            "type": "work",
            "subject": {"conversation": self.root()},
            "request": request.into(),
        });
        cmd.as_object_mut()
            .unwrap()
            .extend(op.as_object().unwrap().clone());
        self.send(cmd);
    }

    fn stop(&self) {
        self.work(self.req(), json!({"op": "stop"}));
    }

    fn configure(&self, setup: Value) {
        self.work(self.req(), json!({"op": "configure", "setup": setup}));
    }

    /// The process is killed, and a new client either forks or follows `conversation` as `more` says.
    fn open_other(
        self,
        conversation: &Value,
        more: Value,
        turns: impl IntoIterator<Item = Turn>,
    ) -> Self {
        self.machine.crash();
        self.machine.release_disk();
        let lab = Lab::start(self.machine, Rc::default(), turns);
        lab.send(json!({"type": "hello", "protocol": VERSION}));
        lab.send(json!({"type": "subscribeProfile"}));
        let is_fork = more.get("fork").and_then(Value::as_bool).unwrap_or(false);
        let after = more.get("after").cloned();
        if is_fork {
            let req = lab.req();
            let mut create = json!({
                "type": "create",
                "request": req,
                "setup": setup(&["nap"]),
            });
            if let Some(after) = after.clone() {
                create["fork"] = json!({"from": conversation, "after": after});
            }
            lab.send(create);
            let created_id = lab.client.borrow().root;
            if created_id != 0 {
                lab.send(json!({
                    "type": "follow",
                    "conversation": created_id,
                    "after": after,
                }));
            }
        } else {
            let conv_id = conversation.as_u64().unwrap_or(1);
            lab.client.borrow_mut().root = conv_id;
            let mut follow = json!({
                "type": "follow",
                "conversation": conv_id,
                "setup": setup(&["nap"]),
            });
            if let Some(after) = after {
                follow["after"] = after;
            }
            lab.send(follow);
        }
        lab
    }

    /// The conversation that is open, as the server names it.
    fn conversation(&self) -> Value {
        json!(self.root())
    }

    /// What the model was asked last, without the setup.
    fn asked(&self) -> Vec<String> {
        let requests = self.model.requests();
        let said = requests.last().unwrap().messages.iter();
        let said = said.filter_map(|message| match message {
            attnx_models::Message::System(_) => None,
            attnx_models::Message::User(user) => Some(words(&user.content)),
            attnx_models::Message::Assistant(answer) => Some(answer.text()),
            attnx_models::Message::ToolResult(result) => Some(words(&result.content)),
        });
        said.collect()
    }

    fn send(&self, command: Value) {
        self.commands.unbounded_send(command.to_string()).unwrap();
        self.machine.work();
    }

    fn ask(&self, request: &str, text: &str) {
        let content = json!([{"type": "text", "text": text}]);
        self.work(request, json!({"op": "submit", "content": content}));
    }

    /// Decides on every call that waits for it.
    fn decide(&self, is_allowed: bool) {
        let asking =
            |(id, item): &(String, Item)| line(item).contains(" asking ").then(|| id.clone());
        let calls: Vec<(String, TaskId)> = {
            let client = self.client.borrow();
            client
                .items
                .iter()
                .filter_map(asking)
                .filter_map(|id| client.holds.get(&id).copied().map(|task| (id, task)))
                .collect()
        };
        let decision = if is_allowed {
            json!({"decision": "allow"})
        } else {
            json!({"decision": "refuse", "words": "No."})
        };
        for (call, task) in calls {
            let mut op = json!({"op": "decide", "call": call, "task": task});
            op.as_object_mut()
                .unwrap()
                .extend(decision.as_object().unwrap().clone());
            self.work(self.req(), op);
        }
    }

    /// The process is killed. The client opens the conversation again in the next one.
    fn crash(self, turns: impl IntoIterator<Item = Turn>) -> Self {
        self.client.borrow_mut().cut_off_after = None;
        self.start_again(turns)
    }

    /// The process is killed, and the next one works without the client.
    fn go_on_alone(self, turns: impl IntoIterator<Item = Turn>) -> Self {
        self.client.borrow_mut().cut_off_after = Some(0);
        self.start_again(turns)
    }

    fn start_again(self, turns: impl IntoIterator<Item = Turn>) -> Self {
        self.machine.crash();
        self.machine.release_disk();
        Lab::open(self.machine, self.client, turns)
    }

    fn pass(&self, milliseconds: u64) {
        self.machine.pass(milliseconds);
    }

    fn shown(&self) -> Vec<String> {
        self.client.borrow().shown()
    }

    /// What was heard since the last call, without what is always the same.
    fn heard(&self) -> Vec<Value> {
        std::mem::take(&mut self.client.borrow_mut().heard)
    }

    /// Checks that a client that comes now sees the same as the one that was there all the time.
    fn done(self) {
        let shown = self.client.borrow().in_order();
        self.machine.crash();
        let late = Lab::open(self.machine, Rc::default(), []);
        assert_eq!(late.client.borrow().in_order(), shown);
    }
}

fn setup(free_tools: &[&str]) -> Value {
    json!({"model": {"provider": "scripted", "model": "one"}, "freeTools": free_tools})
}

/// Puts something out, and takes its time.
struct Nap(Rc<dyn Clock>);

impl Tool for Nap {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "nap".into(),
            description: "Sleeps.".into(),
            parameters: json!({"type": "object"}),
        }
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let Steps { steps, goes_on } = call.arguments()?;
            for step in steps {
                call.put_out(&format!("{step}\n"));
                self.0.sleep_until(self.0.now() + step).await;
            }
            Ok(ToolOutput {
                goes_on: goes_on.map(|step| json!(step)),
                ..ToolOutput::text("slept")
            })
        }
        .boxed_local()
    }

    fn go_on<'a>(
        &'a self,
        _: &'a Call<'a>,
        step: &'a Value,
    ) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let step = step.as_u64().unwrap();
            self.0.sleep_until(self.0.now() + step).await;
            Ok(ToolOutput::text("slept on"))
        }
        .boxed_local()
    }
}

/// Lets others nap, all at once.
struct Each;

#[derive(serde::Deserialize)]
struct Naps {
    naps: Vec<Value>,
}

impl Tool for Each {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "each".into(),
            description: "Lets others nap.".into(),
            parameters: json!({"type": "object"}),
        }
    }

    fn can_repeat(&self) -> bool {
        true
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let mut calls = call.calls().await?;
            for steps in call.arguments::<Naps>()?.naps {
                let arguments = json!({"steps": steps}).as_object().unwrap().clone();
                calls.make("nap", arguments);
            }
            while let Some(heard) = calls.hear().await? {
                call.put_out(&format!("{} is up\n", heard.number));
            }
            Ok(ToolOutput::text("all are up"))
        }
        .boxed_local()
    }
}

fn each(id: &str, naps: &[&[u64]]) -> Turn {
    Turn::call(id, "each", json!({"naps": naps}))
}

#[derive(serde::Deserialize)]
struct Steps {
    steps: Vec<u64>,
    /// How long the nap goes on in the background.
    goes_on: Option<u64>,
}

fn nap(id: &str, steps: &[u64]) -> Turn {
    Turn::call(id, "nap", json!({"steps": steps}))
}

fn nap_on(id: &str, step: u64) -> Turn {
    Turn::call(id, "nap", json!({"steps": [], "goes_on": step}))
}

/// More than a summary leaves as it is, and less than half of what is too much for the model.
fn long() -> Turn {
    Turn::say(&"Six. ".repeat(16_000))
}

#[test]
fn a_client_sees_a_run_as_it_goes() {
    let lab = Lab::new([nap("a", &[100, 5000]), Turn::say("Done.")]);
    let opened = &lab.heard()[0];
    assert_eq!(
        (&opened["type"], &opened["protocol"]),
        (&json!("ready"), &json!(VERSION))
    );
    assert_eq!(opened["models"][0]["provider"], "scripted");
    lab.ask("r1", "go");
    let call = ["r1 asks go", "nap running 100\n"];
    assert_eq!(lab.shown(), call);
    lab.pass(100);
    lab.pass(1000);
    assert_eq!(lab.shown()[1], "nap running 100\n5000\n");
    lab.pass(4000);
    let end = [
        "r1 asks go",
        "nap done slept",
        "model says Done.",
        "answered after 1",
    ];
    assert_eq!(lab.shown(), end);
    lab.done();
}

#[test]
fn a_program_that_never_stops_talking_costs_a_client_little() {
    let steps = [[100; 1100].as_slice(), &[200; 900]].concat();
    let lab = Lab::new([nap("a", &steps), Turn::say("Done.")]);
    lab.ask("r1", "go");
    lab.client.borrow_mut().types.clear();
    for _ in 0..200 {
        lab.pass(100);
    }
    let client = lab.client.borrow();
    // One each second, and the client takes it twice.
    assert_eq!(client.types, ["text"; 40]);
    assert_eq!(
        client.shown()[1],
        format!("nap running {}", "100\n".repeat(200))
    );
    drop(client);
    for _ in 0..1200 {
        lab.pass(100);
    }
    let shown = lab.shown()[1].clone();
    assert_eq!(shown.len(), "nap running ".len() + 4096);
    assert!(shown.ends_with("200\n"), "{shown}");
    assert!(lab.client.borrow().types.iter().all(|kind| kind == "text"));
}

#[test]
fn an_answer_that_starts_again_takes_the_place_of_the_one_before() {
    let lab = Lab::new([Turn::think("Hm").and_say("Hel").and_hang()]);
    lab.ask("r1", "hi");
    lab.pass(100);
    assert_eq!(
        lab.shown(),
        ["r1 asks hi", "model thinks Hm", "model says Hel"]
    );
    lab.heard();
    let lab = lab.crash([
        Turn::say("Hello").and_fail(CallError::passing("busy")),
        Turn::say("Hello."),
    ]);
    let retry = |at: u64, error: &str| json!({"type": "status", "working": true, "retry": {"at": at, "error": error}});
    let interrupted = "The process ended while the model answered.";
    assert_eq!(lab.heard().last(), Some(&retry(2100, interrupted)));
    lab.pass(2000);
    assert_eq!(lab.heard().last(), Some(&retry(6100, "busy")));
    assert_eq!(lab.shown(), ["r1 asks hi", "model says Hello"]);
    lab.pass(4000);
    let end = ["r1 asks hi", "model says Hello.", "answered after 0"];
    assert_eq!(lab.shown(), end);
    assert_eq!(
        lab.heard().last(),
        Some(&json!({"type": "status", "working": false}))
    );
    lab.done();
}

#[test]
fn a_client_goes_back_to_what_is_stored_of_an_answer() {
    let failed = Turn::think("Hm")
        .and_say("Two")
        .and_fail(CallError::passing("busy"));
    let lab = Lab::new([failed, Turn::say("One").and_hang()]);
    lab.ask("r1", "hi");
    lab.pass(2000);
    assert_eq!(lab.shown(), ["r1 asks hi", "model says One"]);
    let lab = lab.crash([]);
    assert_eq!(
        lab.shown(),
        ["r1 asks hi", "model thinks Hm", "model says Two"]
    );
    lab.done();

    let lab = Lab::new([Turn::think("Hm").and_say("Two").and_hang()]);
    lab.ask("r1", "hi");
    let lab = lab.go_on_alone([Turn::say("One.")]);
    lab.pass(2000);
    let lab = lab.crash([]);
    assert_eq!(
        lab.shown(),
        ["r1 asks hi", "model says One.", "answered after 0"]
    );
    lab.done();

    let lab = Lab::new([Turn::say("One").and_hang()]);
    lab.ask("r1", "hi");
    let lab = lab.go_on_alone([]);
    lab.stop();
    let lab = lab.crash([]);
    assert_eq!(lab.shown(), ["r1 asks hi", "aborted after 0"]);
}

#[test]
fn a_client_that_was_away_gets_what_it_missed() {
    let lab = Lab::new([nap("a", &[5000])]);
    lab.ask("r1", "go");
    lab.pass(1000);
    let lab = lab.crash([Turn::say("I see.")]);
    let interrupted = &lab.shown()[1];
    assert!(
        interrupted.starts_with("nap interrupted 5000\n"),
        "{interrupted}"
    );
    let end = ["model says I see.", "answered after 1"];
    assert_eq!(lab.shown()[2..], end);
    lab.done();
}

#[test]
fn a_message_counts_once() {
    let lab = Lab::new([Turn::say("Hel").and_hang()]);
    lab.ask("r1", "hi");
    lab.ask("r2", "and then?");
    let state = |lab: &Lab| {
        let heard = lab.heard().into_iter();
        let states = heard.filter_map(|heard| Some(heard["status"].as_str()?.to_owned()));
        states.collect::<Vec<_>>()
    };
    assert_eq!(state(&lab), ["placed", "queued"]);
    let lab = lab.crash([Turn::say("Hello."), Turn::say("That is all.")]);
    lab.ask("r1", "hi");
    lab.ask("r2", "and then?");
    assert_eq!(state(&lab), ["placed", "queued"]);
    lab.pass(2000);
    lab.ask("r1", "hi");
    lab.ask("r2", "and then?");
    assert_eq!(state(&lab), ["done", "done"]);
    let all = [
        "r1 asks hi",
        "model says Hello.",
        "answered after 0",
        "r2 asks and then?",
        "model says That is all.",
        "answered after 0",
    ];
    assert_eq!(lab.shown(), all);
    lab.done();
}

#[test]
fn a_stop_ends_the_run_and_gives_back_what_waits() {
    let lab = Lab::new([Turn::say("Hel").and_hang(), Turn::say("Sure.")]);
    lab.ask("r1", "hi");
    lab.ask("r2", "and then?");
    lab.ask("r3", "and then?");
    lab.heard();
    lab.work("w1", json!({"op": "withdraw", "originalRequest": "r3"}));
    lab.stop();
    let gone = |request: &str, reason: &str| {
        json!({
            "type": "submission", "request": request, "status": "unanswered", "reason": reason,
        })
    };
    let heard = lab.heard();
    assert_eq!(heard[0], gone("r3", "withdrawn"));
    assert_eq!(heard[1], gone("r2", "aborted"));
    let end = ["r1 asks hi", "model says Hel", "aborted after 0"];
    assert_eq!(lab.shown(), end);
    lab.ask("r4", "now this");
    assert_eq!(
        lab.shown()[3..],
        ["r4 asks now this", "model says Sure.", "answered after 0"]
    );
    lab.done();
}

#[test]
fn a_client_decides_whether_a_call_runs() {
    let turn = nap("a", &[]).and_call("b", "nap", json!({"steps": []}));
    let lab = Lab::new([turn]);
    lab.configure(setup(&[]));
    lab.ask("r1", "go");
    assert_eq!(lab.shown()[1..], ["nap asking ", "nap asking "]);
    let lab = lab.crash([Turn::say("I see.")]);
    let calls: Vec<(String, TaskId)> = {
        let client = lab.client.borrow();
        client.items[1..]
            .iter()
            .map(|(id, _)| (id.clone(), client.holds[id]))
            .collect()
    };
    lab.work(
        "d1",
        json!({"op": "decide", "call": calls[0].0, "task": calls[0].1, "decision": "allow"}),
    );
    let words = "Not on a Friday.";
    let refuse = json!({"op": "decide", "call": calls[1].0, "task": calls[1].1, "decision": "refuse", "words": words});
    lab.work("d2", refuse.clone());
    let end = [
        "nap done slept",
        "nap refused Not on a Friday.",
        "model says I see.",
        "answered after 1",
    ];
    assert_eq!(lab.shown()[1..], end);
    lab.heard();
    lab.work("d3", refuse);
    let why = format!(
        "Tool call {} is not waiting for approval on this target.",
        calls[1].0
    );
    assert_eq!(
        lab.heard()[0],
        json!({
            "type": "receipt",
            "subject": {"conversation": lab.root()},
            "request": "d3",
            "accepted": false,
            "reason": why,
        })
    );
    lab.done();
}

#[test]
fn a_run_goes_on_after_a_failure() {
    let failed = Turn::say("Hel").and_fail(CallError::lasting("no credit"));
    let lab = Lab::new([failed, Turn::say("Both.")]);
    lab.machine.hold_disk();
    lab.ask("r1", "hi");
    lab.ask("r2", "and then?");
    lab.machine.release_disk();
    assert_eq!(
        lab.shown(),
        ["r1 asks hi", "model says Hel", "modelError after 0"]
    );
    lab.work("cont-1", json!({"op": "continue"}));
    assert_eq!(
        lab.shown()[3..],
        ["r2 asks and then?", "model says Both.", "answered after 0"]
    );
    lab.done();
}

#[test]
fn a_client_that_names_no_free_tools_decides_on_each_call() {
    let lab = Lab::new([nap("a", &[]), Turn::say("I see.")]);
    let setup = json!({"model": {"provider": "scripted", "model": "one"}});
    lab.configure(setup);
    lab.ask("r1", "go");
    assert_eq!(lab.shown()[1], "nap asking ");
    lab.heard();
    lab.machine.hold_disk();
    lab.decide(false);
    lab.decide(true);
    lab.machine.release_disk();
    let kinds = lab.heard().into_iter().map(|heard| heard["type"].clone());
    assert_eq!(kinds.collect::<Vec<_>>(), ["receipt", "status"]);
    assert_eq!(lab.shown()[1], "nap refused No.");
}

#[test]
fn a_client_sees_the_calls_that_a_call_makes() {
    let lab = Lab::new([each("a", &[&[5000], &[100, 100]]), Turn::say("Done.")]);
    lab.configure(setup(&["each", "nap"]));
    lab.ask("r1", "go");
    let calls = ["each running ", "nap running 5000\n", "nap running 100\n"];
    assert_eq!(lab.shown()[1..], calls);
    let by = |lab: &Lab| -> Vec<Option<String>> {
        let client = lab.client.borrow();
        let calls = client.items.iter().filter_map(|(_, item)| match item {
            Item::Call { by, .. } => Some(by.clone()),
            _ => None,
        });
        calls.collect()
    };
    let each = lab.client.borrow().items[1].0.clone();
    let made = [None, Some(each.clone()), Some(each)];
    assert_eq!(by(&lab), made);
    lab.pass(100);
    lab.pass(100);
    lab.pass(1000);
    let calls = [
        "each running 1 is up\n",
        "nap running 5000\n",
        "nap done slept",
    ];
    assert_eq!(lab.shown()[1..], calls);
    lab.pass(3800);
    assert_eq!(by(&lab), made);
    let end = [
        "each done all are up",
        "nap done slept",
        "nap done slept",
        "model says Done.",
        "answered after 1",
    ];
    assert_eq!(lab.shown()[1..], end);
    lab.done();
}

#[test]
fn a_client_decides_on_a_call_that_a_call_made() {
    let lab = Lab::new([each("a", &[&[]])]);
    lab.configure(setup(&["each"]));
    lab.ask("r1", "go");
    assert_eq!(lab.shown()[1..], ["each running ", "nap asking "]);
    let lab = lab.crash([Turn::say("I see.")]);
    assert_eq!(lab.shown()[1..], ["each running ", "nap asking "]);
    lab.decide(false);
    let end = [
        "each done all are up",
        "nap refused No.",
        "model says I see.",
    ];
    assert_eq!(lab.shown()[1..4], end);
}

#[test]
fn a_call_that_ended_stays_ended_for_a_client() {
    let naps: Vec<Vec<u64>> = (1..=12).map(|nap| vec![nap % 4]).collect();
    let naps: Vec<&[u64]> = naps.iter().map(Vec::as_slice).collect();
    let lab = Lab::new([each("a", &naps), Turn::say("They slept.")]);
    lab.configure(setup(&["nap", "each"]));
    lab.machine.hold_disk();
    lab.ask("r1", "go");
    for _ in 0..200 {
        lab.pass(1);
        lab.machine.finish_one_sync();
    }
    assert_eq!(lab.shown().last().unwrap(), "answered after 1");
    lab.machine.release_disk();
    lab.done();
}

#[test]
fn a_client_can_let_every_tool_run() {
    let lab = Lab::new([nap("a", &[]), Turn::say("I slept.")]);
    lab.configure(json!({"freeTools": ["*"]}));
    lab.ask("r1", "go");
    assert_eq!(lab.shown()[1..3], ["nap done slept", "model says I slept."]);
    lab.done();
}

#[test]
fn a_client_hears_why_a_command_has_no_effect() {
    let lab = Lab::new([Turn::say("Hello.")]);
    lab.heard();
    for command in [
        json!({"type": "dance"}),
        json!({"type": "hello", "protocol": VERSION}),
    ] {
        lab.send(command);
        assert_eq!(lab.heard()[0]["type"], "refused");
    }
    lab.work("w9", json!({"op": "withdraw", "originalRequest": "r9"}));
    assert_eq!(lab.heard()[0]["type"], "receipt");
    lab.ask("r1", "hi");
    assert_eq!(lab.shown()[1], "model says Hello.");

    for command in [
        json!({"type": "work", "subject": {"conversation": 1}, "request": "s1", "op": "stop"}),
        json!({"type": "hello", "protocol": 1}),
        json!({"type": "hello", "protocol": VERSION + 1}),
    ] {
        let lab = Lab::start(Machine::new(), Rc::default(), []);
        lab.send(command);
        assert_eq!(lab.heard()[0]["type"], "refused");
    }
}

#[test]
fn a_session_that_was_lost_is_not_taken_for_the_old_one() {
    let lab = Lab::new([Turn::say("Hello.")]);
    lab.ask("r1", "hi");
    lab.heard();
    let after = lab.client.borrow().after.unwrap();
    let lab = Lab::open(Machine::new(), lab.client, []);
    let why = format!(
        "This session does not contain position {after} in conversation 1. Reopen from the start or check that this is the right session file."
    );
    let ended = json!({"type": "followEnded", "subject": {"conversation": 1}, "why": why});
    let mut heard = lab.heard();
    heard.dedup();
    let lost = json!({
        "type": "lost",
        "conversation": 1,
        "after": after,
        "subject": {"conversation": 1}
    });
    assert!(heard.contains(&lost), "{heard:?}");
    assert!(heard.contains(&ended), "{heard:?}");
}

#[test]
fn a_client_can_have_a_conversation_compacted() {
    let lab = Lab::new([long(), long(), Turn::say("The fi").and_hang()]);
    lab.ask("r1", "one");
    lab.ask("r2", "two");
    let before = lab.shown();
    let compact = |lab: &Lab, request: &str| {
        lab.work(
            request,
            json!({"op": "compact", "instructions": "the numbers"}),
        );
    };
    compact(&lab, "c1");
    assert_eq!(lab.shown()[..before.len()], before);
    let now = "Manual summary goes on";
    assert_eq!(lab.shown()[before.len()..], [now]);
    lab.heard();
    let turns = [
        Turn::say("The first."),
        Turn::say("Three."),
        long(),
        long(),
        Turn::say("All."),
        Turn::say("Six."),
    ];
    let lab = lab.crash(turns);
    compact(&lab, "c1");
    let done = json!({"type": "submission", "request": "c1", "status": "done"});
    let heard = lab.heard().pop().unwrap();
    for member in ["type", "request", "status"] {
        assert_eq!(heard[member], done[member]);
    }
    let end = ["Manual summary is done", "compacted after 0"];
    assert_eq!(lab.shown()[before.len()..], end);

    for request in ["r3", "r4", "r5", "r6"] {
        lab.ask(request, "go");
    }
    let shown = lab.shown();
    let end = [
        "r6 asks go",
        "Threshold summary is done",
        "model says Six.",
        "answered after 0",
    ];
    assert_eq!(shown[shown.len() - 4..], end);
    lab.done();
}

#[test]
fn a_client_sees_what_goes_on_in_the_background() {
    let turns = [
        nap_on("a", 5000),
        Turn::say("It naps."),
        Turn::say("It is up."),
    ];
    let lab = Lab::new(turns);
    let background = |lab: &Lab| lab.client.borrow().background.join(" ");
    lab.ask("r1", "go");
    let call = {
        let client = lab.client.borrow();
        let is_call = |(_, item): &&(String, Item)| matches!(item, Item::Call { .. });
        client.items.iter().find(is_call).unwrap().0.clone()
    };
    assert_eq!(background(&lab), call);
    lab.pass(5000);
    assert_eq!(background(&lab), "");
    let end = [
        "r1 asks go",
        "nap done slept",
        "model says It naps.",
        "answered after 1",
        &format!("model hears that {call} is done"),
        "model says It is up.",
        "answered after 0",
    ];
    assert_eq!(lab.shown(), end);
    lab.done();
}

/// Whatever happens, a client that comes back after each crash sees what a new client sees.
#[test]
fn a_client_never_differs_from_a_new_one() {
    for seed in 1..=20u64 {
        let mut random = seed;
        let mut pick = |choices: u64| {
            // Numbers by Marsaglia's xorshift.
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random % choices
        };
        let script = |pick: &mut dyn FnMut(u64) -> u64| {
            let turns = (0..12).map(|turn| {
                let id = format!("call{}", pick(2));
                match pick(12) {
                    0 => Turn::think("No.").and_say("One.").and_hang(),
                    1 => Turn::think("Hm.")
                        .and_say("Two")
                        .and_fail(CallError::passing("busy")),
                    2 => Turn::say(&format!("Three, {turn}.")).and_call(
                        &id,
                        "nap",
                        json!({"steps": [900, 900]}),
                    ),
                    3 => nap(&id, &[50, 2500]),
                    4 => nap(&id, &[]).and_call("other", "nap", json!({"steps": [700]})),
                    5 => Turn::say("Four").and_fail(CallError::lasting("no")),
                    6 => each(&id, &[&[800], &[], &[50, 2500]]),
                    7 | 8 => long(),
                    9 => nap_on(&id, 1500),
                    _ => Turn::think("So.").and_say(&format!("Five, {turn}.")),
                }
            });
            turns.collect::<Vec<_>>()
        };
        let mut lab = Lab::new(script(&mut pick));
        for step in 0..40 {
            match pick(20) {
                0 | 1 => lab.ask(&format!("r{}", pick(step + 1)), "go"),
                2 => {
                    let request = format!("r{step}");
                    let content = json!([{"type": "text", "text": "and"}]);
                    lab.work(
                        request,
                        json!({"op": "submit", "content": content, "mode": "steer"}),
                    );
                }
                3 => lab.stop(),
                4 => lab.configure(setup(&[])),
                5 => lab.configure(setup(&["nap", "each"])),
                6 => lab.decide(pick(2) == 0),
                7 => {
                    let after = pick(6) as usize;
                    lab.client.borrow_mut().cut_off_after.get_or_insert(after);
                }
                8 => lab.machine.hold_disk(),
                9 => lab.machine.release_disk(),
                10 => lab = lab.crash(script(&mut pick)),
                11 => lab = lab.go_on_alone(script(&mut pick)),
                13 => {
                    for _ in 0..pick(4) {
                        lab.machine.finish_one_sync();
                    }
                }
                12 => {
                    // The client has stored more than its position says.
                    let mut client = lab.client.borrow_mut();
                    let at = pick(client.positions.len() as u64 + 1) as usize;
                    client.after = client.positions.get(at).copied();
                    drop(client);
                    lab = lab.crash(script(&mut pick));
                }
                14 => {
                    let request = format!("c{}", pick(step + 1));
                    lab.work(request, json!({"op": "compact"}));
                }
                _ => lab.pass(pick(3000)),
            }
        }
        let is_cut_off = lab.client.borrow().cut_off_after.is_some();
        if is_cut_off {
            lab = lab.crash([]);
        }
        lab.machine.release_disk();
        lab.stop();
        // What a kill cuts off would show as cut off.
        while !lab.client.borrow().background.is_empty() {
            lab.pass(1500);
            lab.stop();
        }
        lab.done();
    }
}

fn words(parts: &[Part]) -> String {
    let texts = parts.iter().map(|part| match part {
        Part::Text { text } => text.as_str(),
        Part::Image { .. } => "<image>",
    });
    texts.collect::<Vec<_>>().join(" + ")
}

/// Two messages and their answers, and the position before the second message.
fn two_exchanges() -> (Lab, EntryId) {
    let lab = Lab::new([Turn::say("One."), Turn::say("Two.")]);
    lab.ask("r1", "first");
    let before = lab.client.borrow().after.unwrap();
    lab.ask("r2", "second");
    (lab, before)
}

#[test]
fn a_fork_holds_exactly_what_came_before_it_and_asks_with_the_same_cache_key() {
    let (lab, before) = two_exchanges();
    let first = lab.conversation();
    let whole = lab.shown();
    let key = lab.model.requests()[0].cache_key().map(str::to_owned);
    assert!(key.is_some());

    let fork = json!({"after": before, "fork": true});
    let lab = lab.open_other(&first, fork, [Turn::say("Three.")]);
    let forked = lab.conversation();
    assert_ne!(forked, first);
    assert_eq!(lab.shown(), Vec::<String>::new());
    lab.ask("r2", "third");
    assert_eq!(lab.asked(), ["first", "One.", "third"]);
    assert_eq!(lab.model.requests()[0].cache_key(), key.as_deref());

    let lab = lab.open_other(&forked, json!({}), []);
    let of_fork = [
        &whole[..3],
        &["r2 asks third", "model says Three.", "answered after 0"].map(String::from),
    ]
    .concat();
    assert_eq!(lab.shown(), of_fork);
    let lab = lab.open_other(&first, json!({}), [Turn::say("Four.")]);
    assert_eq!(lab.shown(), whole);
    lab.ask("r4", "fourth");
    assert_eq!(lab.asked(), ["first", "One.", "second", "Two.", "fourth"]);
    assert_eq!(lab.model.requests()[0].cache_key(), key.as_deref());
}

#[test]
fn a_client_can_fork_before_each_message_also_one_that_waited() {
    let lab = Lab::new([nap("a", &[100]), Turn::say("One."), Turn::say("Two.")]);
    lab.ask("r1", "first");
    lab.ask("r2", "second");
    lab.client.borrow_mut().types.clear();
    lab.pass(100);
    let first = lab.conversation();
    let positions = lab.client.borrow().positions.clone();
    let second = lab
        .client
        .borrow()
        .items
        .iter()
        .find(|(_, item)| line(item) == "r2 asks second")
        .map(|(id, _)| number(id));
    let before = positions
        .into_iter()
        .rfind(|position| position.0 < second.unwrap())
        .unwrap();
    let lab = lab.open_other(
        &first,
        json!({"after": before, "fork": true}),
        [Turn::say("Three.")],
    );
    lab.ask("r3", "third");
    assert_eq!(lab.asked(), ["first", "", "slept", "One.", "third"]);
}

#[test]
fn the_work_of_a_conversation_goes_on_when_another_one_is_created() {
    let lab = Lab::new([Turn::say("One."), nap_on("a", 9000), nap("b", &[9000])]);
    lab.ask("r1", "first");
    let before = lab.client.borrow().after.unwrap();
    lab.ask("r2", "second");
    lab.ask("r3", "waits");
    let first = lab.conversation();
    let fork = json!({"after": before, "fork": true});
    // Creating a fork does NOT call stop_others: the first conversation keeps its work.
    let lab = lab.open_other(&first, fork, [Turn::say("Three.")]);
    lab.ask("r4", "third");
    assert_eq!(lab.asked(), ["first", "One.", "third"]);

    // Returning to the first conversation sees its work was never forcibly aborted by the fork.
    let lab = lab.open_other(&first, json!({}), [Turn::say("Four.")]);
    let shown = lab.shown();
    assert!(!shown.contains(&"aborted after 2".to_owned()), "{shown:?}");
}

#[test]
fn a_fork_hears_of_what_ran_in_the_background_at_its_position() {
    for (rests, ended) in [(1000, false), (9000, true)] {
        let turns = [
            nap_on("a", 5000),
            Turn::say("It naps."),
            Turn::say("Two."),
            Turn::say("It is up."),
        ];
        let lab = Lab::new(turns);
        lab.ask("r1", "first");
        let before = lab.client.borrow().after.unwrap();
        lab.ask("r2", "second");
        lab.pass(rests);
        assert_eq!(lab.client.borrow().background.is_empty(), ended);
        let first = lab.conversation();
        let fork = json!({"after": before, "fork": true});
        let after_fork = if ended {
            vec![Turn::say("Three.")]
        } else {
            // The parent root's background task keeps running because profile serving never calls
            // `stop_others`, so it wakes the parent once its 5 s nap finishes; the fork stays idle.
            vec![Turn::say("Parent woke."), Turn::say("Three.")]
        };
        let lab = lab.open_other(&first, fork, after_fork);
        lab.pass(20_000);
        assert_eq!(lab.model.requests().len(), usize::from(!ended));
        lab.ask("r3", "third");
        let asked = lab.asked();
        assert_eq!(asked[..4], ["first", "", "slept", "It naps."]);
        assert!(asked[4].contains("does not run any more"), "{asked:?}");
        assert_eq!(asked[5..], ["third"]);
    }
}

#[test]
fn a_question_beside_a_compacted_conversation_has_the_tools_too() {
    let turns = [
        long(),
        long(),
        Turn::say("The summary."),
        Turn::say("Aside."),
    ];
    let lab = Lab::new(turns);
    lab.ask("r1", "one");
    lab.ask("r2", "two");
    lab.work("c1", json!({"op": "compact"}));
    lab.work(
        "q1",
        json!({"op": "askBeside", "question": "What was that?"}),
    );
    let requests = lab.model.requests();
    let setup = |at: usize| attnx_models::Setup::of(&requests[at].messages);
    assert!(!setup(0).tools.is_empty());
    assert_eq!(setup(3), setup(0));
}

#[test]
fn a_fork_needs_a_position_that_the_conversation_holds() {
    let (lab, _) = two_exchanges();
    let first = lab.conversation();
    let lab = lab.open_other(&first, json!({"fork": true, "after": 9999}), []);
    let lost = json!({
        "type": "lost",
        "conversation": first,
        "after": 9999,
        "subject": {"conversation": first}
    });
    assert!(lab.heard().contains(&lost));
    let lab = lab.open_other(&json!(9999), json!({}), []);
    let lost = json!({
        "type": "lost",
        "conversation": 9999,
        "subject": {"conversation": 9999}
    });
    assert!(lab.heard().contains(&lost));
}

#[test]
fn a_fork_whose_session_was_lost_is_lost_and_not_only_refused() {
    let (lab, before) = two_exchanges();
    let first = lab.conversation();
    let lab = lab.open_other(&first, json!({"after": before, "fork": true}), []);
    let forked = lab.conversation();
    // Follow on empty session emits Lost.
    let new = Lab::start(Machine::new(), Rc::default(), []);
    new.send(json!({"type": "hello", "protocol": VERSION}));
    new.send(json!({
        "type": "follow",
        "conversation": forked,
        "after": before,
        "setup": setup(&[]),
    }));
    let lost = json!({
        "type": "lost",
        "conversation": forked,
        "after": before,
        "subject": {"conversation": forked}
    });
    assert!(new.heard().contains(&lost));
    // Create with fork on empty session also emits Lost.
    let new = Lab::start(Machine::new(), Rc::default(), []);
    new.send(json!({"type": "hello", "protocol": VERSION}));
    new.send(json!({
        "type": "create",
        "request": "fork-lost",
        "setup": setup(&[]),
        "fork": {"from": forked, "after": before},
    }));
    assert!(new.heard().contains(&lost));
}

fn used(input: u64, cache_read: u64) -> Usage {
    Usage {
        input,
        cache_read,
        ..Usage::default()
    }
}

#[test]
fn a_question_beside_the_conversation_changes_nothing_in_it() {
    let turns = [
        Turn::say("One."),
        nap("a", &[100]).using(used(1, 2)),
        Turn::say("Aside.").using(used(10, 20)),
        Turn::say("Two."),
    ];
    let lab = Lab::new(turns);
    lab.ask("r1", "first");
    let (shown, after) = (lab.shown(), lab.client.borrow().after);
    lab.heard();
    lab.work(
        "q1",
        json!({"op": "askBeside", "question": "What was that?"}),
    );
    let answer = json!({
        "type": "beside", "request": "q1", "status": "answered", "text": "Aside.",
        "usage": used(11, 22),
    });
    assert_eq!(lab.heard(), [answer]);
    assert_eq!((lab.shown(), lab.client.borrow().after), (shown, after));
    {
        let requests = lab.model.requests();
        let [asked, beside, again] = &requests[..] else {
            panic!("{requests:?}");
        };
        // All that came before is the same, the tools included, so the provider's cache has it.
        assert_eq!(beside.messages[..asked.messages.len()], asked.messages);
        assert_eq!(
            (beside.cache_key(), &beside.model, &beside.effort),
            (asked.cache_key(), &asked.model, &asked.effort)
        );
        assert_eq!(again.messages[..beside.messages.len()], beside.messages);
    }
    let refused = "Answer this in words. No tool runs for it.";
    assert_eq!(
        lab.asked()[2..],
        [&format!("What was that? + {refused}"), "", refused]
    );
    lab.ask("r2", "second");
    assert_eq!(lab.asked(), ["first", "One.", "second"]);
    lab.done();
}

#[test]
fn a_client_hears_why_a_question_beside_the_conversation_has_no_answer() {
    let failure = Turn::default().and_fail(CallError::lasting("no more credit"));
    let lab = Lab::new([
        Turn::say("One."),
        nap("a", &[100]).using(used(1, 2)),
        failure,
    ]);
    let ask = json!({"op": "askBeside", "question": "What was that?"});
    lab.heard();
    lab.work("q1", ask.clone());
    let failed = |why, usage: Usage| {
        json!({
            "type": "beside", "request": "q1", "status": "failed", "why": why,
            "usage": usage,
        })
    };
    assert_eq!(
        lab.heard(),
        [failed("The conversation is empty.", used(0, 0))]
    );
    lab.ask("r1", "first");
    lab.heard();
    lab.work("q1", ask);
    assert_eq!(lab.heard(), [failed("no more credit", used(1, 2))]);
    lab.done();
}

#[test]
fn a_conversation_goes_on_while_the_model_answers_beside_it() {
    let busy = Turn::default().and_fail(CallError::passing("busy"));
    let lab = Lab::new([
        Turn::say("One."),
        busy,
        Turn::say("Two."),
        Turn::say("Aside."),
    ]);
    lab.ask("r1", "first");
    lab.work(
        "q1",
        json!({"op": "askBeside", "question": "What was that?"}),
    );
    lab.ask("r2", "second");
    assert_eq!(lab.shown()[4], "model says Two.");
    lab.heard();
    lab.pass(2000);
    let answer = json!({
        "type": "beside", "request": "q1", "status": "answered", "text": "Aside.",
        "usage": used(0, 0),
    });
    assert_eq!(lab.heard(), [answer]);
}

#[test]
fn a_client_hears_the_skills_when_they_change() {
    use std::collections::HashMap;

    let skill = |name: &str, description: &str| Skill {
        name: name.into(),
        description: description.into(),
    };
    let catalog = Rc::new(RefCell::new(HashMap::from([
        (
            Some("/a".to_owned()),
            vec![skill("tea", "Steeps tea"), skill("odd", "")],
        ),
        (Some("/b".to_owned()), vec![skill("bake", "Bakes bread")]),
        (Some("/empty".to_owned()), Vec::new()),
    ])));
    let provider = {
        let catalog = catalog.clone();
        move || -> Box<dyn Fn(&Settings) -> SkillList> {
            let catalog = catalog.clone();
            Box::new(move |settings: &Settings| {
                let found = catalog
                    .borrow()
                    .get(&settings.cwd)
                    .cloned()
                    .unwrap_or_default();
                futures::future::ready(found).boxed_local()
            })
        }
    };
    let with_cwd = |cwd: &str, instructions: Option<&str>| {
        json!({
            "cwd": cwd,
            "model": {"provider": "scripted", "model": "one"},
            "instructions": instructions,
            "freeTools": ["nap"],
        })
    };

    let lab = Lab::start_with(
        Machine::new(),
        Rc::default(),
        [Turn::say("One."), Turn::say("Two."), Turn::say("Three.")],
        Some(provider()),
    );
    lab.send(json!({"type": "hello", "protocol": VERSION}));
    lab.send(json!({
        "type": "follow",
        "conversation": 1,
        "setup": with_cwd("/a", None),
    }));
    // Skills come right after Ready (each message is delivered twice to Client::take).
    assert_eq!(
        lab.client.borrow().types[..4],
        ["ready", "ready", "skills", "skills"]
    );
    let heard = lab.heard();
    assert_eq!(heard[0]["type"], "ready");
    assert_eq!(
        heard[1],
        json!({
            "type": "skills",
            "skills": [{"name": "tea", "description": "Steeps tea"}, {"name": "odd"}],
        })
    );

    // Unchanged Configure suppresses duplicate Skills.
    lab.client.borrow_mut().types.clear();
    lab.configure(with_cwd("/a", Some("Be brief.")));
    assert_eq!(lab.client.borrow().types, Vec::<String>::new());
    assert_eq!(lab.heard(), Vec::<Value>::new());

    // Configure changing cwd emits updated Skills.
    lab.configure(with_cwd("/b", None));
    assert_eq!(lab.client.borrow().types, ["skills", "skills"]);
    assert_eq!(
        lab.heard(),
        [json!({
            "type": "skills",
            "skills": [{"name": "bake", "description": "Bakes bread"}],
        })]
    );

    // Switching to an empty cwd emits an empty list, and repeating it emits nothing.
    lab.client.borrow_mut().types.clear();
    lab.configure(with_cwd("/empty", None));
    assert_eq!(lab.client.borrow().types, ["skills", "skills"]);
    assert_eq!(lab.heard(), [json!({"type": "skills", "skills": []})]);
    lab.client.borrow_mut().types.clear();
    lab.configure(with_cwd("/empty", Some("Again")));
    assert_eq!(lab.client.borrow().types, Vec::<String>::new());

    // A run ending with unchanged skills emits no duplicate Skills.
    lab.configure(with_cwd("/b", None));
    lab.heard();
    lab.client.borrow_mut().types.clear();
    lab.ask("r1", "first");
    assert!(
        !lab.client
            .borrow()
            .types
            .iter()
            .any(|kind| kind == "skills"),
        "{:?}",
        lab.client.borrow().types
    );
    lab.heard();

    // A run ending after skills change emits the new list before idle Status.
    catalog.borrow_mut().insert(
        Some("/b".to_owned()),
        vec![
            skill("bake", "Bakes sourdough"),
            skill("brew", "Brews coffee"),
        ],
    );
    lab.client.borrow_mut().types.clear();
    lab.ask("r2", "second");
    let types = lab.client.borrow().types.clone();
    let skills_at: Vec<_> = types
        .iter()
        .enumerate()
        .filter_map(|(at, kind)| (kind == "skills").then_some(at))
        .collect();
    assert_eq!(skills_at.len(), 2, "{types:?}");
    let last_position = types.iter().rposition(|kind| kind == "position").unwrap();
    let last_status = types.iter().rposition(|kind| kind == "status").unwrap();
    assert!(
        last_position < skills_at[0] && skills_at[1] < last_status,
        "{types:?}"
    );
    let heard = lab.heard();
    let updated = heard
        .iter()
        .filter(|message| message["type"] == "skills")
        .collect::<Vec<_>>();
    assert_eq!(
        updated,
        [&json!({
            "type": "skills",
            "skills": [
                {"name": "bake", "description": "Bakes sourdough"},
                {"name": "brew", "description": "Brews coffee"},
            ],
        })]
    );

    // Another run without skill changes suppresses duplicates again.
    lab.client.borrow_mut().types.clear();
    lab.ask("r3", "third");
    assert!(
        !lab.client
            .borrow()
            .types
            .iter()
            .any(|kind| kind == "skills"),
        "{:?}",
        lab.client.borrow().types
    );

    // Reopening after a crash re-emits current skills right after Ready.
    let after = lab.client.borrow().after;
    lab.machine.crash();
    lab.machine.release_disk();
    let reopened = Lab::start_with(lab.machine, Rc::default(), [], Some(provider()));
    reopened.send(json!({"type": "hello", "protocol": VERSION}));
    reopened.send(json!({
        "type": "follow",
        "conversation": 1,
        "after": after,
        "setup": with_cwd("/b", None),
    }));
    assert_eq!(
        reopened.client.borrow().types[..4],
        ["ready", "ready", "skills", "skills"]
    );
    assert_eq!(
        reopened.heard()[1],
        json!({
            "type": "skills",
            "skills": [
                {"name": "bake", "description": "Bakes sourdough"},
                {"name": "brew", "description": "Brews coffee"},
            ],
        })
    );
}
