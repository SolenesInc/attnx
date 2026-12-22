//! What a host can rely on: runs, tools, messages that wait, retries, crashes and aborts.

#[path = "../../attnx-sqlite/tests/host/mod.rs"]
mod machine;

use std::cell::RefCell;
use std::rc::Rc;

use attnx_agent::*;
use attnx_kernel::{
    Clock, Delivery, EntryId, EntryRecord, InputProgress, NewEntry, SessionError, SubmissionId,
    SubmissionProgress, Unanswered,
};
use attnx_models::*;
use attnx_telemetry::{Event, ModelCallEnd, Resumed, RunEnd, Telemetry, ToolCallEnd};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use machine::Host as Machine;
use serde::Deserialize;
use serde_json::json;

/// An agent on a machine whose disk and clock the test controls, with a scripted model.
struct Lab {
    machine: Machine,
    agent: Agent,
    model: Rc<Scripted>,
    record: Record,
}

/// What the tools and the telemetry of all processes saw.
#[derive(Clone, Default)]
struct Record {
    tools: Rc<RefCell<Vec<String>>>,
    events: Rc<RefCell<Vec<Event>>>,
}

impl Lab {
    fn new(turns: impl IntoIterator<Item = Turn>) -> Self {
        let lab = Lab::open(Machine::new(), Record::default(), turns);
        lab.configure(|settings| settings.model = Some("scripted/one".parse().unwrap()));
        lab
    }

    fn open(machine: Machine, record: Record, turns: impl IntoIterator<Item = Turn>) -> Self {
        let model = Rc::new(Scripted::new(turns));
        let host = Host::default()
            .provider(model.clone())
            .section(Section::new("style", |_| "Be brief.".into()))
            .telemetry(Telemetry::to({
                let events = record.events.clone();
                move |event| events.borrow_mut().push(event)
            }));
        let host = ["echo", "nap", "look"]
            .into_iter()
            .fold(host, |host, name| {
                host.tool(Bench {
                    name,
                    clock: Rc::new(machine.clock()),
                    log: record.tools.clone(),
                })
            });
        let agent = Agent::open(machine.storage(), machine.clock(), host);
        let agent = machine.run(agent).unwrap();
        machine.spawn({
            let runner = agent.runner().clone();
            async move { drop(runner.serve().await) }
        });
        Lab {
            machine,
            agent,
            model,
            record,
        }
    }

    /// The process is killed, and a new one starts with the rest of the script.
    fn crash(self, turns: impl IntoIterator<Item = Turn>) -> Self {
        let Lab {
            machine, record, ..
        } = self;
        let said = record.tools.borrow().len();
        machine.crash();
        // What a future does when it is dropped, a killed process does not do.
        record.tools.borrow_mut().truncate(said);
        Lab::open(machine, record, turns)
    }

    fn chat(&self) -> Conversation {
        self.agent.root()
    }

    fn configure(&self, change: impl FnOnce(&mut Settings)) {
        self.machine.run(self.chat().configure(change)).unwrap();
    }

    fn send(&self, input: Input) -> SubmissionId {
        let id = self.machine.run(self.chat().submit(input)).unwrap();
        self.machine.work();
        id
    }

    fn say(&self, text: &str) -> SubmissionId {
        self.send(Input::text(text))
    }

    fn pass(&self, milliseconds: u64) {
        self.machine.pass(milliseconds);
    }

    fn live(&self) -> Live {
        let live = self.machine.run(self.chat().watch().next()).unwrap();
        live.unwrap_or_default()
    }

    fn entries(&self) -> Vec<EntryRecord> {
        self.machine.run(self.chat().entries(None)).unwrap()
    }

    fn fork(&self, at: EntryId) -> Conversation {
        let parent = self.chat().id();
        let session = self.agent.session();
        let fork = session.commit(async |tx| tx.fork_conversation(parent, at, None).await);
        let fork: Result<_, SessionError> = self.machine.run(fork);
        self.agent.conversation(fork.unwrap())
    }

    /// The conversation as a person would read it.
    fn transcript(&self) -> Vec<String> {
        let entries = self.entries().into_iter();
        let messages = entries.flat_map(|entry| entry.model.unwrap_or_default());
        messages
            .map(|message| line(&serde_json::from_value(message).unwrap()))
            .collect()
    }

    /// What the model saw in its last request.
    fn seen(&self) -> Vec<String> {
        let requests = self.model.requests();
        requests.last().unwrap().messages.iter().map(line).collect()
    }

    /// Why the submission has no answer.
    fn why(&self, id: SubmissionId) -> (String, Option<String>) {
        let waiting = self.chat().wait_for(id).now_or_never();
        match waiting
            .expect("the submission has settled")
            .unwrap()
            .progress
        {
            SubmissionProgress::Input(InputProgress::Unanswered {
                why: Unanswered { reason, detail },
                ..
            }) => (reason, detail.map(|detail| detail.as_str().unwrap().into())),
            other => panic!("{other:?}"),
        }
    }

    fn answer(&self, id: SubmissionId) -> String {
        let waiting = self.chat().wait_for(id).now_or_never();
        let SubmissionProgress::Input(InputProgress::Done { answer, .. }) = waiting
            .expect("the submission has settled")
            .unwrap()
            .progress
        else {
            panic!("the submission has no answer");
        };
        let entry = self.entries().into_iter().find(|entry| entry.id == answer);
        line(&serde_json::from_value(entry.unwrap().model.unwrap()[0].clone()).unwrap())
    }

    fn events(&self) -> Vec<Event> {
        let events = self.record.events.take().into_iter();
        events
            .filter(|event| !matches!(event, Event::Stored { .. }))
            .collect()
    }
}

/// What the events say of the runs that began and ended.
fn runs(lab: &Lab) -> Vec<String> {
    let events = lab.events().into_iter();
    let runs = events.filter_map(|event| match event {
        Event::RunStarted { .. } => Some("started".into()),
        Event::RunEnded { end, .. } => Some(json!(end).as_str().unwrap().into()),
        _ => None,
    });
    runs.collect()
}

fn line(message: &Message) -> String {
    let parts = |parts: &[Part]| {
        let texts = parts.iter().map(|part| match part {
            Part::Text { text } => text.as_str(),
            Part::Image { .. } => "<image>",
        });
        texts.collect::<Vec<_>>().join(" + ")
    };
    match message {
        Message::System(change) => {
            let sections = change.sections.iter();
            let sections = sections
                .map(|(name, text)| format!("{name}={}", text.as_deref().unwrap_or("gone")));
            let tools = change
                .tools_added
                .iter()
                .map(|tool| format!("+{}", tool.name));
            let gone = change
                .tools_removed
                .iter()
                .map(|tool| format!("-{}", tool.name));
            let all: Vec<String> = sections.chain(tools).chain(gone).collect();
            format!("system {}", all.join(" "))
        }
        Message::User(user) => format!("user {}", parts(&user.content)),
        Message::Assistant(answer) => {
            let blocks = answer.content.iter().map(|block| match block {
                Block::Text { text, .. } => text.clone(),
                Block::Thinking { thinking, .. } => format!("({thinking})"),
                Block::ToolCall(call) => format!("{}#{}", call.name, call.id),
            });
            let blocks = blocks.collect::<Vec<_>>().join(" ");
            match answer.stop_reason {
                StopReason::Stop | StopReason::ToolUse => format!("model {blocks}"),
                other => format!("model {blocks} [{other:?}]"),
            }
        }
        Message::ToolResult(result) => {
            let error = if result.is_error { " error" } else { "" };
            format!(
                "tool#{}{error} {}",
                result.tool_call_id,
                parts(&result.content)
            )
        }
    }
}

const SYSTEM: &str = "system style=Be brief. +echo +nap +look";

/// A tool whose arguments say what it does. `look` can run again after a crash.
struct Bench {
    name: &'static str,
    clock: Rc<dyn Clock>,
    log: Rc<RefCell<Vec<String>>>,
}

#[derive(Deserialize)]
struct Order {
    text: String,
    /// How long the tool takes.
    #[serde(default)]
    takes: u64,
}

struct Ending<'a>(&'a Bench, String);

impl Drop for Ending<'_> {
    fn drop(&mut self) {
        self.0.log.borrow_mut().push(format!("{} stopped", self.1));
    }
}

impl Tool for Bench {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: "Says something, after some time.".into(),
            parameters: json!({"type": "object"}),
        }
    }

    fn can_repeat(&self) -> bool {
        self.name == "look"
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let Order { text, takes } = call.arguments()?;
            let ending = Ending(self, text.clone());
            self.log.borrow_mut().push(format!("{text} began"));
            if takes > 0 {
                call.put_out(&format!("{text} so far\n"));
                self.clock.sleep_until(self.clock.now() + takes).await;
            }
            std::mem::forget(ending);
            match text.as_str() {
                "bad" => Err(ToolError::Failed("it broke".into())),
                _ => Ok(ToolOutput::text(text)),
            }
        }
        .boxed_local()
    }
}

fn call(id: &str, text: &str) -> Turn {
    Turn::call(id, "echo", json!({"text": text}))
}

fn nap(id: &str, text: &str, takes: u64) -> Turn {
    Turn::call(id, "nap", json!({"text": text, "takes": takes}))
}

#[test]
fn a_message_gets_an_answer() {
    let lab = Lab::new([Turn::say("Hello.")]);
    let id = lab.say("hi");
    assert_eq!(lab.answer(id), "model Hello.");
    assert_eq!(lab.transcript(), ["user hi", SYSTEM, "model Hello."]);
    assert_eq!(lab.live(), Live::default());
}

#[test]
fn a_model_sees_the_result_of_each_call_in_the_order_of_its_calls() {
    let turn = nap("a", "one", 300).and_call("b", "nap", json!({"text": "two", "takes": 100}));
    let lab = Lab::new([turn, Turn::say("Both.")]);
    let id = lab.say("go");
    assert_eq!(*lab.record.tools.borrow(), ["one began", "two began"]);
    lab.pass(100);
    lab.pass(200);
    assert_eq!(lab.answer(id), "model Both.");
    let calls = "model nap#a nap#b";
    let (one, two) = ("tool#a one", "tool#b two");
    assert_eq!(lab.seen(), ["user go", SYSTEM, calls, one, two]);
    let stored = ["user go", SYSTEM, calls, two, one, "model Both."];
    assert_eq!(lab.transcript(), stored);
}

#[test]
fn a_call_that_cannot_run_or_fails_tells_the_model_why() {
    let turn = call("a", "bad")
        .and_call("b", "fly", json!({}))
        .and_call("c", "echo", json!({"words": 3}))
        .and_call("d", "echo", json!("cut o"));
    let lab = Lab::new([turn, Turn::say("Oh.")]);
    lab.say("go");
    assert_eq!(
        lab.seen()[3..],
        [
            "tool#a error it broke",
            "tool#b error There is no tool fly.",
            "tool#c error The arguments of echo are wrong: missing field `text`",
            "tool#d error no JSON object: \"cut o\"",
        ]
    );
}

#[test]
fn a_steer_joins_the_run_after_its_tools_and_a_follow_up_gets_its_own_answer() {
    let lab = Lab::new([
        nap("a", "one", 100),
        Turn::say("Done, and done."),
        Turn::say("Later."),
        Turn::say("Last."),
    ]);
    let first = lab.say("go");
    let later = lab.say("later");
    let last = lab.say("last");
    let steer = lab.send(Input::text("also this").steer());
    let steer_too = lab.send(Input::text("and that").steer());
    lab.pass(100);
    for id in [first, steer, steer_too] {
        assert_eq!(lab.answer(id), "model Done, and done.");
    }
    assert_eq!(lab.answer(later), "model Later.");
    assert_eq!(lab.answer(last), "model Last.");
    let expected = [
        "user go",
        SYSTEM,
        "model nap#a",
        "tool#a one",
        "user also this",
        "user and that",
        "model Done, and done.",
        "user later",
        "model Later.",
        "user last",
        "model Last.",
    ];
    assert_eq!(lab.transcript(), expected);
}

#[test]
fn an_input_that_is_sent_again_is_taken_once() {
    let lab = Lab::new([Turn::say("Hello.")]);
    let first = lab.send(Input::text("hi").request_id("r-1"));
    assert_eq!(lab.send(Input::text("hi").request_id("r-1")), first);
    let lab = lab.crash([]);
    assert_eq!(lab.send(Input::text("hi").request_id("r-1")), first);
    assert_eq!(lab.transcript(), ["user hi", SYSTEM, "model Hello."]);
}

#[test]
fn a_message_that_waits_can_be_taken_back() {
    let lab = Lab::new([nap("a", "one", 100), Turn::say("Done.")]);
    let first = lab.say("go");
    let second = lab.say("no, wait");
    let withdrawn = lab.machine.run(lab.chat().withdraw(second)).unwrap();
    assert_eq!(withdrawn.unwrap().content, [Part::text("no, wait")]);
    assert_eq!(lab.machine.run(lab.chat().withdraw(first)), Ok(None));
    lab.pass(100);
    assert_eq!(lab.why(second).0, "withdrawn");
    assert_eq!(lab.answer(first), "model Done.");
}

#[test]
fn a_call_that_failed_is_made_again_after_a_wait_that_doubles() {
    let busy = || Turn::say("Hel").and_fail(CallError::passing("busy"));
    let lab = Lab::new([busy(), busy(), busy(), Turn::say("Hello.")]);
    let id = lab.say("hi");
    let retry = |from, at| {
        let error = "busy".into();
        Some(Retry { from, at, error })
    };
    assert_eq!(lab.live().attempt.unwrap().retry, retry(0, 2000));
    lab.pass(1999);
    assert_eq!(lab.model.requests().len(), 1);
    lab.pass(1);
    assert_eq!(lab.live().attempt.unwrap().retry, retry(2000, 6000));
    lab.pass(4000);
    lab.pass(8000);
    assert_eq!(lab.answer(id), "model Hello.");
    let failed = "model Hel [Error]";
    let expected = ["user hi", SYSTEM, failed, failed, failed, "model Hello."];
    assert_eq!(lab.transcript(), expected);
    assert_eq!(lab.seen(), ["user hi", SYSTEM]);
}

#[test]
fn an_answer_whose_calls_cannot_be_told_apart_is_made_again() {
    let twins = nap("a", "one", 100).and_call("a", "nap", json!({}));
    let lab = Lab::new([twins, Turn::say("Done.")]);
    let id = lab.say("go");
    let retry = lab.live().attempt.unwrap().retry.unwrap();
    assert_eq!(retry.error, "the model gave two calls the ID a");
    assert!(lab.live().tools.is_empty());
    lab.pass(2000);
    assert_eq!(lab.answer(id), "model Done.");
}

#[test]
fn a_run_fails_when_no_retry_can_help() {
    let after = |retry_after| {
        let message = "no".into();
        Turn::default().and_fail(CallError {
            message,
            retry_after,
        })
    };
    let hopeless = Lab::new([after(None)]);
    let too_long = Lab::new([after(Some(60_001))]);
    let too_often = Lab::new([
        after(Some(5000)),
        after(Some(0)),
        after(Some(0)),
        after(Some(0)),
    ]);
    let ids = [&hopeless, &too_long, &too_often].map(|lab| lab.say("hi"));
    for wait in [5000, 4000, 8000] {
        too_often.pass(wait);
    }
    for (lab, id) in [hopeless, too_long, too_often].into_iter().zip(ids) {
        assert_eq!(lab.why(id), ("modelError".into(), Some("no".into())));
        let failure = lab.live().failure.unwrap();
        assert_eq!(failure.reason, RunEnd::ModelError);
        assert_eq!(failure.detail.as_deref(), Some("no"));
    }
}

#[test]
fn a_failed_run_can_go_on_with_a_message_that_waits() {
    let lab = Lab::new([
        nap("a", "one", 100),
        Turn::default().and_fail(CallError::lasting("no money")),
        Turn::say("Done."),
    ]);
    lab.say("go");
    let next = lab.say("next");
    lab.pass(100);
    assert_eq!(lab.live().failure.unwrap().detail.unwrap(), "no money");
    lab.machine.run(lab.chat().go_on()).unwrap();
    lab.machine.work();
    assert_eq!(lab.answer(next), "model Done.");
    let expected = ["user go", SYSTEM, "model nap#a", "tool#a one", "user next"];
    assert_eq!(lab.seen(), expected);
}

#[test]
fn a_run_needs_a_model_and_something_to_answer() {
    let lab = Lab::new([Turn::say("Hello.")]);
    lab.configure(|settings| settings.model = None);
    let id = lab.say("hi");
    assert_eq!(lab.why(id).0, "noModel");
    lab.configure(|settings| settings.model = Some("nobody/two".parse().unwrap()));
    lab.machine.run(lab.chat().go_on()).unwrap();
    lab.machine.work();
    let detail = "There is no provider nobody for the model two.";
    assert_eq!(lab.live().failure.unwrap().detail.unwrap(), detail);
    lab.configure(|settings| settings.model = Some("scripted/two".parse().unwrap()));
    lab.machine.run(lab.chat().go_on()).unwrap();
    lab.machine.work();
    assert_eq!(lab.transcript(), ["user hi", SYSTEM, "model Hello."]);
    lab.machine.run(lab.chat().go_on()).unwrap();
    lab.machine.work();
    assert_eq!(lab.live().failure.unwrap().reason, RunEnd::NothingToAnswer);
}

#[test]
fn a_model_hears_of_new_instructions_and_tools() {
    let machine = Machine::new();
    let open = |sections: &[(&'static str, &'static str)], tools: &[&'static str]| {
        let model = Rc::new(Scripted::new([Turn::say("Yes.")]));
        let mut host = Host::default().provider(model.clone());
        for (name, text) in sections.iter().copied() {
            host = host.section(Section::new(name, move |settings| {
                text.replace("CWD", settings.cwd.as_deref().unwrap_or("nowhere"))
            }));
        }
        for name in tools.iter().copied() {
            let clock = Rc::new(machine.clock());
            let log = Rc::default();
            host = host.tool(Bench { name, clock, log });
        }
        let agent = machine
            .run(Agent::open(machine.storage(), machine.clock(), host))
            .unwrap();
        machine.run(async {
            let chat = agent.root();
            let configured = chat.configure(|settings| {
                settings.model = Some("scripted/one".parse().unwrap());
                settings.cwd = Some("/work".into());
            });
            configured.await.unwrap();
            chat.submit(Input::text("ready?")).await.unwrap();
            agent.runner().drive().await.unwrap();
            agent.session().close().await.unwrap();
        });
        let requests = model.requests();
        requests[0].messages.iter().map(line).collect::<Vec<_>>()
    };
    let first = open(&[("a", "in CWD"), ("b", "two")], &["echo", "nap"]);
    assert_eq!(first[1], "system a=in /work b=two +echo +nap");
    let second = open(&[("a", "in CWD"), ("c", "three")], &["nap", "look"]);
    assert_eq!(second[4..], ["system b=gone c=three +look -echo"]);
    let third = open(&[("a", "in CWD"), ("c", "three")], &["nap", "look"]);
    assert_eq!(third.len(), 7);
}

#[test]
fn an_answer_shows_while_it_streams_in_and_a_crash_loses_no_more_than_a_second_of_it() {
    let lab = Lab::new([Turn::say("Hel").and_hang()]);
    lab.say("hi");
    let shown = |lab: &Lab| {
        lab.live()
            .attempt
            .unwrap()
            .message
            .map(|message| message.text())
    };
    assert_eq!(shown(&lab).as_deref(), Some("Hel"));
    let lab = lab.crash([Turn::say("Hello there.").and_hang()]);
    assert_eq!(lab.live().attempt.unwrap().message, None);
    lab.pass(2000);
    assert_eq!(shown(&lab).as_deref(), Some("Hello there."));
    lab.pass(1000);
    let lab = lab.crash([Turn::say("Hello.")]);
    lab.pass(4000);
    let expected = [
        "user hi",
        SYSTEM,
        "model Hello there. [Aborted]",
        "model Hello.",
    ];
    assert_eq!(lab.transcript(), expected);
    assert_eq!(lab.seen(), ["user hi", SYSTEM]);
}

#[test]
fn a_quiet_run_writes_nothing() {
    let lab = Lab::new([Turn::say("Hel").and_hang()]);
    lab.say("hi");
    lab.pass(1000);
    let syncs = lab.machine.syncs();
    for _ in 0..10 {
        lab.pass(1000);
    }
    assert_eq!(lab.machine.syncs(), syncs);
}

#[test]
fn an_answer_that_crashes_cut_off_too_often_ends_the_run() {
    let mut lab = Lab::new([Turn::say("a").and_hang()]);
    let id = lab.say("hi");
    for wait in [2000, 4000, 8000] {
        lab = lab.crash([Turn::say("a").and_hang()]);
        lab.pass(wait);
    }
    let lab = lab.crash([]);
    assert_eq!(lab.why(id).0, "interrupted");
}

#[test]
fn an_answer_that_a_close_cut_off_starts_again_at_once() {
    let lab = Lab::new([Turn::say("Hel").and_hang()]);
    let id = lab.say("hi");
    lab.machine.run(lab.agent.session().close()).unwrap();
    let lab = lab.crash([Turn::say("Hello.")]);
    assert_eq!(lab.answer(id), "model Hello.");
}

#[test]
fn a_tool_that_a_crash_cut_off_does_not_run_again_and_the_model_hears_of_it() {
    let lab = Lab::new([nap("a", "one", 5000)]);
    let id = lab.say("go");
    lab.pass(1000);
    let lab = lab.crash([Turn::say("I see.")]);
    assert_eq!(*lab.record.tools.borrow(), ["one began"]);
    assert_eq!(lab.answer(id), "model I see.");
    let interrupted = "tool#a error one so far\n + nap was interrupted, because the process that ran \
                       it ended. It may have done a part of its work, or all of it, and it does not \
                       run again by itself.";
    assert_eq!(lab.seen()[3], interrupted);
}

#[test]
fn a_tool_that_only_looks_runs_again_after_a_crash() {
    let turn = Turn::call("a", "look", json!({"text": "one", "takes": 5000}));
    let lab = Lab::new([turn]);
    let id = lab.say("go");
    let lab = lab.crash([Turn::say("Fine.")]);
    lab.pass(5000);
    assert_eq!(*lab.record.tools.borrow(), ["one began", "one began"]);
    assert_eq!(lab.answer(id), "model Fine.");
    assert_eq!(lab.seen()[3], "tool#a one");
}

#[test]
fn a_tool_that_every_process_dies_of_is_given_up_and_the_model_hears_of_it() {
    let turn = Turn::call("a", "look", json!({"text": "one", "takes": 5000}));
    let mut lab = Lab::new([turn]);
    let id = lab.say("go");
    for _ in 0..4 {
        lab = lab.crash([]);
    }
    let lab = lab.crash([Turn::say("Then not.")]);
    assert_eq!(lab.answer(id), "model Then not.");
    let why = "tool#a error attnx failed to run look: it was cut off 5 times in a row";
    assert_eq!(lab.seen()[3], why);
    let failed = |event: &Event| {
        let failed = ToolCallEnd::Failed;
        matches!(event, Event::ToolCalled { end, .. } if *end == failed)
    };
    assert!(lab.events().iter().any(failed));
}

#[test]
fn an_abort_stops_the_model_and_gives_back_what_waited() {
    let lab = Lab::new([Turn::say("Hel").and_hang(), Turn::say("Sure.")]);
    let first = lab.say("hi");
    let second = lab.say("and then?");
    let withdrawn = lab.machine.run(lab.chat().abort()).unwrap();
    assert_eq!(withdrawn[0].content, [Part::text("and then?")]);
    lab.machine.work();
    assert_eq!(lab.why(first).0, "aborted");
    assert_eq!(lab.why(second).0, "aborted");
    assert_eq!(lab.transcript(), ["user hi", SYSTEM, "model Hel [Aborted]"]);
    let third = lab.say("now this");
    assert_eq!(lab.answer(third), "model Sure.");
    assert_eq!(lab.seen(), ["user hi", SYSTEM, "user now this"]);
}

#[test]
fn an_abort_stops_the_tools_and_keeps_what_they_put_out() {
    let turn = nap("a", "one", 5000).and_call("b", "echo", json!({"text": "two"}));
    let lab = Lab::new([turn]);
    let id = lab.say("go");
    lab.machine.run(lab.chat().abort()).unwrap();
    lab.machine.work();
    assert_eq!(lab.why(id).0, "aborted");
    let log = ["one began", "two began", "one stopped"];
    assert_eq!(*lab.record.tools.borrow(), log);
    let transcript = lab.transcript();
    assert_eq!(transcript[3], "tool#b two");
    let aborted =
        "tool#a error one so far\n + nap was aborted. It may have done a part of its work.";
    assert_eq!(transcript[4], aborted);
}

#[test]
fn a_call_that_is_cut_off_says_how_much_of_its_output_is_missing() {
    let lab = Lab::new([nap("a", &"line\n".repeat(3000), 5000)]);
    lab.say("go");
    lab.machine.run(lab.chat().abort()).unwrap();
    lab.machine.work();
    let missing = "This is only the end of the output. 1001 lines and 5005 bytes came before it.";
    let transcript = lab.transcript();
    assert!(transcript[3].contains(missing), "{}", transcript[3]);
}

#[test]
fn a_message_that_comes_after_an_abort_starts_its_own_run() {
    let lab = Lab::new([Turn::default().and_hang(), Turn::say("Sure.")]);
    lab.say("hi");
    let chat = lab.chat();
    let sent = lab.machine.run(async {
        chat.abort().await?;
        chat.submit(Input::text("rather this")).await
    });
    lab.machine.work();
    assert_eq!(lab.answer(sent.unwrap()), "model Sure.");
}

#[test]
fn calls_of_an_answer_that_was_cut_short_do_not_run() {
    let lab = Lab::new([call("a", "one").cut_short(), Turn::say("Again.")]);
    let id = lab.say("go");
    assert_eq!(lab.answer(id), "model echo#a [Length]");
    assert!(lab.record.tools.borrow().is_empty());
    lab.say("more");
    let missing = "tool#a error The call did not run, because the answer was cut short.";
    assert_eq!(lab.seen()[3], missing);
}

#[test]
fn a_run_that_attnx_fails_ends_for_those_who_wait() {
    let lab = Lab::new([]);
    let junk = lab.agent.session().commit(async |tx| {
        let entry = NewEntry {
            kind: "user".into(),
            model: Some(vec![json!({"role": "nobody"})]),
            ..NewEntry::default()
        };
        tx.append_entry(lab.chat().id(), entry).await
    });
    lab.machine
        .run(junk)
        .map_err(|error: SessionError| error)
        .unwrap();
    let id = lab.say("hi");
    assert_eq!(lab.why(id).0, "faulted");
    assert_eq!(lab.live().failure.unwrap().reason, RunEnd::Faulted);
    assert_eq!(runs(&lab), ["started", "faulted"]);
}

#[test]
fn usage_adds_up_by_model() {
    let usage = |input, output| Usage {
        input,
        output,
        ..Usage::default()
    };
    let lab = Lab::new([
        call("a", "one").using(usage(10, 1)),
        Turn::say("Done.").using(usage(20, 2)),
        Turn::say("Yes.").using(usage(5, 5)),
    ]);
    lab.say("go");
    lab.configure(|settings| settings.model = Some("scripted/two".parse().unwrap()));
    lab.say("sure?");
    let totals = lab.machine.run(lab.chat().usage()).unwrap().models;
    assert_eq!(totals["scripted/one"], usage(30, 3));
    assert_eq!(totals["scripted/two"], usage(5, 5));
}

#[test]
fn a_fork_works_as_its_parent_did_and_starts_with_no_work() {
    let lab = Lab::new([
        Turn::say("Hello."),
        nap("a", "one", 100),
        Turn::say("Forked."),
    ]);
    lab.say("hi");
    let at = lab.entries().last().unwrap().id;
    lab.say("go");
    let fork = lab.fork(at);
    let id = lab.machine.run(fork.submit(Input::text("other"))).unwrap();
    lab.machine.work();
    assert!(lab.machine.run(fork.wait_for(id)).is_ok());
    assert_eq!(
        lab.seen(),
        ["user hi", SYSTEM, "model Hello.", "user other"]
    );
    let requests = lab.model.requests();
    assert_eq!(requests[0].cache_key, requests[2].cache_key);
    assert!(lab.live().run.is_some());
}

#[test]
fn a_fork_before_a_result_does_not_claim_that_the_call_did_nothing() {
    let lab = Lab::new([call("a", "one"), Turn::say("Done."), Turn::say("Forked.")]);
    lab.say("go");
    let asks = |entry: &EntryRecord| entry.kind == "assistant";
    let at = lab.entries().into_iter().find(asks).unwrap().id;
    let fork = lab.fork(at);
    lab.machine.run(fork.submit(Input::text("other"))).unwrap();
    lab.machine.work();
    let unknown = "tool#a error Nothing is known of this call here, because the conversation left \
                   another one before the call had ended. It may have done its work.";
    assert_eq!(lab.seen()[3], unknown);
}

/// A lab where only `look` runs without a person's word. The model calls `nap` and `look`.
fn careful(turns: impl IntoIterator<Item = Turn>) -> (Lab, SubmissionId) {
    let both = nap("a", "one", 100).and_call("b", "look", json!({"text": "two"}));
    let lab = Lab::new([both].into_iter().chain(turns));
    lab.configure(|settings| settings.free_tools = Some(vec!["look".into()]));
    let id = lab.say("go");
    assert_eq!(*lab.record.tools.borrow(), ["two began"]);
    (lab, id)
}

fn decide(lab: &Lab, decision: Decision) -> Delivery {
    let call = lab.live().tools[0].task;
    let delivery = lab.machine.run(lab.chat().decide(call, decision));
    lab.machine.work();
    delivery.unwrap()
}

#[test]
fn a_call_waits_for_a_persons_word_also_over_a_crash() {
    let (lab, id) = careful([]);
    let lab = lab.crash([Turn::say("Both.")]);
    lab.pass(1_000_000);
    assert_eq!(lab.live().tools[0].status, SlotStatus::Asking);
    assert_eq!(decide(&lab, Decision::Allow), Delivery::Delivered);
    assert_eq!(lab.live().tools[0].status, SlotStatus::Running);
    let words = "Too late.".into();
    let late = decide(&lab, Decision::Refuse { words });
    assert_eq!(late, Delivery::Duplicate);
    lab.pass(100);
    assert_eq!(lab.answer(id), "model Both.");
    let calls = "model nap#a look#b";
    assert_eq!(lab.seen()[2..], [calls, "tool#a one", "tool#b two"]);
}

#[test]
fn a_decision_that_a_crash_follows_still_counts() {
    let (lab, _) = careful([]);
    let call = lab.live().tools[0].task;
    let chat = lab.chat();
    lab.machine.run(chat.decide(call, Decision::Allow)).unwrap();
    let lab = lab.crash([]);
    assert_eq!(*lab.record.tools.borrow(), ["two began", "one began"]);
}

#[test]
fn a_model_hears_why_its_call_was_refused() {
    let (lab, id) = careful([Turn::say("I see.")]);
    lab.events();
    let words = "Not on a Friday.".into();
    decide(&lab, Decision::Refuse { words });
    assert_eq!(lab.answer(id), "model I see.");
    assert_eq!(
        lab.seen()[3..],
        ["tool#a error Not on a Friday.", "tool#b two"]
    );
    let refused = Event::ToolCalled {
        conversation: lab.chat().id(),
        tool: Some("nap".into()),
        end: ToolCallEnd::Refused,
        milliseconds: 0,
        output_bytes: 16,
    };
    assert_eq!(lab.events()[0], refused);
    assert_eq!(*lab.record.tools.borrow(), ["two began"]);
}

#[test]
fn an_abort_ends_a_call_that_waits_for_a_persons_word() {
    let (lab, id) = careful([]);
    lab.machine.run(lab.chat().abort()).unwrap();
    lab.machine.work();
    assert_eq!(lab.why(id).0, "aborted");
    let last = lab.transcript().pop().unwrap();
    assert_eq!(last, "tool#a error nap was aborted before it began.");
    assert_eq!(lab.live().run, None);
}

#[test]
fn telemetry_tells_what_happened_and_none_of_what_was_said() {
    const SECRET: &str = "MARKER";
    let lab = Lab::new([
        nap(SECRET, SECRET, 5000),
        call("b", SECRET).and_call("c", SECRET, json!({})),
        Turn::say(SECRET).and_fail(CallError::passing(SECRET)),
        Turn::say(SECRET),
    ]);
    let conversation = lab.chat().id();
    lab.say(SECRET);
    lab.pass(5000);
    lab.pass(2000);
    let model_call = |attempt, end| Event::ModelCalled {
        conversation,
        provider: "scripted".into(),
        model: "one".into(),
        attempt,
        end,
        milliseconds: 0,
        first_piece_milliseconds: Some(0),
        usage: Usage::default(),
    };
    let tool_call = |tool: Option<&str>, end, milliseconds, output_bytes| Event::ToolCalled {
        conversation,
        tool: tool.map(Into::into),
        end,
        milliseconds,
        output_bytes,
    };
    let stored = lab
        .record
        .events
        .borrow()
        .iter()
        .filter(|event| matches!(event, Event::Stored { .. }))
        .count();
    assert_eq!(stored, lab.machine.syncs() - 1);
    let events = lab.events();
    assert_eq!(
        events,
        [
            Event::RunStarted { conversation },
            model_call(1, ModelCallEnd::Answered),
            tool_call(Some("nap"), ToolCallEnd::Done, 5000, 6),
            model_call(1, ModelCallEnd::Answered),
            tool_call(Some("echo"), ToolCallEnd::Done, 0, 6),
            tool_call(None, ToolCallEnd::Unavailable, 0, 24),
            model_call(1, ModelCallEnd::Failed),
            model_call(2, ModelCallEnd::Answered),
            Event::RunEnded {
                conversation,
                end: RunEnd::Answered,
                rounds: 2,
                milliseconds: 7000,
            },
        ]
    );
    assert!(!serde_json::to_string(&events).unwrap().contains(SECRET));
}

#[test]
fn telemetry_tells_how_each_run_ended() {
    let lab = Lab::new([
        Turn::default().and_fail(CallError::lasting("no")),
        nap("a", "one", 100),
        Turn::say("Done."),
        Turn::say("Next."),
        Turn::default().and_hang(),
        Turn::say("Sure."),
    ]);
    lab.say("go");
    lab.machine.run(lab.chat().go_on()).unwrap();
    lab.say("next");
    lab.pass(100);
    lab.say("hang");
    let chat = lab.chat();
    let sent = lab.machine.run(async {
        chat.abort().await?;
        chat.submit(Input::text("rather this")).await
    });
    sent.unwrap();
    lab.machine.work();
    let ends = ["modelError", "answered", "answered", "aborted", "answered"];
    assert_eq!(runs(&lab), ends.map(|end| ["started", end]).concat());
}

#[test]
fn telemetry_tells_what_a_new_process_took_over() {
    let lab = Lab::new([Turn::say("Hel").and_hang()]);
    lab.say("hi");
    let conversation = lab.chat().id();
    let resumed = |what| Event::Resumed { conversation, what };
    lab.events();
    let lab = lab.crash([nap("a", "one", 5000)]);
    assert_eq!(lab.events(), [resumed(Resumed::ModelCall)]);
    lab.pass(2000);
    lab.events();
    let lab = lab.crash([]);
    assert_eq!(lab.events()[0], resumed(Resumed::ToolCall));
}
