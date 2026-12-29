//! What a host can rely on: runs, tools, messages that wait, retries, crashes and aborts.

mod lab;

use std::rc::Rc;

use attnx_agent::*;
use attnx_kernel::{Clock, Delivery, EntryRecord, NewEntry, SessionError, SubmissionId};
use attnx_models::*;
use attnx_telemetry::{Event, ModelCallEnd, Resumed, RunEnd, ToolCallEnd};
use lab::*;
use serde_json::json;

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

fn follow_up(text: &str) -> Ask {
    Ask::Answer {
        mode: Mode::FollowUp,
        content: vec![Part::text(text)],
    }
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
    assert_eq!(withdrawn.unwrap().ask, follow_up("no, wait"));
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
    let after = |remedy| Turn::default().and_fail(CallError::new("no", remedy));
    let hopeless = Lab::new([after(Remedy::None)]);
    let too_long = Lab::new([after(Remedy::RateLimit(60_001))]);
    let too_often = Lab::new([5000, 0, 0, 0].map(|wait| after(Remedy::Wait(wait))));
    let ids = [&hopeless, &too_long, &too_often].map(|lab| lab.say("hi"));
    let resets_at = Some(too_long.machine.clock().now() + 60_001);
    for wait in [5000, 4000, 8000] {
        too_often.pass(wait);
    }
    let kinds = [
        None,
        Some(ModelFailure::Limit { resets_at }),
        Some(ModelFailure::Unavailable),
    ];
    let ends = [hopeless, too_long, too_often].into_iter().zip(ids);
    for ((lab, id), kind) in ends.zip(kinds) {
        assert_eq!(lab.why(id), ("modelError".into(), Some("no".into())));
        let failure = lab.live().failure.unwrap();
        assert_eq!(failure.model_failure, kind);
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
    assert_eq!(withdrawn[0].ask, follow_up("and then?"));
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
    assert_eq!(requests[0].cache_key(), requests[2].cache_key());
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
    let unknown = "tool#a error This call had not ended at this point of the conversation, so \
                   nothing more is known of it here. It may still run, or may have done its work.";
    assert_eq!(lab.seen()[3], unknown);
}

/// What the model hears of a call that ended in the background.
fn heard(tool: &str, number: u64, how: &str) -> String {
    format!(
        "user This message comes from attnx, not from the user. The call of {tool} that ran in the \
         background as {number} has ended.\n + {how}"
    )
}

/// Has the model make a call that goes on in the background, and returns the call's number.
fn go_on_later(lab: &Lab) -> u64 {
    let id = lab.say("go");
    assert_eq!(lab.answer(id), "model It runs.");
    let live = lab.live();
    assert_eq!((live.run, live.background.len()), (None, 1));
    live.background[0].id.0
}

const RUNS: &str = "It runs.";

#[test]
fn a_call_goes_on_in_the_background_and_its_end_starts_a_run() {
    for (text, how) in [("one", "later one"), ("worse", "it broke")] {
        let turn = later("a", "echo", text, 5000);
        let lab = Lab::new([turn, Turn::say(RUNS), Turn::say("It ended.")]);
        let number = go_on_later(&lab);
        lab.pass(4999);
        assert_eq!(lab.transcript().len(), 5);
        lab.pass(1);
        let (result, heard) = (format!("tool#a {text}"), heard("echo", number, how));
        let all = [&result, "model It runs.", &heard, "model It ended."];
        assert_eq!(lab.transcript()[3..], all);
        assert_eq!(lab.live(), Live::default());
        assert_eq!(runs(&lab), ["started", "answered", "started", "answered"]);
    }
}

#[test]
fn the_end_of_a_call_in_the_background_joins_a_run_that_goes_on() {
    let turns = [
        later("a", "echo", "one", 1000),
        Turn::say(RUNS),
        nap("b", "two", 3000),
        Turn::say("Both."),
    ];
    let lab = Lab::new(turns);
    let number = go_on_later(&lab);
    let id = lab.say("and now?");
    lab.pass(1000);
    assert_eq!(lab.live().background, []);
    lab.pass(2000);
    assert_eq!(lab.answer(id), "model Both.");
    let heard = heard("echo", number, "later one");
    assert_eq!(lab.transcript()[7..], ["tool#b two", &heard, "model Both."]);
}

#[test]
fn a_call_in_the_background_that_a_crash_cut_off_ends_unless_it_can_repeat() {
    let interrupted = "echo was interrupted, because the process that ran it ended. It may have \
                       done a part of its work, or all of it, and it does not run again by itself.";
    for (tool, takes, how) in [("echo", 0, interrupted), ("look", 5000, "later one")] {
        let lab = Lab::new([later("a", tool, "one", 5000), Turn::say(RUNS)]);
        let number = go_on_later(&lab);
        lab.pass(4000);
        let lab = lab.crash([Turn::say("I see.")]);
        lab.pass(takes);
        let heard = heard(tool, number, how);
        assert_eq!(lab.transcript()[5..], [&heard, "model I see."]);
    }
}

#[test]
fn a_tool_can_stop_a_call_in_the_background() {
    let stop = |id: &str, number: u64| {
        let arguments = json!({"text": "stopped", "stops": number});
        Turn::call(id, "echo", arguments)
    };
    let lab = Lab::new([later("a", "echo", "one", 5000), Turn::say(RUNS)]);
    let number = go_on_later(&lab);
    let turns = [stop("b", number), stop("c", number), Turn::say("Done.")];
    lab.model.add(turns);
    let id = lab.say("stop it");
    assert_eq!(lab.answer(id), "model Done.");
    let transcript = lab.transcript();
    let results = [&transcript[7], &transcript[9]];
    assert_eq!(results, ["tool#b stopped true", "tool#c stopped false"]);
    assert_eq!(
        lab.record.tools.borrow().last().unwrap(),
        "later one stopped"
    );
    lab.pass(5000);
    assert_eq!(lab.transcript(), transcript);
    assert_eq!(lab.live(), Live::default());
}

#[test]
fn an_abort_leaves_the_background_alone_and_starts_no_run_for_what_ended_before() {
    let turns = [
        later("a", "echo", "one", 1000).and_call(
            "b",
            "look",
            json!({"text": "two", "goes_on": 3000}),
        ),
        Turn::say(RUNS),
        nap("c", "three", 9000),
        Turn::say("I see."),
        Turn::say("Both ended."),
    ];
    let lab = Lab::new(turns);
    lab.say("go");
    let numbers: Vec<u64> = lab.live().background.iter().map(|call| call.id.0).collect();
    lab.say("and now?");
    lab.pass(1000);
    let withdrawn = lab.machine.run(lab.chat().abort()).unwrap();
    assert_eq!(withdrawn, []);
    lab.machine.work();
    let first = heard("echo", numbers[0], "later one");
    assert_eq!(lab.transcript().last(), Some(&first));
    let live = lab.live();
    assert_eq!((live.run, live.background.len()), (None, 1));
    let id = lab.say("well?");
    assert_eq!(lab.answer(id), "model I see.");
    assert!(lab.seen().contains(&first));
    lab.pass(2000);
    let second = heard("look", numbers[1], "later two");
    assert_eq!(lab.seen().last(), Some(&second));
}

#[test]
fn what_ended_in_the_background_while_a_run_failed_waits_for_the_next_message() {
    let fails = |remedy| Turn::default().and_fail(CallError::new("no", remedy));
    let lab = Lab::new([
        later("a", "echo", "one", 1000),
        Turn::say(RUNS),
        fails(Remedy::Wait(5000)),
        fails(Remedy::None),
        Turn::say("I see both."),
    ]);
    let number = go_on_later(&lab);
    lab.say("and now?");
    lab.pass(5000);
    let live = lab.live();
    assert_eq!((live.run, live.background.len()), (None, 0));
    let heard = heard("echo", number, "later one");
    assert_eq!(lab.transcript().last(), Some(&heard));
    let id = lab.say("well?");
    assert_eq!(lab.answer(id), "model I see both.");
    let seen = lab.seen();
    assert_eq!(seen[seen.len() - 2..], [&heard, "user well?"]);
}

#[test]
fn a_person_decides_once_on_a_call_that_goes_on_in_the_background() {
    let lab = Lab::new([
        later("a", "echo", "one", 1000),
        Turn::say(RUNS),
        Turn::say("I see."),
    ]);
    lab.configure(|settings| settings.free_tools = Some(Vec::new()));
    lab.say("go");
    decide(&lab, Decision::Allow);
    lab.pass(1000);
    assert_eq!(lab.transcript().last().unwrap(), "model I see.");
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
        nap(SECRET, SECRET, 5000).and_call("b", SECRET, json!({})),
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
        billing: Billing::default(),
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
            tool_call(None, ToolCallEnd::Unavailable, 0, 24),
            tool_call(Some("nap"), ToolCallEnd::Done, 5000, 6),
            model_call(1, ModelCallEnd::Failed),
            model_call(2, ModelCallEnd::Answered),
            Event::RunEnded {
                conversation,
                end: RunEnd::Answered,
                rounds: 1,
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

/// A text of 30,000 tokens. More than one and a half of them is too much for the scripted model.
fn long(letter: char) -> String {
    letter.to_string().repeat(115_500)
}

/// A conversation of 60,000 tokens.
fn long_chat(turns: impl IntoIterator<Item = Turn>) -> Lab {
    let first = [Turn::say(&long('a')), Turn::say(&long('b'))];
    let lab = Lab::new(first.into_iter().chain(turns));
    lab.say("one");
    lab.say("two");
    lab.events();
    lab
}

/// The messages of the last request, with a long text as its first letter.
fn seen(lab: &Lab) -> Vec<String> {
    let shorten = |line: String| {
        "ab".chars()
            .fold(line, |line, of| line.replace(&long(of), &of.to_string()))
    };
    lab.seen().into_iter().map(shorten).collect()
}

fn summary(text: &str) -> String {
    format!(
        "user The conversation history before this point was compacted into the following \
         summary:\n\n<summary>\n{text}\n</summary>"
    )
}

fn compact(lab: &Lab, instructions: Option<&str>) -> SubmissionId {
    let wanted = Compact {
        instructions: instructions.map(Into::into),
        request_id: Some("c-1".into()),
    };
    let id = lab.machine.run(lab.chat().compact(wanted)).unwrap();
    lab.machine.work();
    id
}

/// How the compactions ended.
fn compactions(lab: &Lab) -> Vec<CompactionReport> {
    let entries = lab.entries().into_iter();
    let reports = entries.filter_map(|entry| match Note::of(&entry)? {
        Note::Compaction { report, .. } => Some(report),
        _ => None,
    });
    reports.collect()
}

#[test]
fn a_conversation_that_grows_too_long_goes_on_with_a_summary() {
    let lab = long_chat([
        Turn::say("The first."),
        Turn::say("Three."),
        Turn::say(&long('a')),
        Turn::say("Both."),
        Turn::say("Five."),
    ]);
    let before = lab.transcript();
    let third = lab.say("three");
    assert_eq!(lab.answer(third), "model Three.");
    assert_eq!(
        seen(&lab),
        [&summary("The first."), "model b", "user three", SYSTEM]
    );
    assert_eq!(lab.transcript()[..before.len()], before);
    let [CompactionReport { reason, end }] = &compactions(&lab)[..] else {
        panic!("one compaction");
    };
    assert_eq!(*reason, CompactionReason::Threshold);
    let CompactionEnd::Compacted { before, after } = end else {
        panic!("{end:?}");
    };
    assert!((60_000..61_000).contains(before), "{before}");
    assert!((30_000..31_000).contains(after), "{after}");

    lab.say("four");
    lab.say("five");
    let expected = [&summary("Both."), "model a", "user five", SYSTEM];
    assert_eq!(seen(&lab), expected);
}

/// The question for a summary, which has to follow all that the request before it held. So the
/// provider has that in its cache.
fn asked_after(requests: &[Request], at: usize) -> String {
    let (sent, asked) = (&requests[at - 1], &requests[at]);
    let same = asked.messages.iter().zip(&sent.messages);
    assert!(same.clone().count() == sent.messages.len() && same.clone().all(|(a, b)| a == b));
    assert!(asked.cache_key().is_some());
    assert_eq!(asked.cache_key(), sent.cache_key());
    assert_eq!((&asked.model, &asked.effort), (&sent.model, &sent.effort));
    line(asked.messages.last().unwrap())
}

#[test]
fn a_summary_is_asked_for_after_the_conversation_as_it_was_sent() {
    let lab = long_chat([
        Turn::say("The first."),
        Turn::say("Three."),
        Turn::say(&long('a')),
        // No tool runs for a summary, and the model hears so.
        call("a", "one"),
        Turn::say("Both."),
        Turn::say("Five."),
    ]);
    lab.say("three");
    lab.say("four");
    let fifth = lab.say("five");
    assert_eq!(lab.answer(fifth), "model Five.");
    assert_eq!(seen(&lab)[0], summary("Both."));
    assert!(lab.record.tools.borrow().is_empty());
    let requests = lab.model.requests();
    let first = asked_after(&requests, 2);
    assert!(first.starts_with("user You MUST summarize the conversation above"));
    assert!(first.ends_with(" + Answer this in words. No tool runs for it."));
    let update = asked_after(&requests, 5);
    assert!(update.starts_with("user Update the existing checkpoint"));
    let refused = line(requests[6].messages.last().unwrap());
    assert_eq!(
        refused,
        "tool#a error Answer this in words. No tool runs for it."
    );
}

#[test]
fn a_conversation_too_long_to_ask_after_is_summed_up_from_its_transcript() {
    let refused = || Turn::default().and_fail(CallError::new("too long", Remedy::Shorten));
    let lab = long_chat([refused(), Turn::say("The first."), Turn::say("Three.")]);
    let id = compact(&lab, Some("the numbers"));
    assert_eq!(lab.answer(id), summary("The first."));
    let asked = lab.model.requests()[3].clone();
    assert_eq!(asked.cache_key(), None);
    let [_, Message::User(question)] = &asked.messages[..] else {
        panic!("a role and a question");
    };
    let question = line(&Message::User(question.clone()));
    assert!(question.starts_with("user <conversation>\n[User]: one\n\n[Assistant]: a"));
    assert!(question.contains("You MUST summarize the conversation above"));
    assert!(question.ends_with("\n\nAdditional focus: the numbers"));
    lab.say("three");
    let kept = [&summary("The first."), "model b", "user three", SYSTEM];
    assert_eq!(seen(&lab), kept);

    // The window can also be full before the summary is whole.
    let lab = long_chat([Turn::say("The").cut_short(), Turn::say("The first.")]);
    let id = compact(&lab, None);
    assert_eq!(lab.answer(id), summary("The first."));

    let lab = long_chat([refused(), refused()]);
    let id = compact(&lab, None);
    assert_eq!(lab.why(id), ("modelError".into(), Some("too long".into())));
}

#[test]
fn a_conversation_is_as_long_as_the_provider_says() {
    let counted = |cache_read| Usage {
        input: 10_000,
        output: 1,
        cache_read,
        ..Usage::default()
    };
    let lab = Lab::new([
        Turn::say(&long('a')),
        Turn::say("Two.").using(counted(40_000)),
        Turn::say("The first."),
        Turn::say("Three."),
        Turn::say("Four."),
    ]);
    lab.say("one");
    lab.say("two");
    lab.say("three");
    let seen = seen(&lab);
    assert_eq!(seen[0], summary("The first."));
    let kept = ["model a", "user two", "model Two.", "user three", SYSTEM];
    assert_eq!(seen[1..], kept);
    let [CompactionReport { end, .. }] = &compactions(&lab)[..] else {
        panic!("one compaction");
    };
    let CompactionEnd::Compacted { before, after } = end else {
        panic!("{end:?}");
    };
    // What stays is counted anew, whatever the provider counted before: 115,500 bytes at 3.85 for a
    // token, and a few hundred for the summary, the short messages and the setup.
    assert!((50_000..50_100).contains(before), "{before}");
    assert!((30_000..30_300).contains(after), "{after}");
    // What the provider counted before the summary does not count any more.
    lab.say("four");
    assert_eq!(compactions(&lab).len(), 1);

    let short = [Turn::say(&long('b')).using(counted(0)), Turn::say("Three.")];
    let lab = Lab::new([Turn::say(&long('a'))].into_iter().chain(short));
    lab.say("one");
    lab.say("two");
    lab.say("three");
    assert_eq!(compactions(&lab), []);
}

#[test]
fn what_stays_after_a_summary_is_counted_with_the_setup_that_comes_next() {
    let thousands = |count: usize| "x".repeat(count * 3850);
    let lab = Lab::new([
        Turn::say(&thousands(20)),
        Turn::say(&thousands(12)),
        Turn::say(&thousands(12)),
        Turn::say(&thousands(5)),
        Turn::say(&thousands(12)),
        Turn::say("The second."),
    ]);
    for text in ["one", "two", "three"] {
        lab.say(text);
    }
    // The model has not heard of these yet.
    lab.configure(|settings| settings.instructions = Some(thousands(5)));
    let compact = || {
        lab.machine
            .run(lab.chat().compact(Compact::default()))
            .unwrap();
        lab.machine.work();
        match compactions(&lab).pop().unwrap().end {
            CompactionEnd::Compacted { after, .. } => after,
            end => panic!("{end:?}"),
        }
    };
    // The setup, the summary and two answers.
    let after = compact();
    assert!((34_000..34_500).contains(&after), "{after}");
    // The next one replaces the first summary and an answer that this had left.
    lab.say("four");
    let after = compact();
    assert!((29_000..29_500).contains(&after), "{after}");
}

#[test]
fn a_summary_never_parts_a_result_from_its_call() {
    // The result alone is as long as what stays.
    let text = "b".repeat(80_000);
    let lab = Lab::new([
        call("a", &text),
        call("b", &text),
        Turn::say("The first."),
        Turn::say("Done."),
    ]);
    let id = lab.say("go");
    assert_eq!(lab.answer(id), "model Done.");
    let seen = lab.seen();
    let kept = [
        "model echo#b".into(),
        format!("tool#b {text}"),
        SYSTEM.into(),
    ];
    assert_eq!(seen[0], summary("The first."));
    assert!(seen[1..] == kept);
}

#[test]
fn someone_can_ask_for_a_summary() {
    let lab = long_chat([Turn::say("The first."), Turn::say("Three.")]);
    let id = compact(&lab, Some("the numbers"));
    let asked = asked_after(&lab.model.requests(), 2);
    assert!(asked.ends_with(" + Additional focus: the numbers"));
    assert_eq!(runs(&lab), ["started", "compacted"]);
    let lab = lab.crash([Turn::say("Three.")]);
    assert_eq!(compact(&lab, None), id);
    assert_eq!(lab.answer(id), summary("The first."));
    lab.say("three");
    assert_eq!(
        seen(&lab),
        [&summary("The first."), "model b", "user three", SYSTEM]
    );
}

#[test]
fn a_model_gets_its_whole_setup_again_after_a_summary() {
    let answers = ["Two.", "The first.", "Three."];
    let first = [Turn::say(&long('a'))];
    let lab = Lab::new(first.into_iter().chain(answers.map(Turn::say)));
    lab.say("one");
    lab.configure(|settings| settings.instructions = Some("Be kind.".into()));
    lab.say("two");
    compact(&lab, None);
    lab.say("three");
    let expected = [
        &summary("The first."),
        "model a",
        "user two",
        "model Two.",
        "user three",
        "system style=Be brief. instructions=Be kind. +echo +nap +look",
    ];
    assert_eq!(seen(&lab), expected);
}

#[test]
fn a_summary_waits_its_turn_and_messages_wait_for_it() {
    let lab = Lab::new([
        nap("a", &"a".repeat(40_000), 100),
        Turn::say("One."),
        Turn::say("The first."),
        Turn::say("Two."),
    ]);
    lab.say("one");
    let wanted = compact(&lab, None);
    let second = lab.say("two");
    assert_eq!(lab.live().compaction, None);
    lab.pass(100);
    assert_eq!(lab.answer(wanted), summary("The first."));
    assert_eq!(lab.answer(second), "model Two.");
    assert_eq!(
        runs(&lab),
        [
            "started",
            "answered",
            "started",
            "compacted",
            "started",
            "answered"
        ]
    );
}

#[test]
fn a_conversation_that_the_provider_finds_too_long_is_compacted_once() {
    let refused = || Turn::default().and_fail(CallError::new("too long", Remedy::Shorten));
    let first = || Turn::say(&long('a'));
    let lab = Lab::new([
        first(),
        refused(),
        Turn::say("The first."),
        Turn::say("Two."),
        refused(),
    ]);
    lab.say("one");
    let second = lab.say("two");
    assert_eq!(lab.answer(second), "model Two.");
    let [CompactionReport { reason, .. }] = &compactions(&lab)[..] else {
        panic!("one compaction");
    };
    assert_eq!(*reason, CompactionReason::Overflow);
    assert_eq!(lab.model.requests()[2].cache_key(), None);
    let too_short = lab.say("three");
    assert_eq!(lab.why(too_short).1.unwrap(), "too long");

    let lab = Lab::new([first(), refused(), Turn::say("The first."), refused()]);
    lab.say("one");
    let second = lab.say("two");
    assert_eq!(lab.why(second).1.unwrap(), "too long");
    assert_eq!(compactions(&lab).len(), 1);
}

#[test]
fn a_conversation_without_a_summary_stays_as_it_is() {
    let busy = || Turn::default().and_fail(CallError::passing("busy"));
    let broke = || Turn::default().and_fail(CallError::lasting("no money"));
    let lab = long_chat([
        busy(),
        broke(),
        Turn::say("Three."),
        Turn::say("").cut_short(),
        Turn::say("").cut_short(),
    ]);
    let id = compact(&lab, None);
    assert_eq!(lab.live().attempt.unwrap().retry.unwrap().error, "busy");
    lab.pass(2000);
    assert_eq!(lab.why(id), ("modelError".into(), Some("no money".into())));
    let why = "no money".into();
    let end = CompactionEnd::Failed { why };
    let reason = CompactionReason::Manual;
    assert_eq!(compactions(&lab), [CompactionReport { reason, end }]);

    lab.configure(|settings| settings.model = Some("scripted/two".parse().unwrap()));
    lab.say("three");
    let expected = [
        "user one",
        SYSTEM,
        "model a",
        "user two",
        "model b",
        "user three",
    ];
    assert_eq!(seen(&lab), expected);

    lab.configure(|settings| settings.model = Some("scripted/one".parse().unwrap()));
    let fourth = lab.say("four");
    let why = "The conversation is too long, and it has no summary. The answer was cut short.";
    assert_eq!(lab.why(fourth), ("modelError".into(), Some(why.into())));
}

#[test]
fn a_run_ends_as_signed_out_when_the_provider_does_not_know_who_asks() {
    let unknown = || Turn::default().and_fail(CallError::signed_out("who?"));
    let lab = Lab::new([unknown()]);
    let id = lab.say("hi");
    assert_eq!(lab.why(id), ("signedOut".into(), Some("who?".into())));

    // A run that needs a summary first ends the same way.
    let lab = long_chat([unknown()]);
    let id = lab.say("three");
    let why = "The conversation is too long, and it has no summary. who?";
    assert_eq!(lab.why(id), ("signedOut".into(), Some(why.into())));
}

#[test]
fn a_limit_during_an_automatic_summary_ends_the_run_with_the_reset_time() {
    let limit = Remedy::Limit(Some(Reset::After(1500)));
    let lab = long_chat([Turn::default().and_fail(CallError::new("Go limit", limit))]);
    lab.pass(2000);
    let resets_at = Some(lab.machine.clock().now() + 1500);
    let id = lab.say("three");
    assert_eq!(lab.why(id).0, "modelError");
    let lab = lab.crash([]);
    let failure = Some(ModelFailure::Limit { resets_at });
    assert_eq!(lab.live().failure.unwrap().model_failure, failure);
    let last = lab.entries().pop().unwrap();
    let Some(Note::RunEnd { report, .. }) = Note::of(&last) else {
        panic!("a run end")
    };
    assert_eq!(report.failure, failure);
}

#[test]
fn a_short_conversation_is_not_compacted_and_the_next_message_is_answered() {
    let lab = Lab::new([nap("a", "one", 100), Turn::say("One."), Turn::say("Two.")]);
    lab.say("one");
    let wanted = compact(&lab, None);
    let second = lab.say("two");
    lab.pass(100);
    let why = "The conversation is too short to be compacted.";
    assert_eq!(
        lab.why(wanted),
        ("nothingToCompact".into(), Some(why.into()))
    );
    assert_eq!(lab.answer(second), "model Two.");
}

#[test]
fn a_summary_that_was_cut_off_is_written_again_or_given_up() {
    let hangs = || Turn::say("The fi").and_hang();
    let lab = long_chat([hangs()]);
    let third = lab.say("three");
    let lab = lab.crash([hangs()]);
    assert_eq!(
        lab.live().compaction.unwrap().reason,
        CompactionReason::Threshold
    );
    let lab = lab.crash([Turn::say("The first."), Turn::say("Three.")]);
    lab.machine.work();
    assert_eq!(lab.answer(third), "model Three.");
    assert_eq!(
        seen(&lab),
        [&summary("The first."), "model b", "user three", SYSTEM]
    );

    let busy = Turn::default().and_fail(CallError::passing("busy"));
    let lab = long_chat([busy, hangs(), Turn::say("The first."), Turn::say("Four.")]);
    let third = lab.say("three");
    let retry = || lab.live().attempt.unwrap().retry;
    assert_eq!(retry().unwrap().error, "busy");
    lab.pass(2000);
    assert_eq!(retry(), None);
    lab.machine.run(lab.chat().abort()).unwrap();
    lab.machine.work();
    assert_eq!(lab.why(third).0, "aborted");
    let end = CompactionEnd::Aborted;
    let reason = CompactionReason::Threshold;
    assert_eq!(compactions(&lab), [CompactionReport { reason, end }]);
    assert_eq!(lab.live().compaction, None);
    let fourth = lab.say("four");
    assert_eq!(lab.answer(fourth), "model Four.");
}
