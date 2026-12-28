//! What a host can rely on while a summary is written beside the run.

mod lab;

use attnx_agent::*;
use attnx_models::*;
use lab::*;

/// A round of 6,000 tokens. The scripted model has a limit of 50,000, so its summary starts from
/// 37,500: after the seventh round, beside the eighth. The ninth passes the limit.
fn round(number: usize) -> Turn {
    call(&format!("c{number}"), &"x".repeat(11_550))
}

/// A run that asks for its eighth round and, beside that, for a summary. `rest` answers what comes
/// then, first the summary.
fn near_the_limit(rest: impl IntoIterator<Item = Turn>) -> Lab {
    let lab = Lab::new((1..=8).map(round).chain(rest));
    lab.say("go");
    lab
}

fn asks_for_summary(request: &Request) -> bool {
    let is_asked =
        |message: &Message| line(message).contains("You MUST use this format for your response");
    request.messages.iter().any(is_asked)
}

/// How many summaries were asked for, and how many answers.
fn asked(lab: &Lab) -> (usize, usize) {
    let requests = lab.model.requests();
    let summaries = requests.iter().filter(|request| asks_for_summary(request));
    let summaries = summaries.count();
    (summaries, requests.len() - summaries)
}

fn ends(lab: &Lab) -> Vec<CompactionEnd> {
    let entries = lab.entries().into_iter();
    let ends = entries.filter_map(|entry| match Note::of(&entry)? {
        Note::Compaction { report, .. } => Some(report.end),
        _ => None,
    });
    ends.collect()
}

fn failed(why: &str) -> CompactionEnd {
    CompactionEnd::Failed { why: why.into() }
}

fn broken() -> Turn {
    Turn::default().and_fail(CallError::lasting("no"))
}

/// The provider asks for a wait, so the summary comes two seconds later.
fn busy() -> Turn {
    Turn::default().and_fail(CallError::passing("busy"))
}

/// The answers that the model saw in its last request, after the summary with this text.
fn kept_after(lab: &Lab, summary: &str) -> Vec<String> {
    let seen = lab.seen();
    assert!(seen[0].ends_with(&format!("<summary>\n{summary}\n</summary>")));
    let answers = seen.into_iter().filter(|line| line.starts_with("model "));
    answers.collect()
}

#[test]
fn a_run_goes_on_while_its_summary_is_written_and_takes_it_without_a_model_call() {
    let used = Usage {
        input: 7,
        ..Usage::default()
    };
    let written = Turn::say("AHEAD").using(used);
    let lab = near_the_limit([written, round(9), Turn::say("Done.")]);
    assert_eq!(asked(&lab), (1, 10));
    // It came between two calls of the run, and all that is newer than the request for it stays.
    let kept = ["model echo#c8", "model echo#c9"];
    assert_eq!(kept_after(&lab, "AHEAD"), kept);
    let [CompactionEnd::Compacted { before, after }] = ends(&lab)[..] else {
        panic!("{:?}", ends(&lab));
    };
    assert!((54_000..54_500).contains(&before), "{before}");
    assert!((12_000..12_500).contains(&after), "{after}");
    let usage = lab.machine.run(lab.chat().usage()).unwrap();
    assert_eq!(usage.models["scripted/one"].input, 7);
    assert_eq!(lab.live(), Live::default());

    // The request is the one that the run had just sent, and the wish for a summary.
    let requests = lab.model.requests();
    let at = requests.iter().position(asks_for_summary).unwrap();
    let (sent, wanted) = (&requests[at - 1], &requests[at]);
    let (_, before) = wanted.messages.split_last().unwrap();
    assert!(before == sent.messages);
    assert_eq!(wanted.cache_key(), sent.cache_key());
}

#[test]
fn a_run_waits_only_for_the_rest_of_a_late_summary() {
    let lab = near_the_limit([busy(), round(9), Turn::say("AHEAD"), Turn::say("Done.")]);
    assert_eq!(asked(&lab), (1, 9));
    let shown = lab.live().compaction.unwrap();
    assert_eq!(shown.reason, CompactionReason::Threshold);
    lab.pass(2000);
    assert_eq!(asked(&lab), (2, 10));
    assert_eq!(kept_after(&lab, "AHEAD").len(), 2);
    assert!(matches!(ends(&lab)[..], [CompactionEnd::Compacted { .. }]));
    assert_eq!(lab.live(), Live::default());
    // The second attempt asked for the same as the first, though the conversation had grown.
    let requests = lab.model.requests();
    let wanted = requests.iter().filter(|request| asks_for_summary(request));
    let lengths: Vec<usize> = wanted.map(|request| request.messages.len()).collect();
    assert_eq!(lengths[0], lengths[1]);
}

#[test]
fn a_summary_that_a_crash_cut_off_is_written_again() {
    let lab = near_the_limit([Turn::say("AHE").and_hang(), round(9)]);
    let waits = lab.live();
    // However long it takes, nobody asks for it a second time.
    lab.pass(60_000);
    lab.pass(60_000);
    assert_eq!(asked(&lab), (1, 9));
    assert_eq!(lab.live(), waits);
    let lab = lab.crash([Turn::say("AHEAD"), Turn::say("Done.")]);
    assert_eq!(asked(&lab), (1, 1));
    assert_eq!(kept_after(&lab, "AHEAD").len(), 2);

    // One that was written is still there.
    let lab = near_the_limit([Turn::say("AHEAD"), Turn::default().and_hang()]);
    let lab = lab.crash([round(9), Turn::say("Done.")]);
    lab.pass(2000);
    assert_eq!(asked(&lab), (0, 2));
    assert_eq!(kept_after(&lab, "AHEAD").len(), 2);
}

#[test]
fn a_stop_ends_the_wait_and_the_next_run_takes_the_summary() {
    let lab = near_the_limit([busy(), round(9), Turn::say("AHEAD"), Turn::say("Next.")]);
    lab.machine.run(lab.chat().abort()).unwrap();
    lab.machine.work();
    assert_eq!(lab.live().run, None);
    assert_eq!(lab.live().compaction, None);
    lab.pass(2000);
    assert_eq!(asked(&lab), (2, 9));
    assert_eq!(ends(&lab), [CompactionEnd::Aborted]);
    let next = lab.say("next");
    assert_eq!(lab.answer(next), "model Next.");
    assert_eq!(asked(&lab), (2, 10));
    assert_eq!(kept_after(&lab, "AHEAD").len(), 2);
}

#[test]
fn a_fork_starts_without_the_summary() {
    let lab = near_the_limit([
        Turn::say("AHEAD"),
        Turn::say("Done."),
        Turn::say("OWN"),
        Turn::say("Forked."),
        Turn::say("Next."),
    ]);
    let fork = lab.fork(lab.entries().last().unwrap().id);
    let long = "x".repeat(11_550);
    lab.machine.run(fork.submit(Input::text(&long))).unwrap();
    lab.machine.work();
    assert_eq!(asked(&lab), (2, 10));
    kept_after(&lab, "OWN");
    lab.say(&long);
    assert_eq!(asked(&lab), (2, 11));
    kept_after(&lab, "AHEAD");
}

#[test]
fn another_compaction_takes_the_place_of_the_one_that_is_written() {
    let lab = near_the_limit([
        Turn::say("AHE").and_hang(),
        Turn::say("Done."),
        Turn::say("ASKED"),
    ]);
    lab.machine
        .run(lab.chat().compact(Compact::default()))
        .unwrap();
    lab.machine.work();
    assert_eq!(asked(&lab), (2, 9));
    assert!(matches!(ends(&lab)[..], [CompactionEnd::Compacted { .. }]));
    // Nothing goes on with the other one.
    let lab = lab.crash([Turn::say("Next.")]);
    assert_eq!(asked(&lab), (0, 0));
    lab.say("next");
    kept_after(&lab, "ASKED");
}

#[test]
fn after_two_failures_the_run_waits_for_a_whole_summary() {
    // Rounds of 3,000 tokens: the summary could start beside each from the fourteenth to the
    // seventeenth.
    let round = |number: usize| call(&format!("c{number}"), &"x".repeat(5_775));
    let first = (1..=14).map(round);
    let rest = [
        broken(),
        round(15),
        broken(),
        round(16),
        round(17),
        Turn::say("WHOLE"),
        Turn::say("Done."),
    ];
    let lab = Lab::new(first.chain(rest));
    let id = lab.say("go");
    assert_eq!(lab.answer(id), "model Done.");
    assert_eq!(asked(&lab), (3, 18));
    kept_after(&lab, "WHOLE");
    assert!(matches!(ends(&lab)[..], [CompactionEnd::Compacted { .. }]));
}

#[test]
fn a_summary_that_fails_while_the_run_waits_is_told_and_written_anew() {
    let rest = [busy(), round(9), broken(), Turn::say("WHOLE")];
    let lab = near_the_limit(rest.into_iter().chain([Turn::say("Done.")]));
    lab.pass(2000);
    let [told, CompactionEnd::Compacted { .. }] = &ends(&lab)[..] else {
        panic!("{:?}", ends(&lab));
    };
    assert_eq!(*told, failed("no"));
    kept_after(&lab, "WHOLE");
    assert_eq!(lab.live(), Live::default());
}

#[test]
fn a_summary_is_followed_by_the_calls_that_still_run_when_it_is_placed() {
    let begun = [
        later("a", "nap", "build", 9000),
        later("b", "echo", "test", 1000),
        later("c", "echo", "serve", 9000),
    ];
    let rest = [busy(), round(9), Turn::say("AHEAD"), Turn::say("Done.")];
    let lab = Lab::new(begun.into_iter().chain((1..=8).map(round)).chain(rest));
    lab.say("go");
    let numbers: Vec<u64> = lab.live().background.iter().map(|call| call.id.0).collect();
    // The test ends while the run waits for the summary.
    lab.pass(2000);
    let list = format!(
        "</summary>\n\nThese commands still run in the background. A message comes when one ends.\n\
         - {}: \"build\" for 9000\n- {}: \"serve\" for 9000",
        numbers[0], numbers[2]
    );
    let seen = lab.seen();
    assert!(seen[0].ends_with(&list), "{}", seen[0]);
}

#[test]
fn a_summary_for_a_model_with_less_room_is_not_used_when_much_came_after_it() {
    let use_model = |lab: &Lab, model: &str| {
        let model = Some(model.parse().unwrap());
        let chat = lab.chat();
        let configured = chat.configure(|settings| settings.model = model);
        lab.machine.run(configured).unwrap();
    };
    let lab = near_the_limit([busy(), round(9), Turn::say("AHEAD"), Turn::say("Done.")]);
    // Nobody knows a limit of this model, so the run needs no summary any more.
    use_model(&lab, "scripted/other");
    lab.pass(2000);
    assert_eq!(asked(&lab), (2, 10));
    assert_eq!(ends(&lab), [CompactionEnd::Aborted]);
    assert_eq!(lab.live(), Live::default());

    lab.model.add(["Hm.", "WHOLE", "Next."].map(Turn::say));
    lab.say(&"x".repeat(115_500));
    use_model(&lab, "scripted/one");
    lab.say("next");
    assert_eq!(asked(&lab), (3, 12));
    kept_after(&lab, "WHOLE");
}
