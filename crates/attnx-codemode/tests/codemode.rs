//! What a model can rely on when it writes a program that calls the tools.

#[path = "../../attnx-agent/tests/lab/mod.rs"]
mod lab;

use attnx_agent::*;
use attnx_codemode::CodeMode;
use attnx_kernel::{Delivery, SubmissionId};
use attnx_models::*;
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use lab::*;
use serde_json::json;

fn with_code_mode(host: Host) -> Host {
    set_work_drain(attnx_codemode::wait_for_stretches);
    host.tool(CodeMode)
}

/// The model writes the program, and then says that it is done.
fn start(code: &str) -> (Lab, SubmissionId) {
    let program = Turn::call("p", "codemode", json!({"code": code}));
    let lab = Lab::with(with_code_mode, [program, Turn::say("Done.")]);
    let id = lab.say("go");
    (lab, id)
}

/// The process is killed while the program runs.
fn crash(lab: Lab) -> Lab {
    lab.crash([Turn::say("Done.")])
}

/// What the model gets of the program.
fn result(lab: &Lab, id: SubmissionId) -> String {
    assert_eq!(lab.answer(id), "model Done.");
    let mut lines = lab.transcript().into_iter();
    lines.find(|line| line.starts_with("tool#p")).unwrap()
}

fn result_of(code: &str) -> String {
    let (lab, id) = start(code);
    result(&lab, id)
}

fn log(lab: &Lab) -> Vec<String> {
    lab.record.tools.borrow().clone()
}

#[test]
fn a_program_calls_tools_and_the_model_gets_what_it_returns() {
    let code = r#"
        const texts: string[] = ["one", "two"];
        const said = await Promise.all(texts.map((text) => tools.echo({ text })));
        console.log("said", said.length);
        return { said };
    "#;
    let returned = "tool#p said 2\n{\"said\":[\"one\",\"two\"]}";
    assert_eq!(result_of(code), returned);
    assert_eq!(result_of("return 'as it is'"), "tool#p as it is");
    assert_eq!(result_of("await 0"), "tool#p The call put nothing out.");
}

#[test]
fn a_call_that_fails_throws_what_the_tool_said() {
    let code = r#"
        for (const text of ["bad", 1]) {
            try { await tools.echo({ text }) } catch (error) { console.log(error.message) }
        }
        return "went on";
    "#;
    let wrong = "The arguments of echo are wrong: invalid type: integer `1`, expected a string";
    let expected = format!("tool#p it broke\n{wrong}\nwent on");
    assert_eq!(result_of(code), expected);
}

#[test]
fn a_model_hears_why_its_program_failed_and_what_it_had_done() {
    let code = "await tools.echo({text: 'one'});\nawait tools.echo({text: 'bad'});";
    let expected = "tool#p error The program failed: Error: it broke\n\
                    It had made these calls, and nothing undoes them:\n\
                    - echo {\"text\":\"one\"}: done\n\
                    - echo {\"text\":\"bad\"}: it broke";
    assert_eq!(result_of(code), expected);
    for (code, why) in [
        ("const a = 1;\nconst b = ;", "at program:2:11"),
        ("const a = {};\na.b.c;", "(program:2:1)"),
        (
            "await tools.echo('one')",
            "takes its arguments as one object",
        ),
        (
            "return fetch('https://example.com')",
            "Unknown identifier 'fetch'",
        ),
        (
            "await new Promise(() => {})",
            "waited for something that no call brings",
        ),
    ] {
        let result = result_of(code);
        assert!(
            result.starts_with("tool#p error The program failed: "),
            "{result}"
        );
        assert!(result.contains(why), "{result}");
    }
    let lost = result_of("tools.echo({text: 'bad'}); return await tools.echo({text: 'one'})");
    assert_eq!(
        lost,
        "tool#p Nothing caught this error: Error: it broke\none"
    );
}

#[test]
fn calls_that_a_program_does_not_wait_for_end_with_it() {
    let (lab, id) =
        start("tools.nap({text: 'long', takes: 100}); return await tools.echo({text: 'one'})");
    let expected = "tool#p one + It did not wait for these calls:\n\
                    - nap {\"text\":\"long\",\"takes\":100}: nap was aborted. It may have done a part \
                    of its work.";
    assert_eq!(result(&lab, id), expected);
    assert_eq!(log(&lab), ["long began", "one began", "long stopped"]);
}

#[test]
fn a_model_hears_of_the_calls_that_a_program_made_too_late() {
    let code =
        "['one', 'two'].forEach(async (text) => { await tools.echo({ text }) }); return 'all'";
    let (lab, id) = start(code);
    let expected = "tool#p all + It did not wait for these calls:\n\
                    - echo {\"text\":\"one\"}: it never began\n\
                    - echo {\"text\":\"two\"}: it never began";
    assert_eq!(result(&lab, id), expected);
    assert!(log(&lab).is_empty());
}

#[test]
fn a_tool_gets_the_arguments_of_a_program_or_the_program_hears_why_not() {
    let cut = "return await tools.echo({text: '😀 one'.slice(1)})";
    assert_eq!(result_of(cut), "tool#p \u{fffd} one");
    let deep = "let deep = []; for (let i = 0; i < 200; i++) deep = [deep];
        try { await tools.echo({text: 'one', deep}) } catch (error) { return error.message }";
    let result = result_of(deep);
    let expected = "tool#p echo cannot take these arguments: recursion limit exceeded";
    assert!(result.starts_with(expected), "{result}");
}

#[test]
fn whatever_a_program_throws_the_model_gets_a_text_of_a_sane_size() {
    for (code, why) in [
        ("throw 1n", "Uncaught 1"),
        ("throw undefined", "Uncaught undefined"),
        ("throw { code: 7 }", "Uncaught {\"code\":7}"),
        (
            "throw { toJSON() { throw 1 } }",
            "Uncaught, and what was thrown has no text",
        ),
        ("throw Object.assign(new Error('one'), { stack: 7 })", "7"),
    ] {
        let expected = format!("tool#p error The program failed: {why}");
        assert_eq!(result_of(code), expected);
    }
    let long = result_of("throw new Error('x'.repeat(5_000_000) + ' the end')");
    assert!(long.contains("failed: Error: xx") && long.contains("x the end\n"));
    assert!(long.len() < MAX_BYTES + 100, "{}", long.len());
}

#[test]
fn a_program_that_makes_many_calls_at_once_gets_every_result() {
    let code = r#"
        const naps = Array.from({ length: 40 }, (_, i) => tools.nap({ text: `${i}`, takes: 10 }));
        return (await Promise.all(naps)).join(" ");
    "#;
    let (lab, id) = start(code);
    let begun = log(&lab).len();
    assert!(begun > 1 && begun < 40, "{begun}");
    for _ in 0..40 {
        lab.pass(10);
    }
    let all: Vec<String> = (0..40).map(|number| number.to_string()).collect();
    assert_eq!(result(&lab, id), format!("tool#p {}", all.join(" ")));
}

/// Hears three results in another order than it asked for them, and makes calls that depend on that
/// order, on chance and on the time.
const TANGLED: &str = r#"
    const heard = [];
    const say = async (tool, text, takes) => {
        try { return await tools[tool]({ text, takes }) } catch (error) { return `lost ${text}` }
    };
    const nap = async (text, takes) => heard.push(await say("nap", text, takes));
    await Promise.all([nap("a", 30), nap("b", 20), nap("c", 10)]);
    const order = heard.join(" ");
    const first = await say("echo", order, 0);
    const chance = `${Math.random()} ${Date.now()}`;
    const second = await say("echo", chance, 0);
    return [order, [order, `lost ${order}`].includes(first), [chance, `lost ${chance}`].includes(second)].join();
"#;

#[test]
fn a_crash_at_any_moment_costs_no_call_that_had_ended_and_repeats_none() {
    let mut lost = 3;
    for steps in 0.. {
        let (lab, id) = start(TANGLED);
        lab.machine.hold_disk();
        for step in 0..steps {
            match step % 4 {
                0 => lab.pass(10),
                _ => lab.machine.finish_one_sync(),
            }
        }
        if lab.chat().wait_for(id).now_or_never().is_some() {
            break;
        }
        let lab = crash(lab);
        lab.machine.release_disk();
        for _ in 0..4 {
            lab.pass(10);
        }
        // The model is asked again after a wait, when the crash cut its answer off.
        lab.pass(2000);
        let result = result(&lab, id);
        assert!(result.ends_with(",true,true"), "{steps}: {result}");
        let still_lost = result.matches("lost").count();
        assert!(still_lost <= lost, "{steps}: {result}");
        lost = still_lost;
        let mut began = log(&lab);
        began.sort();
        let calls = began.len();
        began.dedup();
        assert_eq!(began.len(), calls, "{steps}: {began:?}");
    }
    assert_eq!(lost, 0);
}

/// The slow call has a result too, once it is stopped, but the program did not hear it first.
#[test]
fn what_a_program_heard_first_stays_first_after_a_crash() {
    let code = r#"
        const nap = (text, takes) => tools.nap({ text, takes });
        try { return "won by " + await Promise.race([nap("slow", 1000), nap("fast", 10)]) }
        catch { return await tools.echo({ text: "all lost" }) }
    "#;
    let mut crashes = 0;
    for steps in 0.. {
        let (lab, id) = start(code);
        lab.pass(9);
        lab.machine.hold_disk();
        lab.pass(1);
        for _ in 0..steps {
            lab.machine.finish_one_sync();
        }
        if lab.chat().wait_for(id).now_or_never().is_some() {
            break;
        }
        let fast_ended = steps > 0;
        let lab = crash(lab);
        lab.machine.release_disk();
        lab.pass(2000);
        let result = result(&lab, id);
        if fast_ended {
            assert!(
                result.starts_with("tool#p won by fast"),
                "{steps}: {result}"
            );
            assert!(!log(&lab).contains(&"all lost began".into()), "{steps}");
        }
        crashes += 1;
    }
    assert!(crashes > 3, "{crashes}");
}

#[test]
fn a_program_that_gets_further_each_time_is_not_given_up() {
    let code =
        "for (let i = 0; i < 9; i++) await tools.look({text: `${i}`, takes: 10}); return 'all'";
    let (mut lab, id) = start(code);
    for _ in 0..9 {
        lab = crash(lab);
        lab.pass(10);
    }
    assert_eq!(result(&lab, id), "tool#p all");
}

/// Something that a newer host offers.
struct New;

impl Tool for New {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "new".into(),
            description: "Is new.".into(),
            parameters: json!({"type": "object"}),
        }
    }

    fn run<'a>(&'a self, _: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async { Ok(ToolOutput::text("new")) }.boxed_local()
    }
}

#[test]
fn a_program_that_does_something_else_after_a_crash_ends() {
    let code = "return await tools[tools.new ? 'new' : 'nap']({text: 'one', takes: 10})";
    let (lab, id) = start(code);
    let newer = |host| with_code_mode(host).tool(New);
    let lab = lab.upgrade(newer, [Turn::say("Done.")]);
    let result = result(&lab, id);
    assert!(
        result.contains("it did not make the same calls again"),
        "{result}"
    );
    assert!(result.contains("nap {\"text\":\"one\""), "{result}");
}

#[test]
fn a_call_of_a_program_waits_for_a_persons_word_as_any_other() {
    let code = r#"
        const one = await tools.nap({ text: "one" });
        try { await tools.nap({ text: "two" }) } catch (error) { return `${one}, but ${error.message}` }
    "#;
    let program = Turn::call("p", "codemode", json!({"code": code}));
    let lab = Lab::with(with_code_mode, [program]);
    lab.configure(|settings| settings.free_tools = Some(vec!["codemode".into()]));
    let id = lab.say("go");
    let lab = crash(lab);
    assert!(log(&lab).is_empty());
    assert_eq!(decide(&lab, Decision::Allow), Delivery::Delivered);
    assert_eq!(log(&lab), ["one began"]);
    let words = "Not twice.".into();
    decide(&lab, Decision::Refuse { words });
    assert_eq!(result(&lab, id), "tool#p one, but Not twice.");
    assert_eq!(log(&lab), ["one began"]);
}

#[test]
fn a_program_waits_for_a_person_as_long_as_it_takes() {
    let code = "console.log('so far'); return await tools.nap({ text: 'one' })";
    let program = Turn::call("p", "codemode", json!({"code": code}));
    let mut lab = Lab::with(with_code_mode, [program]);
    lab.configure(|settings| settings.free_tools = Some(vec!["codemode".into()]));
    let id = lab.say("go");
    for _ in 0..12 {
        lab.pass(1000);
        lab = crash(lab);
    }
    lab.pass(1000);
    assert_eq!(decide(&lab, Decision::Allow), Delivery::Delivered);
    assert_eq!(result(&lab, id), "tool#p so far\none");
    assert_eq!(log(&lab), ["one began"]);
}

#[test]
fn a_call_does_not_outlive_its_program_on_a_host_without_code_mode() {
    let code = "return await tools.nap({ text: 'one' })";
    let program = Turn::call("p", "codemode", json!({"code": code}));
    for rests in [false, true] {
        let lab = Lab::with(with_code_mode, [program.clone()]);
        lab.configure(|settings| settings.free_tools = Some(vec!["codemode".into()]));
        let id = lab.say("go");
        lab.pass(if rests { 1000 } else { 0 });
        let lab = lab.upgrade(|host| host, [Turn::say("Done.")]);
        if rests {
            // Until then, a host with code mode could still go on with it.
            let words = "No.".into();
            decide(&lab, Decision::Refuse { words });
        }
        let result = result(&lab, id);
        assert!(result.contains("codemode was interrupted"), "{result}");
        assert!(lab.live().tools.is_empty());
        assert!(log(&lab).is_empty());
    }
}

#[test]
fn an_abort_stops_a_program_and_its_calls() {
    let (lab, id) = start("console.log('so far'); await tools.nap({text: 'long', takes: 100})");
    lab.machine.run(lab.chat().abort()).unwrap();
    lab.machine.work();
    assert_eq!(lab.why(id).0, "aborted");
    assert_eq!(log(&lab), ["long began", "long stopped"]);
    let last = lab.transcript().pop().unwrap();
    assert!(
        last.starts_with("tool#p error so far\n + codemode was aborted."),
        "{last}"
    );
    assert_eq!(lab.live().run, None);
}

#[test]
fn a_program_that_never_ends_is_stopped() {
    let result = result_of("console.log('so far'); while (true) {}");
    let expected = "tool#p error so far\n + The program failed: It computed for too long";
    assert!(result.starts_with(expected), "{result}");
}

#[test]
fn a_program_that_never_ends_is_stopped_also_when_it_awaits() {
    let result = result_of("while (true) await 0");
    assert!(result.contains("It computed for too long"), "{result}");
}

#[test]
fn a_regular_expression_that_never_ends_is_stopped() {
    // Of all that take too many steps, one that a build without optimization is through with at once.
    let result = result_of(r"return /^(a+)\1*?b/.test('a'.repeat(100_000))");
    assert!(result.contains("It computed for too long"), "{result}");
}

#[test]
fn a_program_cannot_make_calls_that_hold_too_much() {
    let code = r#"
        const text = "x".repeat(1_000_000);
        const calls = Array.from({ length: 1000 }, () => tools.echo({ text }));
        const ended = await Promise.allSettled(calls);
        const done = ended.filter((call) => call.status === "fulfilled").length;
        const again = await tools.echo({ text: "again" });
        return `${done} ${again} ${ended.at(-1).reason.message}`;
    "#;
    let result = result_of(code);
    let expected = "tool#p 16 again The calls that have no result yet would hold more than 16 MB";
    assert!(result.starts_with(expected), "{result}");
}

#[test]
fn a_program_that_takes_all_memory_is_stopped() {
    for one in ["'x'.repeat(1000) + all.length", "{number: all.length}"] {
        let result = result_of(&format!("const all = []; while (true) all.push({one})"));
        assert!(result.contains("It held more than 64 MB"), "{result}");
    }
}

#[test]
fn values_stored_by_a_program_outlive_it_and_stay_detached() {
    let first = Turn::call(
        "p1",
        "codemode",
        json!({"code": r#"
            const shared = { ok: true };
            store("a", { list: [1, 2], opt: undefined, pair: [shared, shared] });
            store("n", null);
            store("cut", "😀x".slice(1));
            const copy = load("a");
            copy.list.push(99);
            return JSON.stringify([load("a").list, load("missing") === undefined, load("cut")]);
        "#}),
    );
    let second = Turn::call(
        "p2",
        "codemode",
        json!({"code": r#"
            const before = load("a");
            const nul = load("n");
            store("a", undefined);
            return JSON.stringify([before.list, before.pair.length, "opt" in before, nul, load("a") === undefined]);
        "#}),
    );
    let third = Turn::call(
        "p3",
        "codemode",
        json!({"code": r#"
            return JSON.stringify([load("a") === undefined, load("n"), load("cut")]);
        "#}),
    );
    let lab = Lab::with(with_code_mode, [first, second, third, Turn::say("Done.")]);
    let id = lab.say("go");
    assert_eq!(lab.answer(id), "model Done.");
    let transcript = lab.transcript();
    assert!(
        transcript.contains(&"tool#p1 [[1,2],true,\"\u{fffd}x\"]".to_string()),
        "{transcript:?}"
    );
    assert!(
        transcript.contains(&"tool#p2 [[1,2],2,false,null,true]".to_string()),
        "{transcript:?}"
    );
    assert!(
        transcript.contains(&"tool#p3 [true,null,\"\u{fffd}x\"]".to_string()),
        "{transcript:?}"
    );
}

#[test]
fn store_enforces_json_and_size_limits_without_losing_prior_values() {
    let code = r#"
        const fails = (fn) => {
            try { fn(); return null; } catch (error) { return error.message; }
        };
        store("keep", "original");
        const badKeys = [
            fails(() => store("", 1)),
            fails(() => store(123, 1)),
            fails(() => load(123)),
        ];
        let deep = [];
        for (let i = 0; i < 200; i += 1) deep = [deep];
        const badValues = [
            fails(() => store("x", NaN)),
            fails(() => store("x", Infinity)),
            fails(() => store("x", -Infinity)),
            fails(() => store("x", 1n)),
            fails(() => store("x", () => {})),
            fails(() => store("x", Symbol("s"))),
            fails(() => store("x", new Set([1]))),
            fails(() => store("x", new Map())),
            fails(() => store("x", /re/)),
            fails(() => store("x", new Date())),
            fails(() => store("x", [1, undefined])),
            fails(() => store("x", deep)),
        ];
        // Multibyte UTF-8: 132,000 'é' chars are 264,000 bytes (> 256 KiB) despite JS .length < 256 KiB.
        const tooBig = fails(() => store("keep", "é".repeat(132_000)));
        const stillKeep = load("keep");

        const chunk = "a".repeat(240_000);
        store("k1", chunk);
        store("k2", chunk);
        store("k3", chunk);
        store("k4", chunk);
        const overTotal = fails(() => store("k5", "b".repeat(100_000)));
        const k4Intact = load("k4").length === 240_000;
        store("k1", undefined);
        store("k5", "b".repeat(100_000));
        const k5Saved = load("k5").length === 100_000;
        return JSON.stringify({
            allBadKeys: badKeys.every(Boolean),
            allBadValues: badValues.every(Boolean),
            tooBig: Boolean(tooBig && tooBig.includes("256 KiB")),
            stillKeep,
            overTotal: Boolean(overTotal && overTotal.includes("1024 KiB")),
            k4Intact,
            k5Saved,
        });
    "#;
    let out = result_of(code);
    assert_eq!(
        out,
        r#"tool#p {"allBadKeys":true,"allBadValues":true,"tooBig":true,"stillKeep":"original","overTotal":true,"k4Intact":true,"k5Saved":true}"#
    );
}

#[test]
fn failed_and_aborted_programs_store_nothing() {
    let seed = Turn::call(
        "p1",
        "codemode",
        json!({"code": r#"store("k", "initial"); return "ok""#}),
    );
    let fail = Turn::call(
        "p2",
        "codemode",
        json!({"code": r#"store("k", "broken"); store("extra", 1); throw new Error("boom")"#}),
    );
    let check_after_fail = Turn::call(
        "p3",
        "codemode",
        json!({"code": r#"return JSON.stringify([load("k"), load("extra") === undefined])"#}),
    );
    let slow = Turn::call(
        "p4",
        "codemode",
        json!({"code": r#"store("k", "aborted"); await tools.nap({text: "long", takes: 100})"#}),
    );
    let check_after_abort = Turn::call(
        "p5",
        "codemode",
        json!({"code": r#"return JSON.stringify([load("k"), load("extra") === undefined])"#}),
    );
    let lab = Lab::with(
        with_code_mode,
        [
            seed,
            fail,
            check_after_fail,
            Turn::say("After fail."),
            slow,
            check_after_abort,
            Turn::say("After abort."),
        ],
    );
    let id1 = lab.say("first");
    assert_eq!(lab.answer(id1), "model After fail.");
    let id2 = lab.say("abort me");
    lab.machine.run(lab.chat().abort()).unwrap();
    lab.machine.work();
    assert_eq!(lab.why(id2).0, "aborted");
    let id3 = lab.say("check");
    assert_eq!(lab.answer(id3), "model After abort.");
    let transcript = lab.transcript();
    assert!(
        transcript.contains(&r#"tool#p3 ["initial",true]"#.to_string()),
        "{transcript:?}"
    );
    assert!(
        transcript.contains(&r#"tool#p5 ["initial",true]"#.to_string()),
        "{transcript:?}"
    );
}

#[test]
fn parallel_programs_merge_independent_keys_and_enforce_total_limit() {
    let both = Turn::call(
        "p1",
        "codemode",
        json!({"code": r#"await tools.nap({text: "p1", takes: 10}); store("a", 1); return "p1""#}),
    )
    .and_call(
        "p2",
        "codemode",
        json!({"code": r#"await tools.nap({text: "p2", takes: 20}); store("b", 2); return "p2""#}),
    );
    let read_both = Turn::call(
        "p3",
        "codemode",
        json!({"code": r#"return JSON.stringify([load("a"), load("b")])"#}),
    );
    let heavy = |prefix: &str, takes: u64| {
        format!(
            r#"await tools.nap({{text: "{prefix}", takes: {takes}}}); const v = "x".repeat(200_000); store("{prefix}1", v); store("{prefix}2", v); store("{prefix}3", v); return "{prefix}""#
        )
    };
    let race = Turn::call("p4", "codemode", json!({"code": heavy("a", 10)})).and_call(
        "p5",
        "codemode",
        json!({"code": heavy("b", 20)}),
    );
    let check = Turn::call(
        "p6",
        "codemode",
        json!({"code": r#"return JSON.stringify([Boolean(load("a1")), Boolean(load("b1"))])"#}),
    );
    let lab = Lab::with(
        with_code_mode,
        [both, read_both, race, check, Turn::say("Done.")],
    );
    let id = lab.say("go");
    for _ in 0..4 {
        lab.pass(10);
    }
    assert_eq!(lab.answer(id), "model Done.");
    let transcript = lab.transcript();
    assert!(
        transcript.contains(&"tool#p3 [1,2]".to_string()),
        "{transcript:?}"
    );
    let p4 = transcript
        .iter()
        .find(|line| line.starts_with("tool#p4"))
        .unwrap();
    let p5 = transcript
        .iter()
        .find(|line| line.starts_with("tool#p5"))
        .unwrap();
    assert_eq!(p4, "tool#p4 a");
    assert!(
        p5.starts_with("tool#p5 error") && p5.contains("Could not save stored values"),
        "{p5}"
    );
    assert!(
        transcript.contains(&"tool#p6 [true,false]".to_string()),
        "{transcript:?}"
    );
}

#[test]
fn a_program_waiting_for_approval_across_crashes_replays_from_its_start_values() {
    let seed = Turn::call(
        "p0",
        "codemode",
        json!({"code": r#"store("v", "before"); return "seeded""#}),
    );
    let parallel = Turn::call(
        "p1",
        "codemode",
        json!({"code": r#"
            const seen = load("v");
            const heard = await tools.nap({ text: seen });
            store("from_p1", `${seen}:${heard}`);
            return heard;
        "#}),
    )
    .and_call(
        "p2",
        "codemode",
        json!({"code": r#"store("v", "changed_by_p2"); return "updated""#}),
    );
    let verify = Turn::call(
        "p3",
        "codemode",
        json!({"code": r#"return JSON.stringify([load("v"), load("from_p1")])"#}),
    );
    let mut lab = Lab::with(with_code_mode, [seed, parallel]);
    lab.configure(|settings| settings.free_tools = Some(vec!["codemode".into()]));
    let id = lab.say("go");
    // p2 has already updated Store to "changed_by_p2"; p1 sleeps waiting on approval for nap("before").
    for _ in 0..3 {
        lab.pass(1000);
        lab = lab.crash([verify.clone(), Turn::say("Done.")]);
    }
    lab.pass(1000);
    assert_eq!(decide(&lab, Decision::Allow), Delivery::Delivered);
    assert_eq!(lab.answer(id), "model Done.");
    let transcript = lab.transcript();
    assert!(
        transcript.contains(&r#"tool#p3 ["changed_by_p2","before:before"]"#.to_string()),
        "{transcript:?}"
    );
    assert_eq!(log(&lab), ["before began"]);
}

#[test]
fn a_fork_sees_the_kept_values_as_of_its_entry() {
    let first = Turn::call(
        "p1",
        "codemode",
        json!({"code": r#"store("stage", 1); return "one""#}),
    );
    let second = Turn::call(
        "p2",
        "codemode",
        json!({"code": r#"store("stage", 2); store("extra", true); return "two""#}),
    );
    let check_parent = Turn::call(
        "p3",
        "codemode",
        json!({"code": r#"return JSON.stringify([load("stage"), load("extra")])"#}),
    );
    let check_fork = Turn::call(
        "p4",
        "codemode",
        json!({"code": r#"return JSON.stringify([load("stage"), load("extra") === undefined])"#}),
    );
    let lab = Lab::with(
        with_code_mode,
        [first, Turn::say("First."), second, Turn::say("Second.")],
    );
    let id1 = lab.say("one");
    assert_eq!(lab.answer(id1), "model First.");
    let at_first = lab.entries().last().unwrap().id;
    let id2 = lab.say("two");
    assert_eq!(lab.answer(id2), "model Second.");

    lab.model.add([check_parent, Turn::say("Parent.")]);
    let id3 = lab.say("parent");
    assert_eq!(lab.answer(id3), "model Parent.");
    assert!(lab.transcript().contains(&"tool#p3 [2,true]".to_string()));

    let fork = lab.fork(at_first);
    lab.model.add([check_fork, Turn::say("Fork.")]);
    let fork_id = lab.machine.run(fork.submit(Input::text("fork"))).unwrap();
    lab.machine.work();
    lab.machine.run(fork.wait_for(fork_id)).unwrap();
    let fork_entries = lab.machine.run(fork.entries(None)).unwrap();
    let fork_lines: Vec<String> = fork_entries
        .into_iter()
        .flat_map(|entry| entry.model.unwrap_or_default())
        .map(|message| line(&serde_json::from_value(message).unwrap()))
        .collect();
    assert!(
        fork_lines.contains(&"tool#p4 [1,true]".to_string()),
        "{fork_lines:?}"
    );
}

#[test]
fn compaction_lists_kept_keys_and_values_survive_it() {
    let seed = Turn::call(
        "p1",
        "codemode",
        json!({"code": r#"store("beta", "hello"); store("alpha", [1, 2, 3]); return "saved""#}),
    );
    let verify = Turn::call(
        "p2",
        "codemode",
        json!({"code": r#"return JSON.stringify([load("alpha"), load("beta")])"#}),
    );
    let lab = Lab::with(
        with_code_mode,
        [
            seed,
            Turn::say("Saved."),
            Turn::say("Long."),
            Turn::say("The summary."),
            verify,
            Turn::say("Loaded."),
        ],
    );
    let id1 = lab.say("save");
    assert_eq!(lab.answer(id1), "model Saved.");
    let id2 = lab.say(&"x".repeat(90_000));
    assert_eq!(lab.answer(id2), "model Long.");
    let compact = lab
        .machine
        .run(lab.chat().compact(Compact::default()))
        .unwrap();
    lab.machine.work();
    lab.machine.run(lab.chat().wait_for(compact)).unwrap();
    let id3 = lab.say("load again");
    assert_eq!(lab.answer(id3), "model Loaded.");

    let seen = lab.seen();
    let summary = seen
        .iter()
        .find(|line| line.contains("</summary>"))
        .unwrap();
    assert!(
        summary.contains(
            "Values kept in the codemode store (read with `load(key)`):\n\
             - alpha (7 bytes)\n\
             - beta (7 bytes)"
        ),
        "{summary}"
    );
    assert!(
        lab.transcript()
            .contains(&r#"tool#p2 [[1,2,3],"hello"]"#.to_string()),
        "{:?}",
        lab.transcript()
    );
}

#[test]
fn programs_can_shadow_store_and_load_and_handle_many_writes_and_bounded_compaction_recall() {
    // 1. User code can declare top-level `const store` / `const load` without colliding.
    assert_eq!(
        result_of("const store = 1; const load = 2; return store + load"),
        "tool#p 3"
    );

    // 2. Many writes in a loop stay linear and fast, and compaction recall stays bounded.
    let fill = Turn::call(
        "p1",
        "codemode",
        json!({"code": r#"
            for (let i = 0; i < 2000; i += 1) store(`k${String(i).padStart(4, "0")}`, i);
            store("z".repeat(400), "long-key");
            return "filled";
        "#}),
    );
    let check = Turn::call(
        "p2",
        "codemode",
        json!({"code": r#"return JSON.stringify([load("k1999"), load("z".repeat(400))])"#}),
    );
    let lab = Lab::with(
        with_code_mode,
        [
            fill,
            Turn::say("Filled."),
            Turn::say("Long."),
            Turn::say("The summary."),
            check,
            Turn::say("Checked."),
        ],
    );
    let id1 = lab.say("fill");
    assert_eq!(lab.answer(id1), "model Filled.");
    let id2 = lab.say(&"x".repeat(90_000));
    assert_eq!(lab.answer(id2), "model Long.");
    let compact = lab
        .machine
        .run(lab.chat().compact(Compact::default()))
        .unwrap();
    lab.machine.work();
    lab.machine.run(lab.chat().wait_for(compact)).unwrap();
    let id3 = lab.say("check");
    assert_eq!(lab.answer(id3), "model Checked.");

    let seen = lab.seen();
    let summary = seen
        .iter()
        .find(|line| line.contains("</summary>"))
        .unwrap();
    assert!(summary.contains("- k0000 (1 bytes)"), "{summary}");
    assert!(summary.contains("- k0049 (2 bytes)"), "{summary}");
    assert!(!summary.contains("- k0050 "), "{summary}");
    assert!(summary.contains("- … and 1951 more keys"), "{summary}");
    assert!(summary.len() < 4_000, "recall too large: {}", summary.len());
    assert!(
        lab.transcript()
            .contains(&r#"tool#p2 [1999,"long-key"]"#.to_string()),
        "{:?}",
        lab.transcript()
    );
}

struct Named {
    name: &'static str,
    program_value: Option<serde_json::Value>,
    is_error: bool,
}

impl Tool for Named {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: "Named test tool.".into(),
            parameters: json!({"type": "object"}),
        }
    }

    fn run<'a>(&'a self, _: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        let name = self.name;
        let program_value = self.program_value.clone();
        let is_error = self.is_error;
        async move {
            if let Some(value) = program_value {
                Ok(ToolOutput {
                    content: vec![Part::text("plain")],
                    notes: vec!["ignored-by-structured-program".into()],
                    program_value: Some(value),
                    is_error,
                    ..ToolOutput::default()
                })
            } else {
                Ok(ToolOutput::text(name))
            }
        }
        .boxed_local()
    }
}

#[test]
fn tools_lookup_tolerates_unambiguous_casing_and_punctuation_and_delivers_program_values() {
    let host = |host: Host| {
        with_code_mode(host)
            .tool(Named {
                name: "foo_bar",
                program_value: None,
                is_error: false,
            })
            .tool(Named {
                name: "foo-bar",
                program_value: None,
                is_error: false,
            })
            .tool(Named {
                name: "to_string",
                program_value: None,
                is_error: false,
            })
            .tool(Named {
                name: "to_json",
                program_value: None,
                is_error: false,
            })
            .tool(Named {
                name: "mcp__context7__resolve-library-id",
                program_value: None,
                is_error: false,
            })
            .tool(Named {
                name: "exit_demo",
                program_value: Some(json!({"name": "exit_demo", "code": 7})),
                is_error: true,
            })
            .tool(Named {
                name: "null_demo",
                program_value: Some(serde_json::Value::Null),
                is_error: true,
            })
    };
    let code = r#"
        const upper = await tools.Echo({ text: "hi" });
        const loud = await tools.ECHO({ text: "yo" });
        const exactA = await tools.foo_bar({});
        const exactB = await tools["foo-bar"]({});
        const ambiguous = tools.fooBar === undefined;
        const noThen = tools.then === undefined;
        const protoSafe = tools.toString === Object.prototype.toString && tools.toJSON === undefined;
        const mcpSnake = await tools.mcp__context7__resolve_library_id({});
        const mcpCamel = await tools.mcp__context7__resolveLibraryId({});
        const demo = await tools.ExitDemo({});
        const dashed = await tools["exit-demo"]({});
        const nul = await tools.null_demo({});
        return {
            upper,
            loud,
            exactA,
            exactB,
            ambiguous,
            noThen,
            protoSafe,
            mcpSnake,
            mcpCamel,
            demo,
            dashedCode: dashed.code,
            nul,
            keysHaveAlias: Object.keys(tools).includes("Echo"),
        };
    "#;
    let program = Turn::call("p", "codemode", json!({"code": code}));
    set_work_drain(attnx_codemode::wait_for_stretches);
    let lab = Lab::with(host, [program, Turn::say("Done.")]);
    let id = lab.say("go");
    assert_eq!(
        result(&lab, id),
        r#"tool#p {"upper":"hi","loud":"yo","exactA":"foo_bar","exactB":"foo-bar","ambiguous":true,"noThen":true,"protoSafe":true,"mcpSnake":"mcp__context7__resolve-library-id","mcpCamel":"mcp__context7__resolve-library-id","demo":{"name":"exit_demo","code":7},"dashedCode":7,"nul":null,"keysHaveAlias":false}"#
    );
    let demo_event = lab.events().into_iter().find_map(|event| match event {
        attnx_telemetry::Event::ToolCalled {
            tool: Some(name),
            output_bytes,
            ..
        } if name == "exit_demo" => Some(output_bytes),
        _ => None,
    });
    assert_eq!(demo_event, Some(r#"{"name":"exit_demo","code":7}"#.len()));
}
