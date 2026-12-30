//! How much memory a program takes from the process that runs it. A file of its own, because the peak
//! is that of a whole process.
#![cfg(target_os = "linux")]

#[path = "../../attnx-agent/tests/lab/mod.rs"]
mod lab;

use attnx_agent::*;
use attnx_codemode::CodeMode;
use attnx_models::*;
use lab::*;
use serde_json::json;

fn peak_mb() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|line| line.starts_with("VmHWM:"));
    let kb = line.unwrap().split_whitespace().nth(1).unwrap();
    kb.parse::<usize>().unwrap() / 1024
}

#[test]
fn a_program_that_makes_long_texts_and_drops_them_stays_small() {
    let code = r#"
        for (let i = 0; i < 300; i++) "x".repeat(1_000_000);
        new Array(300).fill(0).forEach(() => "x".repeat(1_000_000));
        return "made 600 MB";
    "#;
    let program = Turn::call("p", "codemode", json!({"code": code}));
    set_work_drain(attnx_codemode::wait_for_stretches);
    let lab = Lab::with(
        |host: Host| host.tool(CodeMode),
        [program, Turn::say("Done.")],
    );
    let id = lab.say("go");
    assert_eq!(lab.answer(id), "model Done.");
    let transcript = lab.transcript();
    let made = |line: &String| line.contains("made 600 MB");
    assert!(transcript.iter().any(made), "{transcript:?}");
    let peak = peak_mb();
    assert!(peak < 200, "the process had {peak} MB");
}
