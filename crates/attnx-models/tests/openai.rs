//! OpenAI's API, played back from `tests/openai`. The first six come from the fixtures of Sigma,
//! https://github.com/SolenesInc/sigma. Those that name a date are recordings.

mod played;

use std::rc::Rc;

use attnx_models::*;
use futures::FutureExt;
use futures::future::{LocalBoxFuture, ready};
use played::{Chat, Recording};
use serde_json::{Value, json};

const URL: &str = "https://api.openai.com/v1/responses";
const HEADERS: [(&str, &str); 1] = [("authorization", "Bearer sk-test")];

fn chat(recording: &str, model: &'static str) -> Chat {
    let http = Recording::open(&format!("openai/{recording}"), URL, &HEADERS);
    Chat::with(
        OpenAi::new(http, "sk-test", Rc::new(Catalog::shipped())),
        model,
    )
}

fn error_of(recording: &str, model: &'static str) -> CallError {
    let mut chat = chat(recording, model);
    chat.say("hello");
    chat.call().1.unwrap_err()
}

#[test]
fn a_recorded_answer_comes_back_whole() {
    let mut chat = chat("recorded_text_answer", "gpt-5.5");
    chat.say("what does `echo hi` print?");
    let answer = chat.answer();
    assert_eq!(answer.text(), "`echo hi` prints:\n\n```text\nhi\n```");
    assert_eq!(answer.stop_reason, StopReason::Stop);
    let usage = Usage {
        input: 795,
        output: 16,
        ..Usage::default()
    };
    assert_eq!(answer.usage, usage);
}

#[test]
fn the_setup_comes_first_and_its_changes_come_where_they_happened() {
    let mut chat = chat("setup", "gpt-6.2-sol");
    let first = [("task", "Write code."), ("folder", "/work")];
    let steps: [(&str, &[_], &[_]); 3] = [
        ("hello", &first, &["look"]),
        ("go on", &[("folder", "/other")], &["look"]),
        ("and now?", &[("folder", "/other")], &["look", "run"]),
    ];
    let answers = steps.map(|(text, sections, tools)| {
        chat.say(text);
        chat.set_up(sections, tools);
        chat.answer().text()
    });
    assert_eq!(answers, ["Hi.", "Yes.", "Now too."]);
}

#[test]
fn a_tool_call_goes_back_with_its_result() {
    let mut chat = chat("tool_call", "gpt-5.5");
    chat.say("what does echo say?");
    let answer = chat.answer();
    assert_eq!(answer.stop_reason, StopReason::ToolUse);
    let call = answer.tool_calls().next().unwrap();
    assert_eq!(call.name, "Bash");
    assert_eq!(
        Value::Object(call.arguments.clone()),
        json!({"command": "echo hi"})
    );
    chat.tell(&call.id, "hi\n");
    assert_eq!(chat.answer().text(), "It printed hi.");
}

#[test]
fn a_model_gets_its_own_reasoning_back_and_another_model_does_not() {
    let mut chat = chat("reasoning", "gpt-6-luna");
    chat.effort = Some("low");
    chat.say("list the files");
    let answer = chat.answer();
    let thinking = matches!(
        &answer.content[0],
        Block::Thinking { thinking, .. } if thinking == "I need a listing."
    );
    assert!(thinking, "{:?}", answer.content);
    let usage = Usage {
        input: 10,
        output: 20,
        cache_read: 60,
        cache_write: 30,
        reasoning: 12,
    };
    assert_eq!(answer.usage, usage);
    // A previous response from the same model can predate a change from Messages to Responses.
    let Some(Message::Assistant(previous)) = chat.messages.last_mut() else {
        unreachable!()
    };
    previous.content.insert(
        0,
        Block::Thinking {
            thinking: "Old thinking".into(),
            thinking_signature: Some(json!({"signature":"old"}).to_string()),
        },
    );
    chat.tell(&answer.tool_calls().next().unwrap().id, "README.md\n");
    assert_eq!(chat.answer().text(), "One file.");
    chat.model = "gpt-6.2-sol";
    chat.say("and hidden ones?");
    assert_eq!(chat.answer().stop_reason, StopReason::Length);
}

#[test]
fn reasoning_goes_back_only_when_it_led_to_something() {
    let mut chat = chat("reasoning_cut_short", "gpt-6-luna");
    chat.say("prove it");
    assert_eq!(chat.answer().stop_reason, StopReason::Length);
    chat.say("go on");
    assert_eq!(chat.answer().text(), "Because");
    chat.say("go on");
    assert_eq!(chat.answer().text(), "Done.");
}

#[test]
fn a_request_that_no_other_one_continues_costs_no_place_in_the_cache() {
    let mut chat = chat("not_cached", "gpt-6-luna");
    chat.cache_key = None;
    chat.say("sum this up");
    assert_eq!(chat.answer().text(), "Done.");
}

#[test]
fn a_cut_stream_leaves_what_came_and_can_be_tried_again() {
    let mut chat = chat("stream_cut", "gpt-5.5");
    chat.say("hello");
    let (message, ended) = chat.call();
    assert_eq!(message.text(), "Hel");
    assert_eq!(message.stop_reason, StopReason::Pending);
    assert_eq!(ended.unwrap_err().remedy, Remedy::Wait(0));
}

#[test]
fn only_an_error_that_can_pass_is_tried_again() {
    let error = error_of("response_failed", "gpt-5.5");
    assert_eq!(error.message, "OpenAI: The model crashed. (server_error)");
    assert_eq!(error.remedy, Remedy::Wait(0));
    for (recording, model, message, remedy) in [
        (
            "rate_limit",
            "gpt-6-luna",
            "OpenAI: Rate limit reached. (rate_limit_exceeded)",
            Remedy::RateLimit(1500),
        ),
        (
            "rate_limit_in_stream",
            "gpt-5.5",
            "OpenAI: Rate limit reached. (rate_limit_exceeded)",
            Remedy::RateLimit(0),
        ),
        (
            "usage_limit",
            "gpt-5.5",
            "OpenAI: The usage limit has been reached (usage_limit_reached)",
            Remedy::Limit(Some(Reset::After(1500))),
        ),
        (
            "empty_400",
            "gpt-5.5",
            "OpenAI: the request was refused with status 400",
            Remedy::None,
        ),
        (
            "context_overflow",
            "gpt-6-luna",
            "OpenAI: Your input exceeds the context window of this model. Please adjust your \
             input and try again. (context_length_exceeded)",
            Remedy::Shorten,
        ),
    ] {
        assert_eq!(error_of(recording, model), CallError::new(message, remedy));
    }
}

struct SignedIn;

impl Plan for SignedIn {
    fn token<'a>(&'a self, _: Option<&'a str>) -> LocalBoxFuture<'a, Result<String, CallError>> {
        ready(Ok("token".into())).boxed_local()
    }

    fn models(&self) -> Vec<Model> {
        Vec::new()
    }
}

fn chat_on_plan(recording: &str, headers: &'static [(&'static str, &'static str)]) -> Chat {
    let http = Recording::open(&format!("openai/{recording}"), URL, headers);
    Chat::with(
        OpenAi::on_plan(http, Rc::new(SignedIn), Rc::new(Catalog::shipped())),
        "gpt-6-luna",
    )
}

#[test]
fn a_plan_gets_the_tools_in_the_input_and_no_options_for_the_cache() {
    let headers = &[
        ("authorization", "Bearer token"),
        ("content-encoding", "zstd"),
    ];
    let mut chat = chat_on_plan("on_plan", headers);
    chat.set_up(&[("task", "Write code.")], &["look"]);
    chat.say("hello");
    assert_eq!(chat.answer().text(), "Hi.");
    chat.cache_key = None;
    chat.say("sum this up");
    assert_eq!(chat.answer().text(), "Hi.");
}

#[test]
fn an_error_of_a_plan_says_what_helps() {
    for (recording, message, remedy) in [
        (
            "plan_used_up",
            "OpenAI: Usage limit reached. (subscription_sharing_usage_limit_exceeded). See what is \
             left, and set limits, at https://chatgpt.com/settings/usage",
            Remedy::Limit(Some(Reset::At(1_793_491_200_000))),
        ),
        (
            "plan_unknown_now",
            "OpenAI: Try again later. (subscription_sharing_usage_unavailable)",
            Remedy::Wait(1500),
        ),
        ("plan_refused", "OpenAI: No access.", Remedy::SignIn),
    ] {
        let mut chat = chat_on_plan(recording, &[]);
        chat.say("hello");
        assert_eq!(chat.call().1.unwrap_err(), CallError::new(message, remedy));
    }
}
