//! Anthropic's API, played back from `tests/anthropic`. The one that is `recorded` comes from the
//! fixtures of Sigma, https://github.com/SolenesInc/sigma. The others are written after Anthropic's
//! documentation of 2026-12-22.

mod played;

use std::rc::Rc;

use attnx_models::*;
use played::{Chat, Recording};
use serde_json::{Value, json};

const URL: &str = "https://api.anthropic.com/v1/messages";
const HEADERS: [(&str, &str); 3] = [
    ("x-api-key", "sk-ant-test"),
    ("anthropic-version", "2026-10-21"),
    (
        "anthropic-beta",
        "inline-tools-2026-09-15,thinking-binding-controls-2026-08-01",
    ),
];

fn chat(recording: &str, model: &'static str) -> Chat {
    let http = Recording::open(&format!("anthropic/{recording}"), URL, &HEADERS);
    Chat::with(
        Anthropic::new(http, "sk-ant-test", Rc::new(Catalog::shipped())),
        model,
    )
}

fn error_of(recording: &str) -> CallError {
    let mut chat = chat(recording, "claude-opus-5-6");
    chat.say("hello");
    chat.call().1.unwrap_err()
}

#[test]
fn a_recorded_tool_call_goes_back_with_its_result() {
    let mut chat = chat("recorded_tool_call", "claude-haiku-5-5");
    chat.say("make made.txt");
    let answer = chat.answer();
    assert_eq!(answer.stop_reason, StopReason::ToolUse);
    let usage = Usage {
        input: 2,
        output: 82,
        cache_read: 15489,
        cache_write: 4660,
        reasoning: 0,
    };
    assert_eq!(answer.usage, usage);
    let call = answer.tool_calls().next().unwrap();
    assert_eq!(call.name, "Bash");
    assert_eq!(
        Value::Object(call.arguments.clone()),
        json!({"command": "touch made.txt", "description": "Create made.txt in current directory"})
    );
    chat.tell(&call.id, "done");
    let answer = chat.answer();
    assert_eq!(answer.text(), "made");
    assert_eq!(answer.stop_reason, StopReason::Stop);
}

#[test]
fn a_change_in_the_setup_comes_after_the_message_that_it_came_with() {
    let mut chat = chat("setup", "claude-opus-5-6");
    chat.set_up(&[("task", "Write code."), ("folder", "/work")], &["look"]);
    chat.say("hello");
    assert_eq!(chat.answer().text(), "Hi.");
    chat.set_up(&[("folder", "/other")], &["look"]);
    chat.say("go on");
    assert_eq!(chat.answer().text(), "Yes.");
    chat.say("and now?");
    chat.set_up(&[("folder", "/other")], &["run"]);
    assert_eq!(chat.answer().text(), "Now too.");
}

#[test]
fn thinking_goes_back_as_it_came() {
    let mut chat = chat("thinking", "claude-opus-5-6");
    chat.effort = Some("low");
    chat.say("list the files");
    let answer = chat.answer();
    assert_eq!(answer.text(), "Let me look.");
    let usage = Usage {
        input: 10,
        output: 20,
        cache_read: 60,
        cache_write: 30,
        reasoning: 12,
    };
    assert_eq!(answer.usage, usage);
    chat.tell("toolu_1", "README.md\n");
    assert_eq!(chat.answer().text(), "One file.");
    chat.model = "claude-sonnet-5-6";
    chat.say("and hidden ones?");
    assert_eq!(chat.answer().text(), "None.");
}

#[test]
fn thinking_goes_back_only_when_it_led_to_something() {
    let mut chat = chat("thinking_cut_short", "claude-opus-5-6");
    chat.say("prove it");
    assert_eq!(chat.answer().stop_reason, StopReason::Length);
    chat.say("go on");
    let answer = chat.answer();
    assert_eq!(answer.text(), "Because");
    assert_eq!(answer.stop_reason, StopReason::Length);
    chat.say("go on");
    assert_eq!(chat.answer().text(), "Done.");
}

#[test]
fn a_request_that_no_other_one_continues_costs_no_place_in_the_cache() {
    let mut chat = chat("not_cached", "claude-opus-5-6");
    chat.cache_key = None;
    chat.set_up(&[("role", "Sum up.")], &[]);
    chat.say("sum this up");
    assert_eq!(chat.answer().text(), "Done.");
}

#[test]
fn a_conversation_goes_on_that_another_provider_began() {
    let mut chat = chat("others_answers", "claude-opus-5-6");
    chat.say("list the files");
    let call = |id: &str, name: &str, arguments: Value| {
        Block::ToolCall(ToolCall {
            id: id.into(),
            name: name.into(),
            arguments: arguments.as_object().unwrap().clone(),
            arguments_error: None,
        })
    };
    let mut answer = AssistantMessage::pending("openai", "gpt-6-luna", 0);
    answer.content = vec![
        Block::Thinking {
            thinking: "Hm.".into(),
            thinking_signature: Some("{\"signature\":\"theirs\"}".into()),
        },
        Block::Text {
            text: "Let me look.".into(),
            text_signature: Some("msg_1".into()),
        },
        call("call_1|fc_1", "bash", json!({"command": "ls"})),
        call("functions.read:0", "read", json!({"path": "a.png"})),
    ];
    chat.messages.push(Message::Assistant(answer));
    chat.tell("call_1|fc_1", "\n");
    chat.tell("functions.read:0", "A picture");
    let Some(Message::ToolResult(result)) = chat.messages.last_mut() else {
        unreachable!()
    };
    result.content.push(Part::Image {
        data: "cGl4ZWxz".into(),
        mime_type: "image/png".into(),
    });
    chat.say("and?");
    assert_eq!(chat.answer().text(), "One picture.");
}

#[test]
fn a_failed_call_goes_back_as_an_error_only_when_it_has_text_alone() {
    let mut chat = chat("failed_calls", "claude-opus-5-6");
    chat.say("open the page");
    let answer = chat.answer();
    let image = Part::Image {
        data: "cGl4ZWxz".into(),
        mime_type: "image/png".into(),
    };
    let results = [
        vec![Part::text("No page.")],
        vec![Part::text("No page."), image],
        vec![Part::text("\n")],
    ];
    for (call, content) in answer.tool_calls().zip(results) {
        chat.messages.push(Message::ToolResult(ToolResultMessage {
            tool_call_id: call.id.clone(),
            tool_name: call.name.clone(),
            content,
            details: None,
            is_error: true,
            timestamp: 0,
        }));
    }
    assert_eq!(chat.answer().text(), "It is gone.");
}

#[test]
fn a_cut_stream_leaves_what_came_and_can_be_tried_again() {
    let mut chat = chat("stream_cut", "claude-opus-5-6");
    chat.say("hello");
    let (message, ended) = chat.call();
    assert_eq!(message.text(), "Hel");
    assert_eq!(message.stop_reason, StopReason::Pending);
    assert_eq!(ended.unwrap_err().remedy, Remedy::Wait(0));
}

#[test]
fn only_an_error_that_can_pass_is_tried_again() {
    for (recording, message, remedy) in [
        (
            "rate_limit",
            "Slow down. (rate_limit_error)",
            Remedy::RateLimit(1500),
        ),
        (
            "spend_limit",
            "The spend limit is reached. (rate_limit_error)",
            Remedy::Limit(Some(Reset::After(1500))),
        ),
        (
            "stream_failed",
            "Overloaded (overloaded_error)",
            Remedy::Wait(0),
        ),
        ("lasting", "Internal server error (api_error)", Remedy::None),
        (
            "gateway",
            "the request was refused with status 502",
            Remedy::Wait(1500),
        ),
        (
            "wrong_key",
            "invalid x-api-key (authentication_error)",
            Remedy::KeyRefused,
        ),
        (
            "refusal",
            "This request was declined. (cyber)",
            Remedy::None,
        ),
        (
            "too_long",
            "prompt is too long: 1000001 tokens > 1000000 maximum (invalid_request_error)",
            Remedy::Shorten,
        ),
        (
            "too_large",
            "Request exceeds the maximum size (request_too_large)",
            Remedy::Shorten,
        ),
    ] {
        let error = CallError::new(format!("Anthropic: {message}"), remedy);
        assert_eq!(error_of(recording), error);
    }
}

#[test]
fn a_model_without_inline_tools_gets_the_current_tools_and_only_the_changed_words_inline() {
    let mut chat = chat("current_tools", "claude-sonnet-5");
    chat.set_up(&[("folder", "/old")], &["look"]);
    chat.say("go");
    chat.set_up(&[("folder", "/new")], &["run"]);
    assert_eq!(chat.answer().text(), "Done.");
}
