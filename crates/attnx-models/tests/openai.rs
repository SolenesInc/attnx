//! OpenAI's API, played back from `tests/openai`. The first six come from the fixtures of Sigma,
//! https://github.com/SolenesInc/sigma. Those that name a date are recordings.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;

use attnx_models::*;
use futures::executor::block_on;
use futures::future::{LocalBoxFuture, ready};
use futures::{FutureExt, StreamExt, stream};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Line {
    TranscriptStart {},
    ExpectOutbound { frame: Value },
    EmitInbound { frame: Value },
}

/// Checks each request against the recording and answers with what came back then.
struct Recording(RefCell<VecDeque<Line>>);

impl Recording {
    fn open(name: &str) -> Rc<Self> {
        let path = format!("{}/tests/openai/{name}.ndjson", env!("CARGO_MANIFEST_DIR"));
        let lines = std::fs::read_to_string(path).unwrap();
        let lines = lines
            .lines()
            .map(|line| serde_json::from_str(line).unwrap());
        let mut lines: VecDeque<Line> = lines.collect();
        assert!(matches!(lines.pop_front(), Some(Line::TranscriptStart {})));
        Rc::new(Recording(RefCell::new(lines)))
    }

    fn replies(&self) -> Vec<Value> {
        let mut lines = self.0.borrow_mut();
        std::iter::from_fn(|| match lines.pop_front()? {
            Line::EmitInbound { frame } => Some(frame),
            other => {
                lines.push_front(other);
                None
            }
        })
        .collect()
    }
}

impl Http for Recording {
    fn post(&self, request: HttpRequest) -> LocalBoxFuture<'_, Result<HttpResponse, String>> {
        assert_eq!(request.url, "https://api.openai.com/v1/responses");
        assert!(
            request
                .headers
                .contains(&("authorization", "Bearer sk-test".into()))
        );
        let Some(Line::ExpectOutbound { frame }) = self.0.borrow_mut().pop_front() else {
            panic!("the recording has no request here");
        };
        let sent: Value = serde_json::from_slice(&request.body).unwrap();
        assert!(holds(&sent, &frame), "sent {sent:#}\nrecorded {frame:#}");
        let replies = self.replies();
        let refusal = replies.first().and_then(|reply| reply.get("http"));
        let (status, body) = match refusal {
            Some(http) => {
                let body = http["body"].as_str().map(str::to_owned);
                let body = body.unwrap_or_else(|| http["body"].to_string());
                (http["status"].as_u64().unwrap() as u16, body)
            }
            None => {
                let events = replies.iter();
                let events = events.map(|reply| format!("event: any\r\ndata: {reply}\r\n\r\n"));
                (200, events.collect())
            }
        };
        // Pieces of seven bytes cut lines, line ends and characters apart.
        let pieces: Vec<_> = body
            .as_bytes()
            .chunks(7)
            .map(|piece| Ok(piece.to_vec()))
            .collect();
        ready(Ok(HttpResponse {
            status,
            headers: vec![("retry-after".into(), "1.5".into())],
            body: stream::iter(pieces).boxed_local(),
        }))
        .boxed_local()
    }
}

/// Whether `sent` has all that was recorded. `<any>` stands for any value.
fn holds(sent: &Value, recorded: &Value) -> bool {
    match (sent, recorded) {
        (_, Value::String(any)) if any == "<any>" => true,
        (Value::Object(sent), Value::Object(recorded)) => recorded
            .iter()
            .all(|(key, value)| sent.get(key).is_some_and(|sent| holds(sent, value))),
        (Value::Array(sent), Value::Array(recorded)) => {
            sent.len() == recorded.len()
                && sent
                    .iter()
                    .zip(recorded)
                    .all(|(sent, value)| holds(sent, value))
        }
        _ => sent == recorded,
    }
}

struct Chat {
    provider: OpenAi,
    model: &'static str,
    effort: Option<&'static str>,
    cache_key: Option<&'static str>,
    messages: Vec<Message>,
}

impl Chat {
    fn with(recording: &str, model: &'static str) -> Self {
        let http = Recording::open(recording);
        Chat {
            provider: OpenAi::new(http, "sk-test"),
            model,
            effort: None,
            cache_key: Some("chat"),
            messages: Vec::new(),
        }
    }

    fn say(&mut self, text: &str) {
        self.messages.push(Message::User(UserMessage {
            content: vec![Part::text(text)],
            timestamp: 0,
        }));
    }

    fn tell(&mut self, call: &str, output: &str) {
        self.messages.push(Message::ToolResult(ToolResultMessage {
            tool_call_id: call.into(),
            tool_name: "bash".into(),
            content: vec![Part::text(output)],
            details: None,
            is_error: false,
            timestamp: 0,
        }));
    }

    fn call(&self) -> (AssistantMessage, Result<(), CallError>) {
        let answer = Answer::new(AssistantMessage::pending("openai", self.model, 0));
        let request = Request {
            model: self.model.into(),
            effort: self.effort.map(Into::into),
            messages: self.messages.clone(),
            cache_key: self.cache_key.map(Into::into),
        };
        let ended = block_on(self.provider.answer(request, &answer));
        (answer.into_inner(), ended)
    }

    fn answer(&mut self) -> AssistantMessage {
        let (message, ended) = self.call();
        ended.unwrap();
        self.messages.push(Message::Assistant(message.clone()));
        message
    }
}

fn error_of(recording: &str, model: &'static str) -> CallError {
    let mut chat = Chat::with(recording, model);
    chat.say("hello");
    chat.call().1.unwrap_err()
}

#[test]
fn a_recorded_answer_comes_back_whole() {
    let mut chat = Chat::with("recorded_text_answer", "gpt-5.5");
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
    let mut chat = Chat::with("setup", "gpt-6.2-sol");
    let setup = |sections: &[(&str, &str)], tools: &[&str]| {
        let sections = sections.iter().copied();
        let tools = tools.iter().copied().map(|name| {
            let tool = ToolSpec {
                name: name.into(),
                description: format!("Does {name}"),
                parameters: json!({}),
            };
            (name.into(), tool)
        });
        Setup {
            sections: sections
                .map(|(name, text)| (name.into(), text.into()))
                .collect(),
            tools: tools.collect(),
        }
    };
    let first = setup(&[("task", "Write code."), ("folder", "/work")], &["look"]);
    let second = setup(&[("folder", "/other")], &["look"]);
    let third = setup(&[("folder", "/other")], &["look", "run"]);
    let steps = [("hello", first), ("go on", second), ("and now?", third)];
    let answers = steps.map(|(text, wanted)| {
        chat.say(text);
        let change = Setup::of(&chat.messages).change_to(&wanted, 0).unwrap();
        chat.messages.push(Message::System(change));
        chat.answer().text()
    });
    assert_eq!(answers, ["Hi.", "Yes.", "Now too."]);
}

#[test]
fn a_tool_call_goes_back_with_its_result() {
    let mut chat = Chat::with("tool_call", "gpt-5.5");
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
    let mut chat = Chat::with("reasoning", "gpt-6-luna");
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
    chat.tell(&answer.tool_calls().next().unwrap().id, "README.md\n");
    assert_eq!(chat.answer().text(), "One file.");
    chat.model = "gpt-6.2-sol";
    chat.say("and hidden ones?");
    assert_eq!(chat.answer().stop_reason, StopReason::Length);
}

#[test]
fn reasoning_goes_back_only_when_it_led_to_something() {
    let mut chat = Chat::with("reasoning_cut_short", "gpt-6-luna");
    chat.say("prove it");
    assert_eq!(chat.answer().stop_reason, StopReason::Length);
    chat.say("go on");
    assert_eq!(chat.answer().text(), "Because");
    chat.say("go on");
    assert_eq!(chat.answer().text(), "Done.");
}

#[test]
fn a_request_that_no_other_one_continues_costs_no_place_in_the_cache() {
    let mut chat = Chat::with("not_cached", "gpt-6-luna");
    chat.cache_key = None;
    chat.say("sum this up");
    assert_eq!(chat.answer().text(), "Done.");
}

#[test]
fn a_cut_stream_leaves_what_came_and_can_be_tried_again() {
    let mut chat = Chat::with("stream_cut", "gpt-5.5");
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
            Remedy::Wait(1500),
        ),
        (
            "usage_limit",
            "gpt-5.5",
            "OpenAI: The usage limit has been reached (usage_limit_reached)",
            Remedy::None,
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
