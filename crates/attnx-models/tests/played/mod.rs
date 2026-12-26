//! A provider's API, played back from a file in this folder's neighbours.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::io::Read;
use std::rc::Rc;

use attnx_models::*;
use futures::executor::block_on;
use futures::future::{LocalBoxFuture, ready};
use futures::{FutureExt, StreamExt, stream};
use ruzstd::decoding::StreamingDecoder;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Line {
    TranscriptStart {},
    ExpectOutbound { frame: Value },
    EmitInbound { frame: Value },
}

/// Checks each request against the recording and answers with what came back then.
pub struct Recording {
    lines: RefCell<VecDeque<Line>>,
    url: &'static str,
    headers: &'static [(&'static str, &'static str)],
}

impl Recording {
    /// `name` is the file's path in `tests`. Each request has the `headers`.
    pub fn open(
        name: &str,
        url: &'static str,
        headers: &'static [(&'static str, &'static str)],
    ) -> Rc<Self> {
        let path = format!("{}/tests/{name}.ndjson", env!("CARGO_MANIFEST_DIR"));
        let lines = std::fs::read_to_string(path).unwrap();
        let lines = lines
            .lines()
            .map(|line| serde_json::from_str(line).unwrap());
        let mut lines: VecDeque<Line> = lines.collect();
        assert!(matches!(lines.pop_front(), Some(Line::TranscriptStart {})));
        let lines = RefCell::new(lines);
        Rc::new(Recording {
            lines,
            url,
            headers,
        })
    }

    fn replies(&self) -> Vec<Value> {
        let mut lines = self.lines.borrow_mut();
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
    fn send(&self, request: HttpRequest) -> LocalBoxFuture<'_, Result<HttpResponse, String>> {
        assert_eq!(request.url, self.url);
        for (name, value) in self.headers {
            assert!(
                request.headers.contains(&(*name, (*value).into())),
                "{name}"
            );
        }
        let Some(Line::ExpectOutbound { frame }) = self.lines.borrow_mut().pop_front() else {
            panic!("the recording has no request here");
        };
        let mut body = request.body.expect("a request with a body");
        let zstd = ("content-encoding", "zstd".into());
        if request.headers.contains(&zstd) {
            let mut decoder = StreamingDecoder::new(&body[..]).unwrap();
            let mut decoded = Vec::new();
            decoder.read_to_end(&mut decoded).unwrap();
            body = decoded;
        }
        let sent: Value = serde_json::from_slice(&body).unwrap();
        assert!(holds(&sent, &frame), "sent {sent:#}\nrecorded {frame:#}");
        let replies = self.replies();
        let refusal = replies.first().and_then(|reply| reply.get("http"));
        let mut headers = vec![("retry-after".into(), "1.5".into())];
        let (status, body) = match refusal {
            Some(http) => {
                let more = http["headers"].as_object().into_iter().flatten();
                headers.extend(
                    more.map(|(name, value)| (name.clone(), value.as_str().unwrap().into())),
                );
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
            headers,
            body: stream::iter(pieces).boxed_local(),
        }))
        .boxed_local()
    }
}

/// Whether `sent` has all that was recorded. `<any>` stands for any value, and `<none>` for a field
/// that is not there.
fn holds(sent: &Value, recorded: &Value) -> bool {
    match (sent, recorded) {
        (_, Value::String(any)) if any == "<any>" => true,
        (Value::Object(sent), Value::Object(recorded)) => {
            recorded.iter().all(|(key, value)| match sent.get(key) {
                Some(sent) => holds(sent, value),
                None => value == "<none>",
            })
        }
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

pub struct Chat {
    provider: Box<dyn Provider>,
    pub model: &'static str,
    pub effort: Option<&'static str>,
    pub cache_key: Option<&'static str>,
    pub messages: Vec<Message>,
}

impl Chat {
    pub fn with(provider: impl Provider + 'static, model: &'static str) -> Self {
        Chat {
            provider: Box::new(provider),
            model,
            effort: None,
            cache_key: Some("chat"),
            messages: Vec::new(),
        }
    }

    pub fn say(&mut self, text: &str) {
        self.messages.push(Message::User(UserMessage {
            content: vec![Part::text(text)],
            timestamp: 0,
        }));
    }

    pub fn tell(&mut self, call: &str, output: &str) {
        self.messages.push(Message::ToolResult(ToolResultMessage {
            tool_call_id: call.into(),
            tool_name: "bash".into(),
            content: vec![Part::text(output)],
            details: None,
            is_error: false,
            timestamp: 0,
        }));
    }

    /// Changes the setup to these sections and tools.
    pub fn set_up(&mut self, sections: &[(&str, &str)], tools: &[&str]) {
        let sections = sections.iter().copied();
        let tools = tools.iter().copied().map(|name| {
            let tool = ToolSpec {
                name: name.into(),
                description: format!("Does {name}"),
                parameters: Value::Object(Default::default()),
            };
            (name.into(), tool)
        });
        let wanted = Setup {
            sections: sections
                .map(|(name, text)| (name.into(), text.into()))
                .collect(),
            tools: tools.collect(),
        };
        let change = Setup::of(&self.messages).change_to(&wanted, 0).unwrap();
        self.messages.push(Message::System(change));
    }

    pub fn call(&self) -> (AssistantMessage, Result<(), CallError>) {
        let answer = Answer::new(AssistantMessage::pending(
            self.provider.name(),
            self.model,
            0,
        ));
        let request = Request {
            model: self.model.into(),
            effort: self.effort.map(Into::into),
            messages: self.messages.clone(),
            session: self.cache_key.unwrap_or("chat").into(),
            cache: self.cache_key.is_some(),
        };
        let ended = block_on(self.provider.answer(request, &answer));
        (answer.message.into_inner(), ended)
    }

    pub fn answer(&mut self) -> AssistantMessage {
        let (message, ended) = self.call();
        ended.unwrap();
        self.messages.push(Message::Assistant(message.clone()));
        message
    }
}
