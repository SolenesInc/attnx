//! A service in place of a model provider.

#![allow(dead_code)]

pub mod catalog;

use std::collections::{HashMap, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{Receiver, channel};
use std::thread;

use serde_json::{Value, json};

/// What the service does with a request.
pub enum Reply {
    Whole(Vec<Value>),
    /// The stream stays open after these events, and nothing more comes.
    Start(Vec<Value>),
    /// The rest of the stream comes after a signal.
    Slow(Vec<Value>, Receiver<()>, Vec<Value>),
    Refuse(u16, Value),
}

/// Answers each request with the next reply.
pub struct Service {
    pub url: String,
    pub requests: Receiver<Value>,
    pub heads: Receiver<(String, HashMap<String, String>)>,
}

impl Service {
    pub fn new(replies: impl IntoIterator<Item = Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (heard, requests) = channel();
        let (head, heads) = channel();
        let replies: Vec<Reply> = replies.into_iter().collect();
        thread::spawn(move || {
            for reply in replies {
                let (stream, _) = listener.accept().unwrap();
                let asked = Asked::read(&stream);
                head.send((asked.what, asked.headers)).unwrap();
                heard
                    .send(serde_json::from_slice(&asked.body).unwrap())
                    .unwrap();
                thread::spawn(move || answer(stream, reply));
            }
        });
        Service {
            url,
            requests,
            heads,
        }
    }

    /// Routes each incoming HTTP request to the queue whose key appears in the serialized request
    /// (longest matching key wins, falling back to `"default"`). Safe for concurrent main + subagent turns.
    pub fn routed(routes: impl IntoIterator<Item = (&'static str, Vec<Reply>)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (heard, requests) = channel();
        let (head, heads) = channel();
        let mut queues: HashMap<String, VecDeque<Reply>> = routes
            .into_iter()
            .map(|(k, v)| (k.to_owned(), VecDeque::from(v)))
            .collect();
        thread::spawn(move || {
            while let Ok((stream, _)) = listener.accept() {
                let asked = Asked::read(&stream);
                let body: Value = serde_json::from_slice(&asked.body).unwrap();
                // Match only user-role input messages so a parent's `function_call` arguments
                // (e.g. `agent` spawn `task`) never steal a subagent's route on later turns.
                let mut user_text = String::new();
                if let Some(items) = body["input"].as_array() {
                    for item in items {
                        if item["role"] == "user" {
                            user_text.push_str(&item.to_string());
                            user_text.push('\n');
                        }
                    }
                }
                let mut keys: Vec<_> = queues
                    .keys()
                    .filter(|k| k.as_str() != "default")
                    .cloned()
                    .collect();
                keys.sort_by_key(|k| std::cmp::Reverse(k.len()));
                let key = keys
                    .into_iter()
                    .find(|k| user_text.contains(k.as_str()))
                    .unwrap_or_else(|| "default".into());
                let reply = queues
                    .get_mut(&key)
                    .and_then(VecDeque::pop_front)
                    .unwrap_or_else(|| whole([said("fallback")]));
                let _ = head.send((asked.what, asked.headers));
                let _ = heard.send(body);
                thread::spawn(move || answer(stream, reply));
            }
        });
        Service {
            url,
            requests,
            heads,
        }
    }
}

pub struct Asked {
    /// The method and the path.
    pub what: String,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

impl Asked {
    pub fn read(stream: &TcpStream) -> Self {
        let mut stream = BufReader::new(stream);
        let mut line = || {
            let mut line = String::new();
            stream.read_line(&mut line).unwrap();
            line.trim_end().to_owned()
        };
        let what = line().trim_end_matches(" HTTP/1.1").to_owned();
        let mut headers = HashMap::new();
        while let Some((name, value)) = line().split_once(": ") {
            headers.insert(name.to_lowercase(), value.to_owned());
        }
        let length = headers.get("content-length");
        let mut body = vec![0; length.map_or(0, |length| length.parse().unwrap())];
        stream.read_exact(&mut body).unwrap();
        Asked {
            what,
            headers,
            body,
        }
    }
}

/// The headers of a request, and its body.
pub fn request(stream: &mut TcpStream) -> (HashMap<String, String>, Value) {
    let asked = Asked::read(stream);
    (asked.headers, serde_json::from_slice(&asked.body).unwrap())
}

fn answer(mut stream: TcpStream, reply: Reply) {
    let mut send = |status, body: String| {
        let head = format!("HTTP/1.1 {status} \r\nconnection: close\r\n\r\n");
        stream.write_all((head + &body).as_bytes()).unwrap();
    };
    match reply {
        Reply::Whole(events) => send(200, lines(&events)),
        Reply::Start(events) => {
            send(200, lines(&events));
            // It ends when the other side is gone.
            let _ = stream.read(&mut [0]);
        }
        Reply::Slow(start, go_on, rest) => {
            send(200, lines(&start));
            go_on.recv().unwrap();
            stream.write_all(lines(&rest).as_bytes()).unwrap();
        }
        Reply::Refuse(status, body) => send(status, body.to_string()),
    }
}

pub fn lines(events: &[Value]) -> String {
    events
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect()
}

pub fn said(text: &str) -> Vec<Value> {
    let part = json!({"type": "output_text", "text": text});
    let item = json!({"type": "message", "role": "assistant", "id": "msg", "content": [part]});
    let start = json!({"type": "message", "role": "assistant", "id": "msg", "content": []});
    vec![
        json!({"type": "response.output_item.added", "item": start}),
        json!({"type": "response.output_text.delta", "delta": text}),
        json!({"type": "response.output_item.done", "item": item}),
    ]
}

pub fn called(id: &str, name: &str, arguments: Value) -> Vec<Value> {
    let arguments = arguments.to_string();
    let item =
        json!({"type": "function_call", "call_id": id, "name": name, "arguments": arguments});
    vec![json!({"type": "response.output_item.done", "item": item})]
}

pub fn whole(events: impl IntoIterator<Item = Vec<Value>>) -> Reply {
    let usage = json!({"input_tokens": 1, "output_tokens": 1, "total_tokens": 2});
    let response = json!({"id": "response", "usage": usage});
    let mut events: Vec<Value> = events.into_iter().flatten().collect();
    events.push(json!({"type": "response.completed", "response": response}));
    Reply::Whole(events)
}
