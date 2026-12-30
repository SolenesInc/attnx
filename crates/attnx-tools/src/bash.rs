use std::fmt;
use std::future::pending;
use std::pin::pin;
use std::rc::Rc;

use attnx_agent::{Call, MAX_BYTES, MAX_LINES, PROGRAM_MAX_BYTES, Tool, ToolError, ToolOutput};
use attnx_models::{Part, ToolCall, ToolSpec};
use futures::FutureExt;
use futures::future::{Either, LocalBoxFuture, select};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::machine::{Exit, Process, Shell};

pub(crate) struct Bash {
    pub shell: Rc<dyn Shell>,
    /// Whether the model can have a command run in the background.
    pub has_background: bool,
}

#[derive(Deserialize)]
struct Arguments {
    command: String,
    /// Shown to the user by the host, unused by bash itself.
    #[serde(default)]
    #[allow(dead_code)]
    description: Option<String>,
    /// Seconds.
    timeout: Option<f64>,
    #[serde(default)]
    background: bool,
}

const LEAVE_RUNNING: &str = "Start a program that shall go on after the command like this: server \
                             >log 2>&1 &";
const STILL_RUNS: &str = "Something that the command started still runs. Its output is lost from now \
                          on, and it can fail because of that. Start it again with its output in a \
                          file.";
const BACKGROUND: &str = "Set background for a command that takes long or does not end, such as a \
                          build or a server. You get its number and a file with its output at \
                          once, and a message when it ends. Do not watch it. When nothing else is \
                          left to do before it ends, end your turn: the message starts the next \
                          one. The tool stop ends it.";

/// How many characters of a command the model reads after a summary. With so many, four models stopped
/// the right commands of a long chat in 21 of 24 tries, and in 14 of 24 without the list.
const RECALLED: usize = 200;

impl Tool for Bash {
    fn spec(&self) -> ToolSpec {
        let mut parameters = json!({
            "type": "object",
            "properties": {
                "command": {"type": "string"},
                "description": {
                    "type": "string",
                    "description": "A short phrase saying what the command does",
                },
                "timeout": {
                    "type": "number",
                    "description": "Stop the command after this many seconds",
                },
            },
            "required": ["command"],
            "additionalProperties": false,
        });
        if self.has_background {
            parameters["properties"]["background"] = json!({"type": "boolean"});
        }
        ToolSpec {
            name: "bash".into(),
            description: format!(
                "Run a command with bash, and get what it puts out. Of a long output you get the \
                 last {MAX_LINES} lines or {} KB, and a file with all of it. The command has no \
                 input and no terminal. It runs until it ends, unless you give it a timeout. {}",
                MAX_BYTES / 1024,
                match self.has_background {
                    true => BACKGROUND,
                    false => LEAVE_RUNNING,
                }
            ),
            parameters,
        }
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let Arguments {
                command,
                description: _,
                timeout,
                background,
            } = call.arguments()?;
            if background && self.has_background {
                return self.begin(call).await;
            }
            let nested = call.is_nested();
            let mut text = Utf8::default();
            let mut program = nested.then(HeadTail::default);
            let mut hear = |bytes: &[u8]| {
                let piece = text.push(bytes);
                call.put_out(&piece);
                if let Some(buffer) = &mut program {
                    buffer.push(&piece);
                }
            };
            let ran = self.run_to_end(call, &command, timeout, None, &mut hear);
            let (mut process, end) = ran.await?;
            let output = call.output();
            let missing = output.missing();
            let mut notes = Vec::new();
            let (program_value, kept_output) = match (program, end.exit()) {
                (Some(buffer), Some(exit)) => {
                    let (program_output, truncated) = buffer.finish();
                    let kept_output = truncated.then(|| process.keep_output()).flatten();
                    let mut fields = serde_json::Map::new();
                    fields.insert("output".into(), Value::String(program_output));
                    fields.insert("exitCode".into(), json!(exit.code));
                    fields.insert("truncated".into(), json!(truncated));
                    if let Some(path) = &kept_output {
                        fields.insert("fullOutputPath".into(), json!(path));
                    }
                    if exit.cuts_output {
                        fields.insert("note".into(), json!(STILL_RUNS));
                    }
                    (Some(Value::Object(fields)), kept_output)
                }
                _ => (None, missing.as_ref().and_then(|_| process.keep_output())),
            };
            if let Some(missing) = missing {
                let all = kept_output.map(|path| format!(" All of it is in {path}."));
                notes.push(missing + &all.unwrap_or_default());
            }
            if end.cuts_output() {
                notes.push(STILL_RUNS.into());
            }
            if end.is_error() {
                notes.push(end.to_string());
            }
            let text = Some(output.text()).filter(|text| !text.is_empty());
            Ok(ToolOutput {
                content: text.map(Part::text).into_iter().collect(),
                notes,
                program_value,
                ..end.output()
            })
        }
        .boxed_local()
    }

    fn go_on<'a>(
        &'a self,
        call: &'a Call<'a>,
        file: &'a Value,
    ) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let Arguments {
                command, timeout, ..
            } = call.arguments()?;
            let file = file.as_str().unwrap_or_default();
            let mut hear = |_: &[u8]| {};
            let ran = self.run_to_end(call, &command, timeout, Some(file), &mut hear);
            let (mut process, end) = ran.await?;
            let output = end.output().note(match process.keep_output() {
                Some(file) => format!("{end} Its output is in {file}."),
                None => {
                    format!("{end} The first part of its output is in {file}. The rest is lost.")
                }
            });
            Ok(match end.cuts_output() {
                true => output.note(STILL_RUNS),
                false => output,
            })
        }
        .boxed_local()
    }

    fn recall(&self, call: &ToolCall, with: &Value) -> String {
        let command = call.arguments.get("command").and_then(Value::as_str);
        let words: Vec<&str> = command.unwrap_or_default().split_whitespace().collect();
        let command: String = words.join(" ").chars().take(RECALLED).collect();
        let file = with.as_str().unwrap_or_default();
        format!("`{command}`, output in {file}")
    }
}

/// How a command ended.
enum End {
    Exit(Exit),
    /// It was stopped after so many seconds.
    TooLong(f64),
}

impl End {
    fn exit(&self) -> Option<Exit> {
        match self {
            End::Exit(exit) => Some(*exit),
            End::TooLong(_) => None,
        }
    }

    fn cuts_output(&self) -> bool {
        self.exit().is_some_and(|exit| exit.cuts_output)
    }

    fn is_error(&self) -> bool {
        self.exit().is_none_or(|exit| exit.code != 0)
    }

    fn output(&self) -> ToolOutput {
        ToolOutput {
            details: self.exit().map(|exit| json!({"exitCode": exit.code})),
            is_error: self.is_error(),
            ..ToolOutput::default()
        }
    }
}

impl fmt::Display for End {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            End::Exit(Exit { code, .. }) => write!(f, "The command ended with exit code {code}."),
            End::TooLong(seconds) => write!(
                f,
                "The command took longer than {seconds} seconds and was stopped."
            ),
        }
    }
}

impl Bash {
    async fn run_to_end(
        &self,
        call: &Call<'_>,
        command: &str,
        timeout: Option<f64>,
        file: Option<&str>,
        hear: &mut dyn FnMut(&[u8]),
    ) -> Result<(Box<dyn Process>, End), ToolError> {
        let anchor = call.actor().and_then(|actor| actor.anchor.as_deref());
        let process = self.shell.start(call.cwd(), command, file, anchor).await;
        let mut process = process.map_err(ToolError::Failed)?;
        let too_long = async {
            match timeout {
                // Models write 0 for "none".
                Some(seconds) if seconds > 0.0 => {
                    call.sleep((seconds * 1000.0) as u64).await;
                    seconds
                }
                _ => pending().await,
            }
        };
        let end = match select(process.run(hear), pin!(too_long)).await {
            Either::Left((ended, _)) => End::Exit(ended.map_err(ToolError::Failed)?),
            Either::Right((seconds, _)) => End::TooLong(seconds),
        };
        Ok((process, end))
    }

    /// Answers for a command that `go_on` runs.
    async fn begin(&self, call: &Call<'_>) -> Result<ToolOutput, ToolError> {
        let file = self.shell.output_file().await.map_err(ToolError::Failed)?;
        let number = call.number();
        Ok(ToolOutput {
            goes_on: Some(json!(file)),
            ..ToolOutput::text(format!(
                "The command runs in the background as {number}. Its output goes to {file}. Do not \
                 watch it. When nothing else is left to do before it ends, end your turn: a message \
                 with its end starts the next one."
            ))
        })
    }
}

/// Ends what runs in the background.
pub(crate) struct Stop;

#[derive(Deserialize)]
struct StopArguments {
    number: u64,
}

impl Tool for Stop {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "stop".into(),
            description: "Stop a command that runs in the background.".into(),
            parameters: json!({
                "type": "object",
                "properties": {"number": {"type": "integer"}},
                "required": ["number"],
                "additionalProperties": false,
            }),
        }
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let StopArguments { number } = call.arguments()?;
            Ok(ToolOutput::text(match call.stop(number).await? {
                true => format!("{number} was stopped."),
                false => format!("Nothing runs in the background as {number}."),
            }))
        }
        .boxed_local()
    }
}

/// Keeps the start and end of a command's output for a calling program, up to `PROGRAM_MAX_BYTES`.
#[derive(Default)]
struct HeadTail {
    head: String,
    head_full: bool,
    tail: String,
    omitted: usize,
}

const PROGRAM_HEAD: usize = PROGRAM_MAX_BYTES / 2;
const PROGRAM_TAIL: usize = PROGRAM_MAX_BYTES / 2;
/// How far from a cut boundary we look for a newline so the omission marker sits between lines.
const LINE_SNAP: usize = 4096;

impl HeadTail {
    fn push(&mut self, piece: &str) {
        let rest = if !self.head_full {
            if self.head.len() + piece.len() <= PROGRAM_HEAD {
                self.head.push_str(piece);
                return;
            }
            let take = piece.floor_char_boundary(PROGRAM_HEAD - self.head.len());
            self.head.push_str(&piece[..take]);
            self.head_full = true;
            &piece[take..]
        } else {
            piece
        };
        self.tail.push_str(rest);
        if self.tail.len() > 2 * PROGRAM_TAIL {
            let cut = self.tail.ceil_char_boundary(self.tail.len() - PROGRAM_TAIL);
            self.omitted += cut;
            self.tail.drain(..cut);
        }
    }

    fn finish(mut self) -> (String, bool) {
        if self.omitted == 0 && self.head.len() + self.tail.len() <= PROGRAM_MAX_BYTES {
            self.head.push_str(&self.tail);
            return (self.head, false);
        }
        if self.tail.len() > PROGRAM_TAIL {
            let cut = self.tail.ceil_char_boundary(self.tail.len() - PROGRAM_TAIL);
            self.omitted += cut;
            self.tail.drain(..cut);
        }
        let head_floor = self
            .head
            .ceil_char_boundary(self.head.len().saturating_sub(LINE_SNAP));
        if let Some(rel) = self.head[head_floor..].rfind('\n') {
            let end = head_floor + rel + 1;
            self.omitted += self.head.len() - end;
            self.head.truncate(end);
        }
        let tail_ceil = self
            .tail
            .floor_char_boundary(LINE_SNAP.min(self.tail.len()));
        if let Some(rel) = self.tail[..tail_ceil].find('\n') {
            let start = rel + 1;
            self.omitted += start;
            self.tail.drain(..start);
        }
        let text = format!(
            "{}\n[... {} bytes omitted ...]\n{}",
            self.head.strip_suffix('\n').unwrap_or(&self.head),
            self.omitted,
            self.tail
        );
        (text, true)
    }
}

/// Puts characters together that were cut apart.
#[derive(Default)]
struct Utf8 {
    rest: Vec<u8>,
}

impl Utf8 {
    fn push(&mut self, bytes: &[u8]) -> String {
        self.rest.extend(bytes);
        let mut text = String::new();
        let mut used = 0;
        for chunk in self.rest.utf8_chunks() {
            text.push_str(chunk.valid());
            used += chunk.valid().len();
            let broken = chunk.invalid();
            let can_go_on = used + broken.len() == self.rest.len()
                && std::str::from_utf8(broken).is_err_and(|error| error.error_len().is_none());
            if !broken.is_empty() && !can_go_on {
                text.push(char::REPLACEMENT_CHARACTER);
                used += broken.len();
            }
        }
        self.rest.drain(..used);
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn characters_that_come_in_pieces_stay_whole() {
        for (text, bytes) in [
            ("aé…🦀z", "aé…🦀z".as_bytes()),
            ("a\u{fffd}b", b"a\xffb"),
            ("\u{fffd}b", b"\xe2\x80b"),
        ] {
            for size in 1..=bytes.len() {
                let mut whole = Utf8::default();
                let pieces = bytes.chunks(size).map(|piece| whole.push(piece));
                assert_eq!(pieces.collect::<String>(), text);
            }
        }
    }

    #[test]
    fn head_tail_keeps_order_and_utf8_boundaries_across_the_limit() {
        // Exactly at 1 MiB is not truncated, even when a 4-byte emoji straddles the 512 KiB split.
        let mut exact = HeadTail::default();
        let prefix = "a".repeat(PROGRAM_HEAD - 2);
        exact.push(&prefix);
        exact.push("🦀");
        exact.push(&"b".repeat(PROGRAM_TAIL - 2));
        let (out, truncated) = exact.finish();
        assert!(!truncated);
        assert_eq!(out.len(), PROGRAM_MAX_BYTES);
        assert!(out.starts_with(&prefix));
        assert!(out[PROGRAM_HEAD - 2..].starts_with("🦀"));

        // Over 1 MiB keeps head + omission marker + tail, with multibyte UTF-8 intact.
        let mut over = HeadTail::default();
        over.push(&format!("start\n{}", "é".repeat(PROGRAM_HEAD)));
        over.push(&format!("{}end\n", "🦀".repeat(PROGRAM_TAIL / 2)));
        let (out, truncated) = over.finish();
        assert!(truncated);
        assert!(out.starts_with("start\n"));
        assert!(out.contains("[... ") && out.contains(" bytes omitted ...]"));
        assert!(out.ends_with("end\n"));

        // Blank lines around the cut boundary are preserved instead of silently stripped.
        let mut blanks = HeadTail::default();
        blanks.push(&"a".repeat(PROGRAM_HEAD));
        blanks.push(&"\n".repeat(PROGRAM_TAIL + 1));
        let (out, truncated) = blanks.finish();
        assert!(truncated);
        assert!(out.contains("[... 2 bytes omitted ...]"));
        assert_eq!(out.matches('\n').count(), PROGRAM_TAIL + 1);
    }
}
