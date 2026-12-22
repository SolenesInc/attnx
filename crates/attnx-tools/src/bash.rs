use std::future::pending;
use std::pin::pin;
use std::rc::Rc;

use attnx_agent::{Call, MAX_BYTES, MAX_LINES, Tool, ToolError, ToolOutput};
use attnx_models::{Part, ToolSpec};
use futures::FutureExt;
use futures::future::{Either, LocalBoxFuture, select};
use serde::Deserialize;
use serde_json::json;

use crate::machine::{Exit, Shell};

pub(crate) struct Bash(pub Rc<dyn Shell>);

#[derive(Deserialize)]
struct Arguments {
    command: String,
    /// Seconds.
    timeout: Option<f64>,
}

impl Tool for Bash {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "bash".into(),
            description: format!(
                "Run a command with bash, and get what it puts out. Of a long output you get the \
                 last {MAX_LINES} lines or {} KB, and a file with all of it. The command has no \
                 input and no terminal. It runs until it ends, unless you give it a timeout. Start \
                 a program that shall go on after the command like this: server >log 2>&1 &",
                MAX_BYTES / 1024
            ),
            parameters: json!({
                "type": "object",
                "properties": {
                    "command": {"type": "string"},
                    "timeout": {
                        "type": "number",
                        "description": "Stop the command after this many seconds",
                    },
                },
                "required": ["command"],
                "additionalProperties": false,
            }),
        }
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let Arguments { command, timeout } = call.arguments()?;
            // Models write 0 for "none".
            let timeout = timeout.filter(|seconds| *seconds > 0.0);
            let process = self.0.start(call.cwd(), &command).await;
            let mut process = process.map_err(ToolError::Failed)?;
            let mut text = Utf8::default();
            let mut hear = |bytes: &[u8]| call.put_out(&text.push(bytes));
            let too_long = async {
                match timeout {
                    Some(seconds) => call.sleep((seconds * 1000.0) as u64).await,
                    None => pending().await,
                }
            };
            let ended = match select(process.run(&mut hear), pin!(too_long)).await {
                Either::Left((ended, _)) => Some(ended.map_err(ToolError::Failed)?),
                Either::Right(_) => None,
            };
            let output = call.output();
            let mut notes = Vec::new();
            if let Some(missing) = output.missing() {
                let all = process.keep_output();
                let all = all.map(|path| format!(" All of it is in {path}."));
                notes.push(missing + &all.unwrap_or_default());
            }
            if ended.is_some_and(|exit| exit.cuts_output) {
                notes.push(
                    "Something that the command started still runs. Its output is lost from now \
                     on, and it can fail because of that. Start it again with its output in a file."
                        .into(),
                );
            }
            match ended {
                Some(Exit { code: 0, .. }) if output.text().is_empty() => {
                    notes.push("The command put nothing out.".into());
                }
                Some(Exit { code: 0, .. }) => {}
                Some(Exit { code, .. }) => {
                    notes.push(format!("The command ended with exit code {code}."));
                }
                None => notes.push(format!(
                    "The command took longer than {} seconds and was stopped.",
                    timeout.unwrap_or_default()
                )),
            }
            let parts = [output.text(), &notes.join("\n")];
            let parts = parts.into_iter().filter(|part| !part.is_empty());
            Ok(ToolOutput {
                content: parts.map(Part::text).collect(),
                details: ended.map(|exit| json!({"exitCode": exit.code})),
                is_error: ended.is_none_or(|exit| exit.code != 0),
            })
        }
        .boxed_local()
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
}
