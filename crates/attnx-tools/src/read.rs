use std::rc::Rc;

use attnx_agent::{Call, MAX_BYTES, MAX_LINES, PROGRAM_MAX_BYTES, Tool, ToolError, ToolOutput};
use attnx_models::{Part, ToolSpec};
use futures::future::LocalBoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::image;
use crate::machine::Bytes;
use crate::shared::{SharedFiles, failed};

pub(crate) struct Read(pub Rc<SharedFiles>);

#[derive(Deserialize)]
struct Arguments {
    path: String,
    offset: Option<u64>,
    limit: Option<u64>,
}

impl Tool for Read {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "read".into(),
            description: format!(
                "Read a file: text, or an image (jpg, png, gif, webp), which you then see. \
                 Of a text you get at most {MAX_LINES} lines or {} KB at once. Read the rest of a \
                 longer file with offset.",
                MAX_BYTES / 1024
            ),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Path of the file, relative or absolute",
                    },
                    "offset": {
                        "type": "integer",
                        "description": "The first line to read, counted from 1",
                    },
                    "limit": {
                        "type": "integer",
                        "description": "How many lines to read at most",
                    },
                },
                "required": ["path"],
                "additionalProperties": false,
            }),
        }
    }

    fn can_repeat(&self) -> bool {
        true
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let Arguments {
                path,
                offset,
                limit,
            } = call.arguments()?;
            let unreadable = |error| failed("read", &path, error);
            let (_, mut bytes) = self.0.open(call, &path).await?;
            let mut head = Vec::new();
            while head.len() < image::HEAD
                && let Some(more) = bytes.try_next().await.map_err(unreadable)?
            {
                head.extend(more);
            }
            let format = image::format(&head);
            let mut bytes: Bytes = futures::stream::iter([Ok(head)]).chain(bytes).boxed_local();
            if let Some(format) = format {
                let content = bytes.try_concat().await.map_err(unreadable)?;
                return image::show(&path, &content, format).map_err(ToolError::Failed);
            }
            // Models write 0 for "none".
            let limit = limit.filter(|limit| *limit > 0);
            let nested = call.is_nested();
            let mut lines = Lines::new(offset.unwrap_or(1).max(1), limit, nested);
            while let Some(piece) = bytes.try_next().await.map_err(unreadable)? {
                lines.push(&piece);
            }
            lines.show().map_err(ToolError::Failed)
        }
        .boxed_local()
    }
}

/// Takes the lines that the model asked for out of a file, and counts all of them.
struct Lines {
    first: u64,
    /// The line after the last one that can be shown.
    end: u64,
    nested: bool,
    /// The line that the next byte belongs to.
    line: u64,
    line_has_begun: bool,
    kept: Vec<u8>,
}

impl Lines {
    fn new(first: u64, limit: Option<u64>, nested: bool) -> Self {
        let max_lines = if nested { u64::MAX } else { MAX_LINES as u64 };
        let limit = limit.unwrap_or(u64::MAX).min(max_lines);
        Lines {
            first,
            end: first.saturating_add(limit),
            nested,
            line: 1,
            line_has_begun: false,
            kept: Vec::new(),
        }
    }

    fn max_bytes(&self) -> usize {
        if self.nested {
            PROGRAM_MAX_BYTES
        } else {
            MAX_BYTES
        }
    }

    fn push(&mut self, piece: &[u8]) {
        let max_bytes = self.max_bytes();
        for part in piece.split_inclusive(|byte| *byte == b'\n') {
            if (self.first..self.end).contains(&self.line) && self.kept.len() <= max_bytes {
                self.kept.extend(part);
            }
            self.line_has_begun = !part.ends_with(b"\n");
            self.line += u64::from(!self.line_has_begun);
        }
    }

    fn show(self) -> Result<ToolOutput, String> {
        let first = self.first;
        let total = self.line - 1 + u64::from(self.line_has_begun);
        if total == 0 {
            return Ok(ToolOutput {
                program_value: self.nested.then(|| Value::String(String::new())),
                ..ToolOutput::default().note("The file is empty.")
            });
        }
        if first > total {
            return Err(format!(
                "The file has {total} lines, so there is no line {first}."
            ));
        }
        let max_bytes = self.max_bytes();
        let text = String::from_utf8_lossy(&self.kept);
        let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
        let whole_lines = match text.len() > max_bytes {
            true => text[..text.floor_char_boundary(max_bytes + 1)].rfind('\n'),
            false => Some(text.len()),
        };
        let Some(end) = whole_lines else {
            let start = &text[..text.floor_char_boundary(max_bytes)];
            let note = format!(
                "Line {first} is longer than {} KB, and this is its start. Get the rest with bash.",
                max_bytes / 1024
            );
            return Ok(self.output(start, Some(note), true));
        };
        let shown = &text[..end];
        let last = first + (shown.lines().count() as u64).max(1) - 1;
        let note = (last < total).then(|| {
            format!(
                "These are lines {first} to {last} of {total}. Go on with offset {}.",
                last + 1
            )
        });
        let notify_program = last + 1 < self.end;
        Ok(self.output(shown, note, notify_program))
    }

    fn output(&self, shown: &str, note: Option<String>, notify_program: bool) -> ToolOutput {
        if !self.nested {
            let mut out = ToolOutput::text(shown);
            if let Some(note) = note {
                out = out.note(note);
            }
            return out;
        }
        let program_text = match (&note, notify_program) {
            (Some(note), true) => {
                format!("{}\n[{note}]", shown.strip_suffix('\n').unwrap_or(shown))
            }
            _ => shown.to_owned(),
        };
        let preview_end = shown.floor_char_boundary(MAX_BYTES.min(shown.len()));
        let mut notes = note.into_iter().collect::<Vec<_>>();
        if preview_end < shown.len() {
            notes.push(format!(
                "Showing the first {} bytes of {} bytes read by the program.",
                preview_end,
                shown.len()
            ));
        }
        ToolOutput {
            content: vec![Part::text(&shown[..preview_end])],
            notes,
            program_value: Some(Value::String(program_text)),
            ..ToolOutput::default()
        }
    }
}
