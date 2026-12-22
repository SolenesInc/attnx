use std::rc::Rc;

use attnx_agent::{Call, MAX_BYTES, MAX_LINES, Tool, ToolError, ToolOutput};
use attnx_models::{Part, ToolSpec};
use futures::future::LocalBoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use serde::Deserialize;
use serde_json::json;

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
            let mut lines = Lines::new(offset.unwrap_or(1).max(1), limit);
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
    /// The line that the next byte belongs to.
    line: u64,
    line_has_begun: bool,
    kept: Vec<u8>,
}

impl Lines {
    fn new(first: u64, limit: Option<u64>) -> Self {
        let limit = limit.unwrap_or(u64::MAX).min(MAX_LINES as u64);
        Lines {
            first,
            end: first.saturating_add(limit),
            line: 1,
            line_has_begun: false,
            kept: Vec::new(),
        }
    }

    fn push(&mut self, piece: &[u8]) {
        for part in piece.split_inclusive(|byte| *byte == b'\n') {
            if (self.first..self.end).contains(&self.line) && self.kept.len() <= MAX_BYTES {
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
            return Ok(ToolOutput::text("The file is empty."));
        }
        if first > total {
            return Err(format!(
                "The file has {total} lines, so there is no line {first}."
            ));
        }
        let text = String::from_utf8_lossy(&self.kept);
        let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
        let whole_lines = match text.len() > MAX_BYTES {
            true => text[..text.floor_char_boundary(MAX_BYTES + 1)].rfind('\n'),
            false => Some(text.len()),
        };
        let Some(end) = whole_lines else {
            let start = &text[..text.floor_char_boundary(MAX_BYTES)];
            let note = format!(
                "Line {first} is longer than {} KB, and this is its start. Get the rest with bash.",
                MAX_BYTES / 1024
            );
            return Ok(with_note(start, note));
        };
        let shown = &text[..end];
        let last = first + (shown.lines().count() as u64).max(1) - 1;
        Ok(match last < total {
            true => with_note(
                shown,
                format!(
                    "These are lines {first} to {last} of {total}. Go on with offset {}.",
                    last + 1
                ),
            ),
            false => ToolOutput::text(shown),
        })
    }
}

fn with_note(text: &str, note: String) -> ToolOutput {
    let content = vec![Part::text(text), Part::text(note)];
    ToolOutput {
        content,
        ..ToolOutput::default()
    }
}
