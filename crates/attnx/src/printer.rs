use std::error::Error;
use std::io::{Write, stderr, stdout};

use attnx_agent::{CompactionEnd, Conversation, Live, Note, Retry};
use attnx_kernel::EntryId;
use attnx_models::{AssistantMessage, Message, Part, ToolCall};
use serde_json::Value;

/// How much of a tool call is shown.
const LINE: usize = 100;

/// Shows a conversation while it goes on: what the model says on the standard output, and what the
/// tools do on the error output.
pub struct Printer {
    chat: Conversation,
    /// The last entry that is shown.
    last: Option<EntryId>,
    /// When the answer began that is shown last, and how much of it is shown.
    answer: (u64, usize),
    /// Whether that answer is shown to its end.
    whole: bool,
    retry: Option<Retry>,
}

type Shown = Result<(), Box<dyn Error>>;

impl Printer {
    /// Shows what comes from now on.
    pub async fn new(chat: Conversation) -> Result<Self, Box<dyn Error>> {
        let last = chat.entries(None).await?.last().map(|entry| entry.id);
        // The last process showed what it had of this answer, and the model starts again.
        let live = chat.watch().next().await?.unwrap_or_default();
        let old = live.attempt.and_then(|attempt| attempt.message);
        Ok(Printer {
            chat,
            last,
            answer: (old.map_or(0, |old| old.timestamp), 0),
            whole: true,
            retry: None,
        })
    }

    pub async fn show(&mut self, live: &Live) -> Shown {
        for entry in self.chat.entries(self.last).await? {
            self.last = Some(entry.id);
            if let Some(Note::Nested { task, .. }) = Note::of(&entry) {
                let nested = self.chat.nested(task).await?;
                writeln!(stderr(), ">> {}", line(&nested.call))?;
                if let Some(found) = nested.found.filter(|found| found.output.is_error) {
                    failed(&nested.call.name, &found.output.into_parts())?;
                }
            }
            if let Some(Note::Compaction { report, .. }) = Note::of(&entry)
                && let CompactionEnd::Compacted { before, after } = report.end
            {
                writeln!(stderr(), "~ compacted from {before} to {after} tokens")?;
            }
            for message in entry.model.unwrap_or_default() {
                match serde_json::from_value(message)? {
                    Message::Assistant(answer) => {
                        self.say(&answer, true)?;
                        for call in answer.tool_calls() {
                            writeln!(stderr(), "> {}", line(call))?;
                        }
                    }
                    Message::ToolResult(result) if result.is_error => {
                        failed(&result.tool_name, &result.content)?;
                    }
                    _ => {}
                }
            }
        }
        let Some(attempt) = &live.attempt else {
            return Ok(());
        };
        if let Some(answer) = &attempt.message {
            self.say(answer, false)?;
        }
        if attempt.retry.is_some() && attempt.retry != self.retry {
            self.retry.clone_from(&attempt.retry);
            if let Some(Retry { from, at, error }) = &self.retry {
                let seconds = at.saturating_sub(*from).div_ceil(1000);
                writeln!(stderr(), "! {error} Trying again in {seconds} s.")?;
            }
        }
        Ok(())
    }

    fn say(&mut self, answer: &AssistantMessage, whole: bool) -> Shown {
        let began = answer.timestamp;
        if began != self.answer.0 {
            self.answer = (began, 0);
        } else if self.whole {
            return Ok(());
        }
        let text = answer.text();
        let mut out = stdout().lock();
        out.write_all(text.get(self.answer.1..).unwrap_or_default().as_bytes())?;
        if whole && !text.is_empty() {
            out.write_all(b"\n")?;
        }
        out.flush()?;
        self.answer.1 = text.len();
        self.whole = whole;
        Ok(())
    }
}

fn failed(tool: &str, output: &[Part]) -> Shown {
    let why = output.last().map(first_line).unwrap_or_default();
    Ok(writeln!(stderr(), "! {tool}: {why}")?)
}

fn line(call: &ToolCall) -> String {
    let what = ["command", "path", "code"]
        .iter()
        .find_map(|name| call.arguments.get(*name));
    let what = what.and_then(Value::as_str).unwrap_or_default();
    let what: String = what
        .lines()
        .next()
        .unwrap_or_default()
        .chars()
        .take(LINE)
        .collect();
    format!("{} {what}", call.name)
}

fn first_line(part: &Part) -> &str {
    match part {
        Part::Text { text } => text.lines().next().unwrap_or_default(),
        Part::Image { .. } => "",
    }
}
