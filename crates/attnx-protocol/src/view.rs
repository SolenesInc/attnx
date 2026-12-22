use std::collections::HashMap;
use std::future::pending;
use std::pin::pin;

use attnx_agent::{Conversation, Live, Note, Retry as Retrying, RunReport, Slot, SlotStatus};
use attnx_kernel::{EntryId, EntryRecord, SessionError, TaskId, Watch};
use attnx_models::{AssistantMessage, Block, Message as Said, Part, StopReason, ToolCall};
use futures::future::{Either, select};
use indexmap::IndexMap;

use crate::wire::{Item, Message, Retry};

/// How much of a running tool's output a client sees. It gets the whole result at the end.
const LIVE_OUTPUT: usize = 4096;
/// How often a client hears of more output. Its end is sent whole each time, and a client can keep
/// what it gets: a program that never stops talking then costs it 4 KB a second and not 40.
const OUTPUT_EVERY: u64 = 1000;

/// A conversation as a client sees it: what is new since the last look.
pub(crate) struct View {
    chat: Conversation,
    watch: Watch<Live>,
    live: Live,
    /// When `live` is worth another look, though it is the same.
    look_at: Option<u64>,
    after: Option<EntryId>,
    /// The items that can still change, as the client has them.
    shown: IndexMap<String, Item>,
    /// The attempt at an answer that is shown last.
    attempt: Option<Attempt>,
    /// Nothing is shown yet, and a client that comes back can have a part of an attempt that nothing
    /// holds any more.
    is_first_look: bool,
    /// The calls of the last answer, by the IDs of their items.
    calls: HashMap<String, ToolCall>,
    /// When the client got the output of a running tool.
    output_at: HashMap<String, u64>,
    status: Option<Message>,
}

#[derive(Clone, Copy, PartialEq)]
struct Attempt {
    generation: TaskId,
    began_at: u64,
}

type Lines = Vec<Message>;

impl View {
    /// Shows what came after `after`, and then what happens. Rejected when the conversation has no such
    /// position, as when its file was lost and is new.
    pub async fn open(chat: Conversation, after: Option<EntryId>) -> Result<Self, SessionError> {
        let mut view = View {
            watch: chat.watch(),
            live: Live::default(),
            look_at: None,
            chat,
            after: None,
            shown: IndexMap::new(),
            attempt: None,
            is_first_look: true,
            calls: HashMap::new(),
            output_at: HashMap::new(),
            status: None,
        };
        if let Some(after) = after {
            let entries = view.chat.entries(None).await?.into_iter();
            for entry in entries.take_while(|entry| entry.id <= after) {
                view.entry(entry, &mut Lines::new())?;
            }
            if view.after != Some(after) {
                let lost = format!("the session does not hold position {after}");
                return Err(SessionError::Rejected(lost));
            }
        }
        Ok(view)
    }

    /// Waits until there is something new. Dropping a call before it answers loses nothing.
    pub async fn next(&mut self) -> Result<Lines, SessionError> {
        loop {
            let (session, look_at) = (self.chat.session().clone(), self.look_at);
            let due = async {
                match look_at {
                    Some(at) => session.sleep_until(at).await,
                    None => pending().await,
                }
            };
            let changed = match select(pin!(self.watch.next()), pin!(due)).await {
                Either::Left((live, _)) => Some(live?.unwrap_or_default()),
                Either::Right(_) => None,
            };
            if let Some(live) = changed {
                self.live = live;
            }
            // Stays until the live state is shown.
            self.look_at = Some(0);
            let entries = self.chat.entries(self.after).await?;
            let mut lines = Lines::new();
            if entries.is_empty() {
                self.look(&mut lines);
            } else {
                // They can be newer than the live state, which waits for the next look.
                for entry in entries {
                    self.entry(entry, &mut lines)?;
                }
                let position = self.after.map(|after| Message::Position { after });
                lines.extend(position);
            }
            if !lines.is_empty() {
                return Ok(lines);
            }
        }
    }

    /// Shows the live state, when the client has every entry that came before it.
    fn look(&mut self, lines: &mut Lines) {
        self.look_at = None;
        let live = self.live.clone();
        if let Some(run) = &live.run {
            if self.is_first_look {
                self.go_back(run.task, lines);
            }
            self.attempt(run.task, &live, lines);
            for slot in &live.tools {
                self.slot(run.task, slot, lines);
            }
        }
        self.is_first_look = false;
        let retry = live.attempt.and_then(|attempt| attempt.retry);
        let retry = retry.map(|Retrying { at, error, .. }| Retry { at, error });
        let working = live.run.is_some();
        let status = Message::Status { working, retry };
        if self.status.as_ref() != Some(&status) {
            self.status = Some(status.clone());
            lines.push(status);
        }
    }

    /// Takes a client back to the last attempt that is shown of the answer, or to none.
    fn go_back(&self, generation: TaskId, lines: &mut Lines) {
        let mut texts = 0;
        for (id, item) in &self.shown {
            if is_text_of(generation, id) {
                texts += 1;
                let (id, item) = (id.clone(), item.clone());
                lines.push(Message::Item { id, item });
            }
        }
        let answer = generation;
        lines.push(Message::Answer { answer, texts });
    }

    fn entry(&mut self, entry: EntryRecord, lines: &mut Lines) -> Result<(), SessionError> {
        self.after = Some(entry.id);
        let note = Note::of(&entry);
        if let Some(Note::RunEnd { generation, report }) = note {
            if self.is_first_look {
                self.go_back(generation, lines);
            }
            self.end(entry.id, report, lines);
            return Ok(());
        }
        for message in entry.model.into_iter().flatten() {
            let unreadable = |error| format!("entry {} holds no message: {error}", entry.id);
            let message = serde_json::from_value(message)
                .map_err(|error| SessionError::Rejected(unreadable(error)))?;
            match (message, &note) {
                (Said::User(user), note) => {
                    let request = match note {
                        Some(Note::Input { request_id }) => request_id.clone(),
                        _ => None,
                    };
                    let (text, images) = parts(&user.content);
                    let item = Item::User {
                        request,
                        text,
                        images,
                    };
                    let id = entry.id.to_string();
                    lines.push(Message::Item { id, item });
                }
                (Said::Assistant(answer), Some(Note::Answer { generation })) => {
                    self.blocks(*generation, &answer, lines);
                    if answer.stop_reason == StopReason::ToolUse {
                        self.calls(*generation, &answer, lines);
                    }
                }
                (Said::ToolResult(result), Some(Note::Result { generation, end })) => {
                    let id = call_id(*generation, &result.tool_call_id);
                    if let Some(call) = self.calls.get(&id) {
                        let (text, images) = parts(&result.content);
                        let item = Item::Call {
                            tool: call.name.clone(),
                            arguments: call.arguments.clone(),
                            status: SlotStatus::Done,
                            end: Some(*end),
                            text,
                            images,
                            details: result.details,
                        };
                        self.show(id, item, lines);
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn end(&mut self, id: EntryId, report: RunReport, lines: &mut Lines) {
        let item = Item::End(report);
        let id = id.to_string();
        lines.push(Message::Item { id, item });
        self.shown.clear();
        self.calls.clear();
        self.output_at.clear();
    }

    fn calls(&mut self, generation: TaskId, answer: &AssistantMessage, lines: &mut Lines) {
        self.calls.clear();
        for call in answer.tool_calls() {
            let id = call_id(generation, &call.id);
            self.show(id.clone(), item_of(call, SlotStatus::Pending), lines);
            self.calls.insert(id, call.clone());
        }
    }

    /// The answer that streams in.
    fn attempt(&mut self, generation: TaskId, live: &Live, lines: &mut Lines) {
        let message = live.attempt.as_ref().and_then(|now| now.message.as_ref());
        if let Some(message) = message {
            self.blocks(generation, message, lines);
        }
    }

    /// Shows what the model says and thinks.
    fn blocks(&mut self, generation: TaskId, answer: &AssistantMessage, lines: &mut Lines) {
        let attempt = Some(Attempt {
            generation,
            began_at: answer.timestamp,
        });
        let is_new = self.attempt != attempt;
        if is_new {
            self.attempt = attempt;
            self.shown.retain(|id, _| !is_text_of(generation, id));
        }
        let mut texts = 0;
        for block in &answer.content {
            let item = match block {
                Block::Text { text, .. } => Item::Text { text: text.clone() },
                Block::Thinking { thinking, .. } => Item::Thinking {
                    text: thinking.clone(),
                },
                Block::ToolCall(_) => continue,
            };
            self.show(format!("{generation}.{texts}"), item, lines);
            texts += 1;
        }
        if is_new {
            let answer = generation;
            lines.push(Message::Answer { answer, texts });
        }
    }

    fn slot(&mut self, generation: TaskId, slot: &Slot, lines: &mut Lines) {
        let id = call_id(generation, &slot.call);
        let Some(call) = self.calls.get(&id) else {
            return;
        };
        if slot.status == SlotStatus::Done {
            return;
        }
        let mut item = item_of(call, slot.status);
        if let (Some(output), Some(text)) = (&slot.output, item.text()) {
            *text = end_of(output.text()).into();
        }
        let shown = self.shown.get(&id);
        if shown == Some(&item) {
            return;
        }
        let now = self.chat.session().now();
        let goes_on = matches!(shown, Some(Item::Call { status, .. }) if *status == slot.status);
        if let Some(at) = self.output_at.get(&id)
            && goes_on
            && now < at + OUTPUT_EVERY
        {
            self.look_at = Some(at + OUTPUT_EVERY);
            return;
        }
        self.output_at.insert(id.clone(), now);
        self.show(id, item, lines);
    }

    fn show(&mut self, id: String, item: Item, lines: &mut Lines) {
        let shown = self.shown.insert(id.clone(), item.clone());
        if shown.as_ref() == Some(&item) {
            return;
        }
        lines.push(match shown.and_then(|shown| change(shown, item.clone())) {
            Some((at, text)) => Message::Text { id, at, text },
            None => Message::Item { id, item },
        });
    }
}

/// Where the text differs from the one before, and how it goes on there. None when anything else has
/// changed.
fn change(mut before: Item, mut now: Item) -> Option<(usize, String)> {
    let old = std::mem::take(before.text()?);
    let new = std::mem::take(now.text()?);
    let at = if new.starts_with(&old) { old.len() } else { 0 };
    (before == now).then(|| (at, new[at..].into()))
}

/// The task of a call that waits for a decision, by the ID of its item.
pub(crate) fn asking(live: &Live, id: &str) -> Option<TaskId> {
    let generation = live.run.as_ref()?.task;
    let mut slots = live.tools.iter();
    let slot = slots.find(|slot| call_id(generation, &slot.call) == id)?;
    (slot.status == SlotStatus::Asking).then_some(slot.task)
}

fn is_text_of(generation: TaskId, id: &str) -> bool {
    id.split_once('.')
        .is_some_and(|(answer, _)| answer == generation.to_string())
}

fn call_id(generation: TaskId, call: &str) -> String {
    format!("{generation}/{call}")
}

fn item_of(call: &ToolCall, status: SlotStatus) -> Item {
    Item::Call {
        tool: call.name.clone(),
        arguments: call.arguments.clone(),
        status,
        end: None,
        text: String::new(),
        images: 0,
        details: None,
    }
}

/// The texts, and how many images there are.
fn parts(parts: &[Part]) -> (String, usize) {
    let texts = parts.iter().filter_map(|part| match part {
        Part::Text { text } => Some(text.as_str()),
        Part::Image { .. } => None,
    });
    let texts: Vec<&str> = texts.collect();
    (texts.join("\n"), parts.len() - texts.len())
}

fn end_of(text: &str) -> &str {
    let mut start = text.len().saturating_sub(LIVE_OUTPUT);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}
