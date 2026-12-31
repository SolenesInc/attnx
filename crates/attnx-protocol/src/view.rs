use std::collections::HashMap;
use std::future::pending;
use std::pin::pin;

use attnx_agent::{
    CompactionReport, Conversation, Live, LiveCompaction, NestedCall, Note, Retry as Retrying,
    RunReport, Slot, SlotStatus,
};
use attnx_kernel::{EntryId, EntryRecord, EntryWatch, SessionError, TaskId, Watch};
use attnx_models::{AssistantMessage, Block, Message as Said, Part, StopReason, ToolCall};
use futures::future::{Either, select};
use indexmap::IndexMap;

use crate::wire::{Frame, Item, Retry};

/// How much of a running tool's output a client sees. It gets the whole result at the end.
pub(crate) const LIVE_OUTPUT: usize = 4096;
/// How often a client hears of more output. Its end is sent whole each time, and a client can keep
/// what it gets: a program that never stops talking then costs it 4 KB a second and not 40.
pub(crate) const OUTPUT_EVERY: u64 = 1000;

/// A conversation as a client sees it: what is new since the last look.
pub(crate) struct View {
    chat: Conversation,
    watch: Watch<Live>,
    entry_watch: EntryWatch,
    /// When the live state is worth another look, though it is the same.
    look_at: Option<u64>,
    /// Last conversation-owned entry ID emitted to the client (excludes program-owned entries).
    after: Option<EntryId>,
    /// Last entry ID scanned on `chat` (includes skipped program-owned entries).
    scan_after: Option<EntryId>,
    /// The items that can still change, as the client has them.
    shown: IndexMap<String, Item>,
    /// The attempt at an answer that is shown last.
    attempt: Option<Attempt>,
    /// Last generation that committed a durable `Note::Answer` entry.
    committed_answer_gen: Option<TaskId>,
    /// Nothing is shown yet, and a client that comes back can have a part of an attempt that nothing
    /// holds any more.
    is_first_look: bool,
    /// The calls of the last answer, and those that go on which one of them made, by the IDs of their
    /// items.
    calls: HashMap<String, ToolCall>,
    /// When the client got the output of a running tool.
    output_at: HashMap<String, u64>,
    status: Option<Frame>,
    background: Option<Frame>,
    caught_up_idle: bool,
}

#[derive(Clone, Copy, PartialEq)]
struct Attempt {
    generation: TaskId,
    began_at: u64,
}

pub(crate) type Frames = Vec<Frame>;

impl View {
    /// Shows what came after `after`, and then what happens.
    pub async fn open(chat: Conversation, after: Option<EntryId>) -> Result<Self, SessionError> {
        let entry_watch = chat.session().watch_entries(chat.id());
        let mut view = View {
            watch: chat.watch(),
            entry_watch,
            look_at: None,
            chat,
            after: None,
            scan_after: None,
            shown: IndexMap::new(),
            attempt: None,
            committed_answer_gen: None,
            is_first_look: true,
            calls: HashMap::new(),
            output_at: HashMap::new(),
            status: None,
            background: None,
            caught_up_idle: false,
        };
        if let Some(after) = after {
            let entries = view.chat.entries(None).await?.into_iter();
            for entry in entries.take_while(|entry| entry.id <= after) {
                view.scan_after = Some(entry.id);
                view.entry(entry, None, &mut Frames::new())?;
            }
        }
        Ok(view)
    }

    /// False when the conversation has no such entry, as when its file was lost and is new.
    pub fn is_after(&self, entry: EntryId) -> bool {
        self.after == Some(entry)
    }

    /// Waits until there is something new. Dropping a call before it answers loses nothing.
    pub async fn next(&mut self) -> Result<Frames, SessionError> {
        loop {
            let (session, look_at) = (self.chat.session().clone(), self.look_at);
            let due = async {
                match look_at {
                    Some(at) => session.sleep_until(at).await,
                    None => pending().await,
                }
            };
            let changed = {
                let f_watch = pin!(self.watch.next());
                let f_entry = pin!(self.entry_watch.next());
                let f_due = pin!(due);
                match select(f_watch, select(f_entry, f_due)).await {
                    Either::Left((live, _)) => Some(live?),
                    Either::Right((Either::Left((res, _)), _)) => {
                        res?;
                        None
                    }
                    Either::Right((Either::Right(_), _)) => None,
                }
            };
            // Stays until the live state is shown.
            self.look_at = Some(0);
            let live = match changed {
                Some(live) => live,
                // One from before could be older than the entries that the client has.
                None => self.chat.watch().next().await?,
            };
            let live = live.unwrap_or_default();
            let entries = self.chat.entries(self.scan_after).await?;
            let mut own_entries = Vec::new();
            for entry in entries {
                self.scan_after = Some(entry.id);
                if !is_program_owned(&entry) {
                    own_entries.push(entry);
                }
            }
            let mut lines = Frames::new();
            if own_entries.is_empty() {
                self.learn_nested(&live).await?;
                self.look(&live, &mut lines);
                self.caught_up_idle = live.run.is_none()
                    && live.background.is_empty()
                    && live.programs.is_empty()
                    && self.look_at.is_none();
            } else {
                self.caught_up_idle = false;
                let mut nested = HashMap::new();
                for entry in &own_entries {
                    if let Some(Note::Nested {
                        task,
                        program: None,
                        ..
                    }) = Note::of(entry)
                    {
                        nested.insert(entry.id, self.chat.nested(task).await?);
                    }
                }
                let before_after = self.after;
                // They can be newer than the live state, which waits for the next look.
                for entry in own_entries {
                    let is_message = matches!(Note::of(&entry), Some(Note::Input { .. }));
                    if let (true, Some(after)) = (is_message && !lines.is_empty(), self.after) {
                        lines.push(Frame::Position { after });
                    }
                    let nested = nested.remove(&entry.id);
                    self.entry(entry, nested, &mut lines)?;
                }
                if !lines.is_empty() || self.after != before_after {
                    let position = self.after.map(|after| Frame::Position { after });
                    lines.extend(position);
                }
            }
            if !lines.is_empty() {
                return Ok(lines);
            }
        }
    }

    /// Finds out what the calls are that others made (legacy non-program nested slots only).
    async fn learn_nested(&mut self, live: &Live) -> Result<(), SessionError> {
        let Some(run) = &live.run else {
            return Ok(());
        };
        for slot in live.tools.iter().filter(|slot| slot.by.is_some()) {
            let id = call_id(run.task, &slot.call);
            if !self.calls.contains_key(&id) {
                let nested = self.chat.nested(slot.task).await?;
                self.calls.insert(id, nested.call);
            }
        }
        Ok(())
    }

    /// Shows the live state, when the client has every entry that came before it.
    fn look(&mut self, live: &Live, lines: &mut Frames) {
        self.look_at = None;
        if let Some(run) = &live.run {
            if self.is_first_look {
                self.go_back(run.task, lines);
            }
            self.attempt(run.task, live, lines);
            for slot in &live.tools {
                self.slot(run.task, slot, lines);
            }
        }
        if let Some(LiveCompaction { task, reason }) = live.compaction {
            let end = None;
            self.show(task.to_string(), Item::Compaction { reason, end }, lines);
        }
        self.is_first_look = false;
        let retry = live.attempt.as_ref().and_then(|now| now.retry.clone());
        let retry = retry.map(|Retrying { at, error, .. }| Retry { at, error });
        let working = live.run.is_some();
        let status = Frame::Status { working, retry };
        if self.status.as_ref() != Some(&status) {
            self.status = Some(status.clone());
            lines.push(status);
        }
        let background = live.background.iter();
        let calls = background.map(|call| call_id(call.generation, &call.call));
        let background = Frame::Background {
            calls: calls.collect(),
        };
        if self.background.as_ref() != Some(&background) {
            self.background = Some(background.clone());
            lines.push(background);
        }
    }

    /// Takes a client back to the last attempt that is shown of the answer, or to none.
    fn go_back(&self, generation: TaskId, lines: &mut Frames) {
        let mut texts = 0;
        for (id, item) in &self.shown {
            if is_text_of(generation, id) {
                texts += 1;
                let (id, item) = (id.clone(), item.clone());
                lines.push(Frame::Item { id, item });
            }
        }
        let answer = generation;
        lines.push(Frame::Answer { answer, texts });
    }

    fn entry(
        &mut self,
        entry: EntryRecord,
        nested: Option<NestedCall>,
        lines: &mut Frames,
    ) -> Result<(), SessionError> {
        if is_program_owned(&entry) {
            return Ok(());
        }
        self.after = Some(entry.id);
        let note = Note::of(&entry);
        if let Some(Note::Usage(usage)) = &note {
            // Only emit durable usage for model calls committed on this conversation itself,
            // never pre-fork parent entries inherited by a forked subagent or forked root.
            if entry.conversation_id == self.chat.id() {
                lines.push(Frame::UsageRecord {
                    id: entry.id,
                    usage: usage.clone(),
                });
            }
            return Ok(());
        }
        if let (
            Some(Note::Nested {
                generation,
                program: None,
                ..
            }),
            Some(nested),
        ) = (&note, nested)
        {
            self.nested(*generation, nested, lines);
        }
        if let Some(Note::Compaction { task, report }) = note {
            let CompactionReport { reason, end } = report;
            let end = Some(end);
            self.show(task.to_string(), Item::Compaction { reason, end }, lines);
            return Ok(());
        }
        if let Some(Note::RunEnd { generation, report }) = note {
            if self.committed_answer_gen != Some(generation) {
                if self.is_first_look {
                    self.go_back(generation, lines);
                } else if self.attempt.is_some_and(|a| a.generation == generation)
                    || self.shown.keys().any(|id| is_text_of(generation, id))
                {
                    lines.push(Frame::Answer {
                        answer: generation,
                        texts: 0,
                    });
                }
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
                    let (text, images) = parts(&user.content);
                    let item = match note {
                        Some(Note::Background { background, end }) => Item::Background {
                            call: call_id(background.generation, &background.call),
                            end: *end,
                            text,
                        },
                        Some(Note::Input { request_id }) => Item::User {
                            request: request_id.clone(),
                            text,
                            images,
                        },
                        _ => Item::User {
                            request: None,
                            text,
                            images,
                        },
                    };
                    let id = entry.id.to_string();
                    lines.push(Frame::Item { id, item });
                }
                (Said::Assistant(answer), Some(Note::Answer { generation })) => {
                    self.committed_answer_gen = Some(*generation);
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
                            by: None,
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

    /// Shows how a call ended that another call made. The item does not change any more.
    fn nested(&mut self, generation: TaskId, nested: NestedCall, lines: &mut Frames) {
        let NestedCall { by, call, found } = nested;
        let id = call_id(generation, &call.id);
        self.shown.shift_remove(&id);
        self.calls.remove(&id);
        self.output_at.remove(&id);
        let Some(found) = found else {
            return;
        };
        let details = found.output.details.clone();
        let (text, images) = parts(&found.output.into_parts());
        let item = Item::Call {
            by: Some(call_id(generation, &by)),
            tool: call.name,
            arguments: call.arguments,
            status: SlotStatus::Done,
            end: Some(found.end),
            text,
            images,
            details,
        };
        lines.push(Frame::Item { id, item });
    }

    fn end(&mut self, id: EntryId, report: RunReport, lines: &mut Frames) {
        let item = Item::End(report);
        let id = id.to_string();
        lines.push(Frame::Item { id, item });
        self.shown.clear();
        self.calls.clear();
        self.output_at.clear();
        self.attempt = None;
    }

    fn calls(&mut self, generation: TaskId, answer: &AssistantMessage, lines: &mut Frames) {
        self.calls.clear();
        for call in answer.tool_calls() {
            let id = call_id(generation, &call.id);
            self.show(id.clone(), item_of(call, None, SlotStatus::Pending), lines);
            self.calls.insert(id, call.clone());
        }
    }

    /// The answer that streams in.
    fn attempt(&mut self, generation: TaskId, live: &Live, lines: &mut Frames) {
        let message = live.attempt.as_ref().and_then(|now| now.message.as_ref());
        if let Some(message) = message {
            self.blocks(generation, message, lines);
        }
    }

    /// Shows what the model says and thinks.
    fn blocks(&mut self, generation: TaskId, answer: &AssistantMessage, lines: &mut Frames) {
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
            lines.push(Frame::Answer { answer, texts });
        }
    }

    fn slot(&mut self, generation: TaskId, slot: &Slot, lines: &mut Frames) {
        let id = call_id(generation, &slot.call);
        let Some(call) = self.calls.get(&id) else {
            return;
        };
        if slot.status == SlotStatus::Done {
            return;
        }
        let by = slot.by.as_ref().map(|by| call_id(generation, by));
        let mut item = item_of(call, by, slot.status);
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
        // The first output shows at once.
        if slot.output.is_some() {
            self.output_at.insert(id.clone(), now);
        }
        self.show(id, item, lines);
    }

    fn show(&mut self, id: String, item: Item, lines: &mut Frames) {
        let shown = self.shown.insert(id.clone(), item.clone());
        if shown.as_ref() == Some(&item) {
            return;
        }
        lines.push(match shown.and_then(|shown| change(shown, item.clone())) {
            Some((at, text)) => Frame::Text { id, at, text },
            None => Frame::Item { id, item },
        });
    }
}

/// Where the text differs from the one before, and how it goes on there. None when anything else has
/// changed.
pub(crate) fn change(mut before: Item, mut now: Item) -> Option<(usize, String)> {
    let old = std::mem::take(before.text()?);
    let new = std::mem::take(now.text()?);
    let at = if new.starts_with(&old) { old.len() } else { 0 };
    (before == now).then(|| (at, new[at..].into()))
}

fn is_text_of(generation: TaskId, id: &str) -> bool {
    id.split_once('.')
        .is_some_and(|(answer, _)| answer == generation.to_string())
}

pub(crate) fn call_id(generation: TaskId, call: &str) -> String {
    format!("{generation}/{call}")
}

pub(crate) fn item_of(call: &ToolCall, by: Option<String>, status: SlotStatus) -> Item {
    Item::Call {
        by,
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
pub(crate) fn parts(parts: &[Part]) -> (String, usize) {
    let texts = parts.iter().filter_map(|part| match part {
        Part::Text { text } => Some(text.as_str()),
        Part::Image { .. } => None,
    });
    let texts: Vec<&str> = texts.collect();
    (texts.join("\n"), parts.len() - texts.len())
}

pub(crate) fn end_of(text: &str) -> &str {
    let mut start = text.len().saturating_sub(LIVE_OUTPUT);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}

pub(crate) fn is_program_owned(entry: &EntryRecord) -> bool {
    matches!(
        Note::of(entry),
        Some(
            Note::ProgramStart { .. }
                | Note::ProgramMoved { .. }
                | Note::ProgramEnd { .. }
                | Note::Nested {
                    program: Some(_),
                    ..
                }
        )
    )
}
