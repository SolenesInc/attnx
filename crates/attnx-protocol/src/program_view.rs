use std::collections::HashMap;
use std::future::pending;
use std::pin::pin;

use attnx_agent::{
    Conversation, Live, LiveProgram, NestedCall, Note, ProgramTaskInfo, Slot, SlotStatus,
};
use attnx_kernel::{EntryId, EntryRecord, SessionError, TaskId, Watch};
use attnx_models::ToolCall;
use futures::future::{Either, select};
use indexmap::IndexMap;

use crate::view::{Frames, OUTPUT_EVERY, call_id, change, end_of, item_of, parts};
use crate::wire::{Frame, Item};

/// Independent stream view for one whole-program host (`Subject::Program`), replaying committed
/// program entries and live nested slots/output without leaking into the parent conversation view.
pub(crate) struct ProgramView {
    chat: Conversation,
    info: ProgramTaskInfo,
    watch: Watch<Live>,
    look_at: Option<u64>,
    /// Last committed entry ID emitted specifically for this program.
    after: Option<EntryId>,
    /// Last entry ID scanned on `chat` (includes non-program entries so we never re-scan).
    scan_after: Option<EntryId>,
    shown: IndexMap<String, Item>,
    calls: HashMap<String, ToolCall>,
    output_at: HashMap<String, u64>,
    status: Option<Frame>,
    ended: bool,
}

impl ProgramView {
    pub async fn open(
        chat: Conversation,
        info: ProgramTaskInfo,
        after: Option<EntryId>,
    ) -> Result<Self, SessionError> {
        let mut view = ProgramView {
            watch: chat.watch(),
            look_at: None,
            chat,
            info,
            after: None,
            scan_after: None,
            shown: IndexMap::new(),
            calls: HashMap::new(),
            output_at: HashMap::new(),
            status: None,
            ended: false,
        };
        if let Some(after) = after {
            let entries = view.chat.entries(None).await?.into_iter();
            for entry in entries.take_while(|entry| entry.id <= after) {
                view.scan_after = Some(entry.id);
                if view.owns_entry(&entry) {
                    view.apply_entry(entry, None, &mut Frames::new());
                }
            }
        }
        Ok(view)
    }

    /// Owning conversation of this program host.
    pub fn conversation(&self) -> attnx_kernel::ConversationId {
        self.info.conversation
    }

    /// True only when `entry` is a committed entry belonging specifically to this program.
    pub fn is_after(&self, entry: EntryId) -> bool {
        self.after == Some(entry)
    }

    /// True once `ProgramEnd` has already been applied (including during `open` at the final cursor).
    pub fn is_ended(&self) -> bool {
        self.ended
    }

    /// True once this program has committed `ProgramEnd` and emitted its idle status.
    pub fn is_terminal_caught_up(&self) -> bool {
        self.ended
            && self.status
                == Some(Frame::Status {
                    working: false,
                    retry: None,
                })
    }

    pub async fn next(&mut self) -> Result<Frames, SessionError> {
        loop {
            let (session, look_at) = (self.chat.session().clone(), self.look_at);
            let due = async {
                match look_at {
                    Some(at) => session.sleep_until(at).await,
                    None => pending().await,
                }
            };
            let changed = match select(pin!(self.watch.next()), pin!(due)).await {
                Either::Left((live, _)) => Some(live?),
                Either::Right(_) => None,
            };
            self.look_at = Some(0);
            let live = match changed {
                Some(live) => live,
                None => self.chat.watch().next().await?,
            };
            let live = live.unwrap_or_default();
            let entries = self.chat.entries(self.scan_after).await?;
            let own_entries: Vec<EntryRecord> = entries
                .into_iter()
                .filter(|entry| {
                    self.scan_after = Some(entry.id);
                    self.owns_entry(entry)
                })
                .collect();
            let mut lines = Frames::new();
            if own_entries.is_empty() {
                if let Some(program) = live.programs.iter().find(|p| p.task == self.info.task) {
                    self.learn_nested(program).await?;
                    self.look_active(program, &mut lines);
                } else {
                    self.look_idle(&mut lines);
                }
            } else {
                let mut nested = HashMap::new();
                for entry in &own_entries {
                    if let Some(Note::Nested {
                        task,
                        program: Some(p),
                        ..
                    }) = Note::of(entry)
                        && p == self.info.task
                    {
                        nested.insert(entry.id, self.chat.nested(task).await?);
                    }
                }
                let before_after = self.after;
                for entry in own_entries {
                    let nested = nested.remove(&entry.id);
                    self.apply_entry(entry, nested, &mut lines);
                }
                if self.after != before_after
                    && let Some(after) = self.after
                {
                    lines.push(Frame::Position { after });
                }
            }
            if !lines.is_empty() {
                return Ok(lines);
            }
        }
    }

    fn owns_entry(&self, entry: &EntryRecord) -> bool {
        match Note::of(entry) {
            Some(
                Note::ProgramStart { program, .. }
                | Note::ProgramMoved { program }
                | Note::ProgramEnd { program, .. }
                | Note::Nested {
                    program: Some(program),
                    ..
                },
            ) => program == self.info.task,
            _ => false,
        }
    }

    async fn learn_nested(&mut self, program: &LiveProgram) -> Result<(), SessionError> {
        for slot in &program.slots {
            let id = call_id(program.generation, &slot.call);
            if !self.calls.contains_key(&id) {
                let nested = self.chat.nested(slot.task).await?;
                self.calls.insert(id, nested.call);
            }
        }
        Ok(())
    }

    fn apply_entry(&mut self, entry: EntryRecord, nested: Option<NestedCall>, lines: &mut Frames) {
        self.after = Some(entry.id);
        match Note::of(&entry) {
            Some(Note::ProgramStart {
                generation,
                call,
                name,
                ..
            }) => {
                let id = call_id(generation, &call);
                let item = Item::Call {
                    by: None,
                    tool: name,
                    arguments: self.info.call.arguments.clone(),
                    status: SlotStatus::Pending,
                    end: None,
                    text: String::new(),
                    images: 0,
                    details: None,
                };
                self.show(id, item, lines);
            }
            Some(Note::ProgramMoved { .. }) => {}
            Some(Note::Nested { generation, .. }) => {
                if let Some(nested) = nested {
                    self.nested(generation, nested, lines);
                }
            }
            Some(Note::ProgramEnd {
                generation,
                call,
                name,
                end,
                text,
                images,
                details,
                ..
            }) => {
                self.ended = true;
                let id = call_id(generation, &call);
                self.shown.clear();
                self.calls.clear();
                self.output_at.clear();
                let item = Item::Call {
                    by: None,
                    tool: name,
                    arguments: self.info.call.arguments.clone(),
                    status: SlotStatus::Done,
                    end: Some(end),
                    text,
                    images,
                    details,
                };
                lines.push(Frame::Item { id, item });
            }
            _ => {}
        }
    }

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

    fn look_active(&mut self, program: &LiveProgram, lines: &mut Frames) {
        self.look_at = None;
        let host_id = call_id(program.generation, &program.call);
        let mut host_item = item_of(&self.info.call, None, program.status);
        if let (Some(output), Some(text)) = (&program.output, host_item.text()) {
            *text = end_of(output.text()).into();
        }
        self.show_throttled(
            host_id,
            host_item,
            program.status,
            program.output.is_some(),
            lines,
        );
        for slot in &program.slots {
            self.slot(program.generation, slot, lines);
        }
        let status = Frame::Status {
            working: true,
            retry: None,
        };
        if self.status.as_ref() != Some(&status) {
            self.status = Some(status.clone());
            lines.push(status);
        }
    }

    fn look_idle(&mut self, lines: &mut Frames) {
        self.look_at = None;
        let status = Frame::Status {
            working: false,
            retry: None,
        };
        if self.status.as_ref() != Some(&status) {
            self.status = Some(status.clone());
            lines.push(status);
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
        self.show_throttled(id, item, slot.status, slot.output.is_some(), lines);
    }

    fn show_throttled(
        &mut self,
        id: String,
        item: Item,
        status: SlotStatus,
        has_output: bool,
        lines: &mut Frames,
    ) {
        let shown = self.shown.get(&id);
        if shown == Some(&item) {
            return;
        }
        let now = self.chat.session().now();
        let goes_on = matches!(shown, Some(Item::Call { status: prev, .. }) if *prev == status);
        if let Some(at) = self.output_at.get(&id)
            && goes_on
            && now < at + OUTPUT_EVERY
        {
            self.look_at = Some(at + OUTPUT_EVERY);
            return;
        }
        if has_output {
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
