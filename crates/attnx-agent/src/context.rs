//! What a conversation holds, and what a model sees of it.

use std::collections::HashMap;

use attnx_kernel::{
    ConversationId, EntryId, EntryQuery, EntryRecord, ScanOrder, Session, SessionError,
};
use attnx_models::{Block, Message, Part, Setup, StopReason, ToolResultMessage};
use serde_json::json;

/// How many entries one read takes from storage.
const PAGE: usize = 256;

/// About how many tokens a summary leaves as they are, at the end of the conversation. pi-durable
/// has the same default.
const KEPT: u64 = 20_000;
/// What an image counts for, in bytes of text. pi-ai takes the same.
const IMAGE: usize = 4800;

/// The entries after `after`, oldest first.
pub(crate) async fn entries(
    session: &Session,
    conversation: ConversationId,
    after: Option<EntryId>,
) -> Result<Vec<EntryRecord>, SessionError> {
    scan(
        session,
        conversation,
        after.map(|EntryId(id)| EntryId(id + 1)),
    )
    .await
}

async fn scan(
    session: &Session,
    conversation: ConversationId,
    oldest: Option<EntryId>,
) -> Result<Vec<EntryRecord>, SessionError> {
    let query = EntryQuery {
        conversation,
        oldest,
        newest: None,
        order: Some(ScanOrder::Ascending),
    };
    let mut entries = Vec::new();
    let mut cursor = None;
    loop {
        let page = session.read(move |records| records.scan_entries(query, PAGE, cursor));
        let page = page.await?;
        entries.extend(page.items);
        cursor = page.next;
        if cursor.is_none() {
            return Ok(entries);
        }
    }
}

/// The part of a conversation that a model sees: all of it, or the newest summary and what that
/// leaves as it is.
pub(crate) struct Context {
    pub summary: Option<EntryId>,
    /// The summary comes first.
    seen: Vec<Seen>,
}

/// An entry that the model sees something of.
struct Seen {
    id: EntryId,
    messages: Vec<Message>,
}

/// Where a summary can take the place of what came before.
pub(crate) struct Cut {
    pub before: Vec<Message>,
    /// The first entry that stays.
    pub kept: EntryId,
}

impl Context {
    pub async fn of(session: &Session, conversation: ConversationId) -> Result<Self, SessionError> {
        let summary = session.read(move |records| records.latest_head_marker(conversation, None));
        let summary = summary.await?;
        let from = summary.as_ref().and_then(|summary| summary.head);
        let entries = scan(session, conversation, from).await?.into_iter();
        let entries = entries.filter(|entry| entry.head.is_none());
        let newest = summary.as_ref().map_or(EntryId(0), |summary| summary.id);
        let mut context = Context {
            summary: summary.as_ref().map(|summary| summary.id),
            seen: Vec::new(),
        };
        for entry in summary.into_iter().chain(entries) {
            let mut messages = Vec::new();
            for message in entry.model.into_iter().flatten() {
                let unreadable = |error| format!("entry {} holds no message: {error}", entry.id);
                let message = serde_json::from_value(message)
                    .map_err(|error| SessionError::Rejected(unreadable(error)))?;
                // What is left of an older setup would take the place of a part of the whole one, which
                // follows a summary.
                let is_old = matches!(message, Message::System(_)) && entry.id < newest;
                if !is_old && !has_failed(&message) {
                    messages.push(message);
                }
            }
            if !messages.is_empty() {
                let id = entry.id;
                context.seen.push(Seen { id, messages });
            }
        }
        Ok(context)
    }

    pub fn messages(&self) -> Vec<Message> {
        arrange(messages(&self.seen))
    }

    /// About how many tokens the model reads. Its last answer says how many there were until then.
    pub fn tokens(&self) -> u64 {
        let counted = self.seen.iter().enumerate().rev().find_map(|(at, seen)| {
            // An answer from before the summary counts what the summary has replaced.
            let is_after = self.summary.is_none_or(|summary| seen.id > summary);
            match seen.messages.last() {
                Some(Message::Assistant(answer)) if is_after && answer.usage.total() > 0 => {
                    Some((at + 1, answer.usage.total()))
                }
                _ => None,
            }
        });
        let (from, counted) = counted.unwrap_or_default();
        counted + tokens(messages(&self.seen[from..]))
    }

    /// About how many tokens the model reads once `summary` has the place of all before `kept`. It
    /// then hears its whole setup again. The provider's count of before is no help: what an estimate
    /// takes off it is wrong by as much as the estimate of all that goes.
    pub fn tokens_after(&self, summary: &Message, kept: EntryId, setup: &Setup) -> u64 {
        let setup = Setup::default().change_to(setup, 0);
        let setup = setup.map(Message::System);
        tokens(setup.iter().chain([summary]).chain(self.from(kept)))
    }

    /// The messages that stay when a summary takes the place of all before `kept`.
    fn from(&self, kept: EntryId) -> impl Iterator<Item = &Message> {
        let stays = move |seen: &&Seen| seen.id >= kept && Some(seen.id) != self.summary;
        let stays = self.seen.iter().filter(stays);
        let stays = stays.flat_map(|seen| &seen.messages);
        stays.filter(|message| !matches!(message, Message::System(_)))
    }

    /// The conversation as it was when `last` was its newest entry.
    pub fn until(mut self, last: EntryId) -> Self {
        self.seen.retain(|seen| seen.id <= last);
        self
    }

    pub fn newest(&self) -> Option<EntryId> {
        self.seen.last().map(|seen| seen.id)
    }

    /// The first entry after `last` that can follow a summary of all up to it. When there is none, the
    /// newest message or answer. None when a summary would replace nothing.
    pub fn first_after(&self, last: EntryId) -> Option<EntryId> {
        let first = usize::from(self.summary.is_some());
        let mut turns = self
            .seen
            .iter()
            .skip(first)
            .filter(|seen| seen.starts_turn());
        // A summary has to replace one at least.
        turns.next()?;
        let turns: Vec<EntryId> = turns.map(|seen| seen.id).collect();
        let newer = turns.iter().find(|id| **id > last);
        newer.or(turns.last()).copied()
    }

    /// The first entry that stays when a summary of all up to `last` is put in place now. None when more
    /// than `most` tokens are newer and a new summary would leave less.
    pub fn kept_after(&self, last: EntryId, most: u64) -> Option<EntryId> {
        let kept = self.first_after(last)?;
        let is_best = || self.cut().is_none_or(|cut| cut.kept <= kept);
        let is_little = tokens(self.from(kept)) <= most;
        (is_little || is_best()).then_some(kept)
    }

    /// None when a summary would replace nothing.
    pub fn cut(&self) -> Option<Cut> {
        let first = usize::from(self.summary.is_some());
        let mut kept = 0;
        let from = (first..self.seen.len()).rev().find(|at| {
            kept += tokens(&self.seen[*at].messages);
            kept >= KEPT
        })?;
        let starts = |at: &usize| self.seen[*at].starts_turn();
        let after = (from..self.seen.len()).find(starts);
        let cut = after.or_else(|| (first..from).rev().find(starts))?;
        (cut > first).then(|| Cut {
            before: arrange(messages(&self.seen[..cut])),
            kept: self.seen[cut].id,
        })
    }
}

impl Seen {
    /// Whether what stays can start here. A result stays with its call.
    fn starts_turn(&self) -> bool {
        let first = self.messages.first();
        matches!(first, Some(Message::User(_) | Message::Assistant(_)))
    }
}

fn messages(seen: &[Seen]) -> impl Iterator<Item = &Message> {
    seen.iter().flat_map(|seen| &seen.messages)
}

/// The model does not see an answer that failed.
fn has_failed(message: &Message) -> bool {
    let whole = [StopReason::Stop, StopReason::Length, StopReason::ToolUse];
    matches!(message, Message::Assistant(answer) if !whole.contains(&answer.stop_reason))
}

/// About how many tokens the messages have, at 3.85 bytes for a token. A chat of 1,339 answers had
/// that many, and what stayed after its 15 summaries was then counted with a mean error of 5%.
pub(crate) fn tokens<'a>(messages: impl IntoIterator<Item = &'a Message>) -> u64 {
    let bytes: usize = messages.into_iter().map(bytes).sum();
    (bytes as u64 * 20).div_ceil(77)
}

fn bytes(message: &Message) -> usize {
    let parts = |parts: &[Part]| {
        let bytes = parts.iter().map(|part| match part {
            Part::Text { text } => text.len(),
            Part::Image { .. } => IMAGE,
        });
        bytes.sum()
    };
    match message {
        Message::System(change) => json!(change).to_string().len(),
        Message::User(user) => parts(&user.content),
        Message::ToolResult(result) => parts(&result.content),
        Message::Assistant(answer) => {
            let blocks = answer.content.iter().map(|block| match block {
                Block::Text { text, .. } => text.len(),
                Block::Thinking { thinking, .. } => thinking.len(),
                Block::ToolCall(call) => call.name.len() + json!(call.arguments).to_string().len(),
            });
            blocks.sum()
        }
    }
}

/// Gives each tool call its result right after the answer that made it, as providers ask for.
fn arrange<'a>(messages: impl Iterator<Item = &'a Message>) -> Vec<Message> {
    let mut arranged = Vec::new();
    let mut open: HashMap<String, usize> = HashMap::new();
    for message in messages.cloned() {
        match message {
            Message::Assistant(answer) => {
                let first = arranged.len() + 1;
                let calls = answer.tool_calls().enumerate();
                open = calls
                    .map(|(at, call)| (call.id.clone(), first + at))
                    .collect();
                let missing = match answer.stop_reason {
                    StopReason::Length => "The call did not run, because the answer was cut short.",
                    _ => {
                        "This call had not ended at this point of the conversation, so nothing more \
                         is known of it here. It may still run, or may have done its work."
                    }
                };
                let results: Vec<_> = answer
                    .tool_calls()
                    .map(|call| {
                        Message::ToolResult(ToolResultMessage {
                            tool_call_id: call.id.clone(),
                            tool_name: call.name.clone(),
                            content: vec![Part::text(missing)],
                            details: None,
                            is_error: true,
                            timestamp: answer.timestamp,
                        })
                    })
                    .collect();
                arranged.push(Message::Assistant(answer));
                arranged.extend(results);
            }
            Message::ToolResult(result) => {
                if let Some(at) = open.remove(&result.tool_call_id) {
                    arranged[at] = Message::ToolResult(result);
                }
            }
            other => arranged.push(other),
        }
    }
    arranged
}
