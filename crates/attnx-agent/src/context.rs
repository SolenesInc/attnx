//! What a conversation holds, and what a model sees of it.

use std::collections::HashMap;

use attnx_kernel::{
    ConversationId, EntryId, EntryQuery, EntryRecord, ScanOrder, Session, SessionError,
};
use attnx_models::{Message, Part, StopReason, ToolResultMessage};

/// How many entries one read takes from storage.
const PAGE: usize = 256;

/// The entries after `after`, oldest first.
pub(crate) async fn entries(
    session: &Session,
    conversation: ConversationId,
    after: Option<EntryId>,
) -> Result<Vec<EntryRecord>, SessionError> {
    let query = EntryQuery {
        conversation,
        oldest: after.map(|EntryId(id)| EntryId(id + 1)),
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

pub(crate) async fn messages(
    session: &Session,
    conversation: ConversationId,
) -> Result<Vec<Message>, SessionError> {
    let mut messages = Vec::new();
    for entry in entries(session, conversation, None).await? {
        for message in entry.model.into_iter().flatten() {
            let message = serde_json::from_value(message);
            let unreadable = |error| format!("entry {} holds no message: {error}", entry.id);
            messages.push(message.map_err(|error| SessionError::Rejected(unreadable(error)))?);
        }
    }
    Ok(arrange(messages))
}

/// Leaves out answers that failed, and gives each tool call its result right after the answer
/// that made it, as providers ask for.
fn arrange(messages: Vec<Message>) -> Vec<Message> {
    let mut arranged = Vec::with_capacity(messages.len());
    let mut open: HashMap<String, usize> = HashMap::new();
    for message in messages {
        match message {
            Message::Assistant(answer) => {
                let whole = [StopReason::Stop, StopReason::Length, StopReason::ToolUse];
                if !whole.contains(&answer.stop_reason) {
                    continue;
                }
                let first = arranged.len() + 1;
                let calls = answer.tool_calls().enumerate();
                open = calls
                    .map(|(at, call)| (call.id.clone(), first + at))
                    .collect();
                let missing = match answer.stop_reason {
                    StopReason::Length => "The call did not run, because the answer was cut short.",
                    _ => {
                        "Nothing is known of this call here, because the conversation left another \
                         one before the call had ended. It may have done its work."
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
