//! Structured reply schema validation, per-conversation `reply` tool, and round termination.

use std::collections::BTreeSet;

use attnx_kernel::delta::Op;
use attnx_kernel::{
    ConversationId, Document, EntryId, EntryQuery, History, LatestFork, Place, ScanOrder, Session,
    SessionError, Tx,
};
use attnx_models::{Message, ToolSpec};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::documents::Slot;

const SCAN_PAGE: usize = 64;

/// Unconditionally rejects external `$ref` retrieval so downstream Cargo feature unification
/// on `jsonschema` cannot re-enable HTTP or file I/O inside the no-I/O core.
struct NoExternalRefs;

impl jsonschema::Retrieve for NoExternalRefs {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Err(format!(
            "external `$ref` `{uri}` is not allowed. Inline the definition or put it under `$defs`"
        )
        .into())
    }
}

/// The tool name reserved for structured one-shot / waited replies.
pub const REPLY_TOOL: &str = "reply";

/// Corrective prompt sent once when a schema-constrained agent ends its first run without calling `reply`.
pub(crate) const ASK_REPLY: &str = "Call the reply tool with your result now. Your final answer \
                                    must be passed as the arguments to reply, not as plain text.";

/// Frozen reply JSON Schema for a conversation. A fork starts without one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct ReplyDoc {
    pub schema: Value,
}

impl Document for ReplyDoc {
    const KIND: &'static str = "reply";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        true
    }
}

/// Validates and compiles a reply JSON Schema (Draft 2020-12, external resolution disabled).
pub(crate) fn compile_schema(schema: &Value) -> Result<jsonschema::Validator, String> {
    if !schema.is_object() || schema.get("type").and_then(Value::as_str) != Some("object") {
        return Err(
            "`schema` must be a JSON Schema object with `\"type\": \"object\"` at the top level."
                .into(),
        );
    }
    jsonschema::options()
        .with_draft(jsonschema::Draft::Draft202012)
        .with_retriever(NoExternalRefs)
        .build(schema)
        .map_err(|error| {
            format!("Invalid `schema` (Draft 2020-12, local definitions only): {error}.")
        })
}

/// Validates arguments passed to `reply` against the conversation's frozen schema.
pub(crate) fn validate_reply(schema: &Value, args: &Map<String, Value>) -> Result<Value, String> {
    let validator = compile_schema(schema)?;
    let value = Value::Object(args.clone());
    if let Err(error) = validator.validate(&value) {
        let path = error.instance_path().to_string();
        let where_text = if path.is_empty() {
            String::new()
        } else {
            format!(" at {path}")
        };
        return Err(format!(
            "Your `reply` arguments did not match the required schema{where_text}: {error}. Fix the arguments and call `reply` again."
        ));
    }
    Ok(value)
}

/// The `reply` tool specification advertised to a conversation with a frozen schema.
pub(crate) fn reply_spec(schema: Value) -> ToolSpec {
    ToolSpec {
        name: REPLY_TOOL.into(),
        description: "Deliver your final structured result to the caller. Call this once you have \
                      the answer: plain text alone is not returned, and a valid call ends your \
                      turn after the current tool round."
            .into(),
        parameters: schema,
    }
}

/// Extracts the validated `reply` payload stored in `toolResult.details` for the round starting at
/// `answer`, matching exact `reply` tool call IDs and skipping any interleaved `nested-call`
/// entries. Never parses assistant prose.
pub(crate) async fn reply_of(
    session: &Session,
    conversation: ConversationId,
    answer: EntryId,
    message: &Message,
) -> Result<Option<Value>, SessionError> {
    let Message::Assistant(assistant) = message else {
        return Ok(None);
    };
    let reply_call_ids: BTreeSet<String> = assistant
        .tool_calls()
        .filter(|call| call.name == REPLY_TOOL)
        .map(|call| call.id.clone())
        .collect();
    if reply_call_ids.is_empty() {
        return Ok(None);
    }
    let mut cursor = None;
    loop {
        let query = EntryQuery {
            conversation,
            oldest: Some(answer),
            newest: None,
            order: Some(ScanOrder::Ascending),
        };
        let page = session
            .read(move |records| records.scan_entries(query, SCAN_PAGE, cursor))
            .await?;
        for entry in page.items {
            if entry.id == answer {
                continue;
            }
            if entry.kind == "assistant" || entry.kind == "run-end" {
                return Ok(None);
            }
            let Some(first) = entry.model.and_then(|mut m| m.drain(..).next()) else {
                continue;
            };
            if let Ok(Message::ToolResult(result)) = serde_json::from_value::<Message>(first)
                && result.tool_name == REPLY_TOOL
                && reply_call_ids.contains(&result.tool_call_id)
                && !result.is_error
                && let Some(reply) = result
                    .details
                    .as_ref()
                    .and_then(|details| details.get("reply"))
                && reply.is_object()
            {
                return Ok(Some(reply.clone()));
            }
        }
        cursor = page.next;
        if cursor.is_none() {
            return Ok(None);
        }
    }
}

/// Whether any tool call in the just-completed round was a valid `reply` call (`ReplyGiven`).
pub(crate) async fn round_has_valid_reply(
    tx: &Tx<'_>,
    slots: &[Slot],
) -> Result<bool, SessionError> {
    for slot in slots {
        if slot.name != REPLY_TOOL {
            continue;
        }
        let Some(entry_id) = slot.entry else {
            continue;
        };
        let Some(entry) = tx.entry(entry_id).await? else {
            continue;
        };
        let Some(first) = entry.model.and_then(|mut m| m.drain(..).next()) else {
            continue;
        };
        if let Ok(Message::ToolResult(result)) = serde_json::from_value::<Message>(first)
            && result.tool_name == REPLY_TOOL
            && !result.is_error
            && result
                .details
                .as_ref()
                .and_then(|details| details.get("reply"))
                .is_some_and(Value::is_object)
        {
            return Ok(true);
        }
    }
    Ok(false)
}
