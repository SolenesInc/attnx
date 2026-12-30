//! Whole-program hosting (`ToolInput::Program`), Move, Stop, explicit Stop Preview,
//! and atomic store conflict rejection.

use std::collections::{BTreeMap, BTreeSet};

use attnx_kernel::{
    ConversationId, Delivery, Session, SessionError, Signal, SubmissionId, Task, TaskId,
    TaskRecord, TaskState, Tx,
};
use attnx_models::{Message, Part, ToolCall, UserMessage};
use attnx_telemetry::ToolCallEnd;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::agents::{self, Carrier, CarrierInput, CarriersDoc, Registry};
use crate::documents::{
    Ask, BackgroundCall, Inbox, Live, LiveProgram, Note, ProgramState, Queued, Store, StoreConflict,
};
use crate::runs;
use crate::tail::Tail;
use crate::tool::ToolOutput;

/// Maximum UTF-8 bytes kept for a short program description.
const MAX_DESCRIPTION_BYTES: usize = 120;

/// Launch options parsed from a program tool call (`codemode`) when `Host::with_movable_programs`
/// is enabled.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProgramLaunch {
    pub background: bool,
    pub description: Option<String>,
}

/// Single-use signal sent to a foreground program launcher (`At::AwaitProgram`) when either
/// `Move` or program completion wins the race.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "camelCase")]
pub(crate) enum ProgramSignal {
    Moved {
        host: TaskId,
    },
    Finished {
        end: ToolCallEnd,
        output: Box<ToolOutput>,
    },
}

impl ProgramSignal {
    pub(crate) const KEY: &str = "outcome";
}

impl Signal for ProgramSignal {
    const NAME: &'static str = "program";
    const VERSION: u32 = 1;
}

/// Outcome of calling `Conversation::move_program`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MoveOutcome {
    /// Moved the foreground program to the background and released its launcher with a receipt.
    Moved,
    /// The program was already running in the background.
    AlreadyBackground,
    /// The program already finished, was stopped, or does not belong to this conversation.
    NotForeground,
}

/// Scope for `Agent::preview_stop` and `Agent::stop_with_agents`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum StopScope {
    /// Stop one program host and preview active agent requests originated by it recursively.
    Program {
        conversation: ConversationId,
        program: TaskId,
    },
    /// Stop a conversation's active turn (and its foreground program hosts) and preview active
    /// agent requests originated by that turn recursively.
    Turn { conversation: ConversationId },
    /// Preview stopping/closing an entire root family (root + all active subagents + programs).
    Family { root: ConversationId },
}

/// Active program included in a `StopPreview`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopProgramPreview {
    pub conversation: ConversationId,
    pub task: TaskId,
    pub call: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub state: ProgramState,
}

/// Additional sender sharing an active turn on a subagent.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum StopSender {
    User,
    Agent {
        conversation: ConversationId,
        name: String,
    },
}

/// Identifies the exact live operation on a subagent captured by a `StopPreview`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum StopOperation {
    /// The agent's current run, keyed by its stable `LiveRun::origin` generation task ID.
    ActiveTurn { run_origin: TaskId },
    /// Only pending/queued requests belonging to the stop scope (without touching an unrelated
    /// active turn or idle state).
    PendingRequests {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        submissions: Vec<SubmissionId>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        carriers: Vec<TaskId>,
    },
}

/// One live agent operation found in a `StopPreview`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopAgentPreview {
    pub conversation: ConversationId,
    pub name: String,
    pub operation: StopOperation,
    /// Originating carrier tasks belonging to the stop scope.
    pub carriers: Vec<TaskId>,
    /// Additional senders sharing this active turn (empty when unshared). When non-empty,
    /// `stop_with_agents` requires `ConfirmedAgentStop::allow_shared = true`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub other_senders: Vec<StopSender>,
}

/// Fresh preview of the exact live work affected by a stop.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopPreview {
    pub scope: StopScope,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub programs: Vec<StopProgramPreview>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<StopAgentPreview>,
}

/// One confirmed agent operation passed to `Agent::stop_with_agents`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfirmedAgentStop {
    pub conversation: ConversationId,
    pub operation: StopOperation,
    /// Must be `true` to stop a turn that is shared with additional senders (a person or another
    /// agent/program outside the stop scope).
    #[serde(default)]
    pub allow_shared: bool,
}

/// Confirmed selection from a fresh `StopPreview`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopSelection {
    pub scope: StopScope,
    #[serde(default)]
    pub agents: Vec<ConfirmedAgentStop>,
}

/// Why a confirmed agent operation was skipped during `Agent::stop_with_agents`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SkippedStopReason {
    /// The previewed turn already ended or a newer turn began.
    Stale,
    /// The active turn is shared with additional senders and `allow_shared` was false.
    SharedTurnNeedsSelection,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkippedStop {
    pub conversation: ConversationId,
    pub reason: SkippedStopReason,
}

/// Result of `Agent::stop_with_agents`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StopResult {
    pub stopped_primary: bool,
    pub stopped_agents: Vec<ConversationId>,
    pub skipped: Vec<SkippedStop>,
    /// Queued non-notice messages withdrawn and settled as aborted per conversation, so clients
    /// can return them to each conversation's composer.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub withdrawn: BTreeMap<ConversationId, Vec<Queued>>,
}

/// Normalizes an optional short description provided on a program launch.
pub(crate) fn normalize_description(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }
    let single_line = trimmed.lines().next().map(str::trim).unwrap_or(trimmed);
    if single_line.len() <= MAX_DESCRIPTION_BYTES {
        return Some(single_line.to_owned());
    }
    let end = single_line.floor_char_boundary(MAX_DESCRIPTION_BYTES);
    Some(format!("{}…", &single_line[..end]))
}

/// Short fallback label when a program has no explicit description.
pub(crate) fn fallback_description(call: &ToolCall) -> String {
    if call.name == "codemode" {
        "code mode program".to_owned()
    } else {
        format!("{} program", call.name)
    }
}

/// Receipt returned to the foreground launcher when a program starts in the background or moves.
pub(crate) fn background_receipt(
    host: TaskId,
    description: Option<&str>,
    moved: bool,
) -> ToolOutput {
    let label = description
        .filter(|d| !d.trim().is_empty())
        .map(|d| format!(" ({d})"))
        .unwrap_or_default();
    let text = if moved {
        format!(
            "Program moved to the background as {host}{label}. You will receive one message when \
             it finishes."
        )
    } else {
        format!(
            "Program started in the background as {host}{label}. You will receive one message \
             when it finishes."
        )
    };
    ToolOutput {
        content: vec![Part::text(text)],
        details: Some(json!({
            "program": host.0.to_string(),
            "background": true,
            "moved": moved,
        })),
        ..ToolOutput::default()
    }
}

/// Stable completion ID for a detached program's terminal `Ask::Hear` message.
pub(crate) fn completion_request_id(host: TaskId) -> String {
    format!("program-end:{host}")
}

/// Applies per-key `store_updates` atomically against `Store(conversation)`.
///
/// When `expected` is provided, rejects the entire write if any updated or deleted key's live
/// value differs from both its start baseline and its proposed value (with JSON `null` distinct
/// from absence). On conflict, mutates nothing and attaches `{saved: false, result, conflicts}`
/// to `output.details` and `output.notes` while keeping `output.content` intact.
pub(crate) async fn apply_store_updates(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    output: &mut ToolOutput,
    end: &mut ToolCallEnd,
    updates: BTreeMap<String, Option<Value>>,
    expected: Option<BTreeMap<String, Option<Value>>>,
) -> Result<(), SessionError> {
    if *end != ToolCallEnd::Done || updates.is_empty() {
        return Ok(());
    }
    let existing = tx.existing_doc::<Store>(conversation).await?;
    if let Some(expected) = expected {
        let empty = BTreeMap::new();
        let current_values = existing.as_deref().map(|s| &s.values).unwrap_or(&empty);
        let conflicts = Store::conflicts(current_values, &expected, &updates);
        if !conflicts.is_empty() {
            record_store_conflict(output, end, conflicts);
            return Ok(());
        }
    }

    let applied = match existing {
        Some(kept) => kept.apply(updates),
        None if updates.values().any(Option::is_some) => {
            let mut fresh = Store::default();
            match fresh.apply(updates) {
                Ok(()) => {
                    tx.doc(conversation, || fresh).await?;
                    Ok(())
                }
                Err(why) => Err(why),
            }
        }
        None => Ok(()),
    };
    if let Err(why) = applied {
        output
            .notes
            .push(format!("Could not save stored values: {why}"));
        output.is_error = true;
        *end = ToolCallEnd::Failed;
    }
    Ok(())
}

/// Maximum bytes of `result` repeated inside the conflict JSON note (larger results stay in
/// `output.content` and `output.details` without being duplicated in `output.notes`).
const CONFLICT_NOTE_RESULT_LIMIT: usize = 4 * 1024;

fn record_store_conflict(
    output: &mut ToolOutput,
    end: &mut ToolCallEnd,
    conflicts: Vec<StoreConflict>,
) {
    let result_text = output
        .content
        .iter()
        .filter_map(|part| match part {
            Part::Text { text } => Some(text.as_str()),
            Part::Image { .. } => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    let details_payload = json!({
        "saved": false,
        "result": result_text,
        "conflicts": conflicts,
    });
    let note_payload = if result_text.len() <= CONFLICT_NOTE_RESULT_LIMIT {
        &details_payload
    } else {
        &json!({
            "saved": false,
            "conflicts": conflicts,
        })
    };
    let summary = match conflicts.as_slice() {
        [only] => format!(
            "Could not save stored values: Key {:?} changed while this program ran. No stored \
             values changed.\n{}",
            only.key,
            serde_json::to_string(note_payload).expect("conflict payload serializes")
        ),
        many => {
            let names: Vec<String> = many.iter().map(|c| format!("{:?}", c.key)).collect();
            format!(
                "Could not save stored values: Keys {} changed while this program ran. No stored \
                 values changed.\n{}",
                names.join(", "),
                serde_json::to_string(note_payload).expect("conflict payload serializes")
            )
        }
    };
    output.details = Some(details_payload);
    output.notes.push(summary);
    output.is_error = true;
    *end = ToolCallEnd::Failed;
}

/// Aborts all foreground program hosts on `conversation` in the same commit as a turn stop or
/// archive. Detached (`ProgramState::Background`) programs survive untouched.
pub(crate) async fn abort_foreground_in_tx(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<Vec<TaskId>, SessionError> {
    let hosts: Vec<TaskId> = tx
        .existing_doc::<Live>(conversation)
        .await?
        .map(|live| {
            live.programs
                .iter()
                .filter(|program| program.state == ProgramState::Foreground)
                .map(|program| program.task)
                .collect()
        })
        .unwrap_or_default();
    let mut aborted = Vec::new();
    for host in hosts {
        if tx.abort_task(host).await? {
            aborted.push(host);
        }
    }
    Ok(aborted)
}

/// Atomically moves a running foreground program into the background and releases its launcher.
pub(crate) async fn move_program(
    session: &Session,
    conversation: ConversationId,
    program_id: TaskId,
) -> Result<MoveOutcome, SessionError> {
    session
        .commit(async |tx| move_program_in_tx(tx, conversation, program_id).await)
        .await
}

pub(crate) async fn move_program_in_tx(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    program_id: TaskId,
) -> Result<MoveOutcome, SessionError> {
    let Some(live) = tx.existing_doc::<Live>(conversation).await? else {
        return Ok::<_, SessionError>(MoveOutcome::NotForeground);
    };
    let Some(entry) = live.programs.iter().find(|p| p.task == program_id).cloned() else {
        return Ok(MoveOutcome::NotForeground);
    };
    if entry.state == ProgramState::Background {
        return Ok(MoveOutcome::AlreadyBackground);
    }
    let host_live = tx
        .task(program_id)
        .await?
        .is_some_and(|t| !is_terminal(&t) && !t.abort_requested);
    let launcher_live = tx
        .task(entry.launcher)
        .await?
        .is_some_and(|t| !is_terminal(&t) && !t.abort_requested);
    if !host_live || !launcher_live {
        return Ok(MoveOutcome::NotForeground);
    }
    let delivery = tx
        .signal(
            entry.launcher,
            ProgramSignal::KEY,
            &ProgramSignal::Moved { host: program_id },
        )
        .await?;
    if delivery != Delivery::Delivered {
        return Ok(MoveOutcome::NotForeground);
    }
    let live = tx.doc(conversation, Live::default).await?;
    if let Some(program) = live.program(program_id) {
        program.state = ProgramState::Background;
    }
    if !live.background.iter().any(|bg| bg.task == program_id) {
        live.background.push(BackgroundCall {
            id: program_id,
            generation: entry.generation,
            call: entry.call,
            name: entry.name,
            task: program_id,
        });
    }
    let moved = attnx_kernel::NewEntry {
        kind: "program-moved".into(),
        data: Some(Note::ProgramMoved { program: program_id }.json()),
        ..attnx_kernel::NewEntry::default()
    };
    tx.append_entry(conversation, moved).await?;
    Ok(MoveOutcome::Moved)
}

/// Stops one program host (foreground or background) and its nested tool calls. Never stops
/// subagents (including waited or `once` agents).
pub(crate) async fn stop_program(
    session: &Session,
    conversation: ConversationId,
    program_id: TaskId,
) -> Result<bool, SessionError> {
    session
        .commit(async |tx| stop_program_in_tx(tx, conversation, program_id).await)
        .await
}

pub(crate) async fn stop_program_in_tx(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    program_id: TaskId,
) -> Result<bool, SessionError> {
    let owns = tx
        .existing_doc::<Live>(conversation)
        .await?
        .is_some_and(|live| live.programs.iter().any(|p| p.task == program_id));
    if !owns {
        return Ok::<_, SessionError>(false);
    }
    let Some(task) = tx.task(program_id).await? else {
        return Ok(false);
    };
    if task.conversation_id != conversation {
        return Ok(false);
    }
    tx.abort_task(program_id).await
}

/// Queues the terminal `Ask::Hear` report of a detached program with a stable completion ID, or
/// appends a passive entry if the parent subagent is archived, or drops if the branch is retired.
pub(crate) async fn tell_program_end(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    host: TaskId,
    background: BackgroundCall,
    description: Option<&str>,
    output: ToolOutput,
    end: ToolCallEnd,
) -> Result<bool, SessionError> {
    let root = agents::root_of_tx(tx, conversation).await?;
    let registry = tx.existing_doc::<Registry>(root).await?.cloned();
    if registry.as_ref().is_some_and(|reg| reg.retired) {
        return Ok(false);
    }
    let label = description
        .filter(|d| !d.trim().is_empty())
        .map(|d| format!(" ({d})"))
        .unwrap_or_default();
    let BackgroundCall { id, name, .. } = &background;
    let who = format!(
        "This message comes from attnx, not from the user. The call of {name} that ran in the \
         background as {id}{label} has ended.\n"
    );
    let content: Vec<Part> = [Part::text(who)]
        .into_iter()
        .chain(output.into_parts())
        .collect();
    let is_archived = conversation != root
        && registry
            .as_ref()
            .and_then(|reg| reg.agents.get(&conversation))
            .is_some_and(|rec| rec.archived);
    if is_archived {
        let message = Message::User(UserMessage {
            content,
            timestamp: tx.now(),
        });
        let note = Note::Background { background, end };
        runs::append(tx, conversation, "background", &message, Some(note)).await?;
        return Ok(false);
    }
    let completion_id = completion_request_id(host);
    if tx
        .submission_by_request(conversation, &completion_id)
        .await?
        .is_some()
    {
        return Ok(false);
    }
    let hear = Ask::Hear {
        background,
        end,
        content,
    };
    let (_, started) = runs::queue(tx, conversation, Some(completion_id), hear).await?;
    Ok(started)
}

/// Records that a background program was stopped without waking its parent conversation.
pub(crate) async fn tell_program_stopped(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    background: BackgroundCall,
    description: Option<&str>,
    output: Option<Tail>,
) -> Result<(), SessionError> {
    let BackgroundCall { id, name, .. } = &background;
    let label = description
        .filter(|d| !d.trim().is_empty())
        .map(|d| format!(" ({d})"))
        .unwrap_or_default();
    let mut parts = Vec::new();
    let mut text = format!(
        "This message comes from attnx, not from the user. The call of {name} that ran in the \
         background as {id}{label} was stopped, and no other message comes about it. It may have \
         done a part of its work."
    );
    if let Some(mut tail) = output {
        tail.cut();
        let shown = tail.text();
        if !shown.is_empty() {
            text.push('\n');
            text.push_str(shown);
        }
        if let Some(missing) = tail.missing() {
            text.push('\n');
            text.push_str(&missing);
        }
    }
    parts.push(Part::text(text));
    let message = Message::User(UserMessage {
        content: parts,
        timestamp: tx.now(),
    });
    let note = Note::Background {
        background,
        end: ToolCallEnd::Aborted,
    };
    runs::append(tx, conversation, "background", &message, Some(note)).await?;
    Ok(())
}

/// Builds a fresh preview of the exact live work in `scope`.
pub(crate) async fn preview_stop(
    session: &Session,
    scope: StopScope,
) -> Result<StopPreview, SessionError> {
    session
        .commit(async |tx| preview_stop_in_tx(tx, scope).await)
        .await
}

/// Executes a confirmed group stop from a fresh preview atomically in one transaction.
///
/// Stops only the primary target and the confirmed live agent operations whose `operation`
/// still matches live state (and whose `allow_shared` is `true` if additional senders share the
/// turn). Never archives any agent, never touches `Anchor` tasks, never silences senders that
/// were not stopped, and preserves later personal turns, personal follow-ups, and unrelated
/// senders' queued work.
pub(crate) async fn stop_with_agents(
    session: &Session,
    selection: StopSelection,
) -> Result<StopResult, SessionError> {
    session
        .commit(async |tx| stop_with_agents_in_tx(tx, selection).await)
        .await
}

pub(crate) async fn stop_with_agents_in_tx(
    tx: &mut Tx<'_>,
    selection: StopSelection,
) -> Result<StopResult, SessionError> {
            let fresh = preview_stop_in_tx(tx, selection.scope).await?;
            let fresh_by_agent: BTreeMap<ConversationId, StopAgentPreview> = fresh
                .agents
                .iter()
                .map(|a| (a.conversation, a.clone()))
                .collect();

            let mut result = StopResult::default();
            let root = scope_root(tx, selection.scope).await?;

            // Phase 1: Validate every confirmed agent selection BEFORE mutating anything, so we
            // know the exact set of actually-stopped origins (preventing us from silencing or
            // withdrawing carriers belonging to unstopped/skipped intermediate senders).
            enum ValidatedAgentStop {
                ActiveTurn {
                    conversation: ConversationId,
                    run_origin: TaskId,
                    preview: StopAgentPreview,
                },
                PendingRequests {
                    conversation: ConversationId,
                    submissions: BTreeSet<SubmissionId>,
                    carriers: BTreeSet<TaskId>,
                    preview: StopAgentPreview,
                },
            }

            let mut validated = Vec::new();
            let mut handled = BTreeSet::new();
            for confirmed in selection.agents {
                if !handled.insert(confirmed.conversation) {
                    continue;
                }
                let Some(current) = fresh_by_agent.get(&confirmed.conversation) else {
                    result.skipped.push(SkippedStop {
                        conversation: confirmed.conversation,
                        reason: SkippedStopReason::Stale,
                    });
                    continue;
                };
                match (&confirmed.operation, &current.operation) {
                    (
                        StopOperation::ActiveTurn { run_origin: want },
                        StopOperation::ActiveTurn { run_origin: now },
                    ) if want == now => {
                        if !current.other_senders.is_empty() && !confirmed.allow_shared {
                            result.skipped.push(SkippedStop {
                                conversation: confirmed.conversation,
                                reason: SkippedStopReason::SharedTurnNeedsSelection,
                            });
                            continue;
                        }
                        validated.push(ValidatedAgentStop::ActiveTurn {
                            conversation: confirmed.conversation,
                            run_origin: *now,
                            preview: current.clone(),
                        });
                    }
                    (
                        StopOperation::PendingRequests {
                            submissions: want_subs,
                            carriers: want_carriers,
                        },
                        StopOperation::PendingRequests {
                            submissions: now_subs,
                            carriers: now_carriers,
                        },
                    ) => {
                        let sub_set: BTreeSet<SubmissionId> = want_subs
                            .iter()
                            .copied()
                            .filter(|s| now_subs.contains(s))
                            .collect();
                        let carrier_set: BTreeSet<TaskId> = want_carriers
                            .iter()
                            .copied()
                            .filter(|c| now_carriers.contains(c))
                            .collect();
                        let has_family_programs =
                            matches!(selection.scope, StopScope::Family { .. })
                                && fresh
                                    .programs
                                    .iter()
                                    .any(|p| p.conversation == confirmed.conversation);
                        if sub_set.is_empty() && carrier_set.is_empty() && !has_family_programs {
                            result.skipped.push(SkippedStop {
                                conversation: confirmed.conversation,
                                reason: SkippedStopReason::Stale,
                            });
                            continue;
                        }
                        validated.push(ValidatedAgentStop::PendingRequests {
                            conversation: confirmed.conversation,
                            submissions: sub_set,
                            carriers: carrier_set,
                            preview: current.clone(),
                        });
                    }
                    _ => {
                        result.skipped.push(SkippedStop {
                            conversation: confirmed.conversation,
                            reason: SkippedStopReason::Stale,
                        });
                    }
                }
            }

            // Compute exact origins actually being stopped (primary + confirmed non-skipped agents).
            let mut stopped_programs: BTreeSet<TaskId> = BTreeSet::new();
            let mut stopped_runs: BTreeSet<(ConversationId, TaskId)> = BTreeSet::new();
            match selection.scope {
                StopScope::Program {
                    conversation,
                    program,
                } => {
                    if let Some(live) = tx.existing_doc::<Live>(conversation).await?
                        && live.programs.iter().any(|p| p.task == program)
                    {
                        stopped_programs.insert(program);
                    }
                }
                StopScope::Turn { conversation } => {
                    if let Some(live) = tx.existing_doc::<Live>(conversation).await? {
                        if let Some(run) = &live.run {
                            stopped_runs.insert((conversation, run.origin.unwrap_or(run.task)));
                        }
                        for p in &live.programs {
                            if p.state == ProgramState::Foreground {
                                stopped_programs.insert(p.task);
                            }
                        }
                    }
                }
                StopScope::Family { root } => {
                    if let Some(live) = tx.existing_doc::<Live>(root).await? {
                        if let Some(run) = &live.run {
                            stopped_runs.insert((root, run.origin.unwrap_or(run.task)));
                        }
                        for p in &live.programs {
                            stopped_programs.insert(p.task);
                        }
                    }
                }
            }
            for item in &validated {
                match item {
                    ValidatedAgentStop::ActiveTurn {
                        conversation,
                        run_origin,
                        ..
                    } => {
                        stopped_runs.insert((*conversation, *run_origin));
                        if let Some(live) = tx.existing_doc::<Live>(*conversation).await? {
                            for p in &live.programs {
                                if matches!(selection.scope, StopScope::Family { .. })
                                    || p.state == ProgramState::Foreground
                                {
                                    stopped_programs.insert(p.task);
                                }
                            }
                        }
                    }
                    ValidatedAgentStop::PendingRequests { conversation, .. }
                        if matches!(selection.scope, StopScope::Family { .. }) =>
                    {
                        if let Some(live) = tx.existing_doc::<Live>(*conversation).await? {
                            for p in &live.programs {
                                stopped_programs.insert(p.task);
                            }
                        }
                    }
                    _ => {}
                }
            }

            // Phase 2: Stop the primary scope target (without ever blindly killing unselected
            // subagents or `Anchor` tasks).
            match selection.scope {
                StopScope::Program {
                    conversation,
                    program,
                } => {
                    let owns = tx
                        .existing_doc::<Live>(conversation)
                        .await?
                        .is_some_and(|live| live.programs.iter().any(|p| p.task == program));
                    if owns {
                        result.stopped_primary = tx.abort_task(program).await?;
                    }
                }
                StopScope::Turn { conversation } => {
                    let had_work =
                        tx.existing_doc::<Live>(conversation)
                            .await?
                            .is_some_and(|live| {
                                live.run.is_some()
                                    || live
                                        .programs
                                        .iter()
                                        .any(|p| p.state == ProgramState::Foreground)
                            })
                            || tx
                                .existing_doc::<Inbox>(conversation)
                                .await?
                                .is_some_and(|inbox| !inbox.items.is_empty())
                            || tx
                                .existing_doc::<CarriersDoc>(conversation)
                                .await?
                                .is_some_and(|doc| !doc.pending.is_empty());
                    let stop_count = agents::record_stop(tx, conversation).await?;
                    let aborted_fg = abort_foreground_in_tx(tx, conversation).await?;
                    let aborted_conv = tx.abort_conversation(conversation, false);
                    let withdrawn = runs::extract_non_notices(tx, conversation).await?;
                    for item in &withdrawn {
                        tx.settle_submission(item.id, runs::unanswered("aborted", None))
                            .await?;
                    }
                    agents::cancel_pending_carriers(
                        tx,
                        root,
                        conversation,
                        None,
                        "aborted",
                        stop_count,
                    )
                    .await?;
                    result.stopped_primary = had_work
                        || !aborted_fg.is_empty()
                        || !aborted_conv.is_empty()
                        || !withdrawn.is_empty();
                    if !withdrawn.is_empty() {
                        result.withdrawn.insert(conversation, withdrawn);
                    }
                }
                StopScope::Family { root } => {
                    let (stopped, withdrawn) =
                        stop_conversation_all_work_in_tx(tx, root, root, &BTreeSet::new()).await?;
                    result.stopped_primary = stopped;
                    if !withdrawn.is_empty() {
                        result.withdrawn.insert(root, withdrawn);
                    }
                }
            }

            // Phase 3: Stop each validated agent operation.
            let is_family = matches!(selection.scope, StopScope::Family { .. });
            for item in validated {
                match item {
                    ValidatedAgentStop::ActiveTurn {
                        conversation,
                        preview,
                        ..
                    } => {
                        let quiet_carriers = carriers_from_stopped_origins(
                            tx,
                            &preview.carriers,
                            &stopped_programs,
                            &stopped_runs,
                        )
                        .await?;
                        if is_family {
                            let (_, withdrawn) = stop_conversation_all_work_in_tx(
                                tx,
                                root,
                                conversation,
                                &quiet_carriers,
                            )
                            .await?;
                            if !withdrawn.is_empty() {
                                result.withdrawn.insert(conversation, withdrawn);
                            }
                        } else {
                            stop_agent_active_turn_in_tx(tx, root, conversation, &quiet_carriers)
                                .await?;
                        }
                        result.stopped_agents.push(conversation);
                    }
                    ValidatedAgentStop::PendingRequests {
                        conversation,
                        submissions,
                        carriers,
                        preview,
                    } => {
                        let quiet_carriers = carriers_from_stopped_origins(
                            tx,
                            &preview.carriers,
                            &stopped_programs,
                            &stopped_runs,
                        )
                        .await?;
                        if is_family {
                            let (_, withdrawn) = stop_conversation_all_work_in_tx(
                                tx,
                                root,
                                conversation,
                                &quiet_carriers,
                            )
                            .await?;
                            if !withdrawn.is_empty() {
                                result.withdrawn.insert(conversation, withdrawn);
                            }
                        } else {
                            stop_agent_pending_in_tx(
                                tx,
                                root,
                                conversation,
                                &submissions,
                                &carriers,
                                &quiet_carriers,
                            )
                            .await?;
                        }
                        result.stopped_agents.push(conversation);
                    }
                }
            }

            Ok(result)
}

/// Stops all work belonging directly to `conversation` (its active turn, foreground and background
/// programs, background shell tasks, queued non-notice inbox items, and pre-queue carriers) WITHOUT
/// aborting `Anchor` tasks or other conversations.
async fn stop_conversation_all_work_in_tx(
    tx: &mut Tx<'_>,
    root: ConversationId,
    conversation: ConversationId,
    quiet_carriers: &BTreeSet<TaskId>,
) -> Result<(bool, Vec<Queued>), SessionError> {
    let stop_count = agents::record_stop(tx, conversation).await?;
    agents::quiet_specific_carriers(tx, quiet_carriers).await?;
    let mut stopped_any = false;
    let (progs, bgs): (Vec<TaskId>, Vec<TaskId>) = tx
        .existing_doc::<Live>(conversation)
        .await?
        .map(|live| {
            (
                live.programs.iter().map(|p| p.task).collect(),
                live.background.iter().map(|b| b.task).collect(),
            )
        })
        .unwrap_or_default();
    for task in progs {
        stopped_any |= tx.abort_task(task).await?;
    }
    for task in bgs {
        stopped_any |= tx.abort_task(task).await?;
    }
    stopped_any |= !tx.abort_conversation(conversation, false).is_empty();
    let withdrawn = runs::extract_non_notices(tx, conversation).await?;
    for item in &withdrawn {
        tx.settle_submission(item.id, runs::unanswered("aborted", None))
            .await?;
    }
    stopped_any |= !withdrawn.is_empty();
    let pending: BTreeSet<TaskId> = tx
        .existing_doc::<CarriersDoc>(conversation)
        .await?
        .map(|doc| doc.pending.iter().map(|p| p.task).collect())
        .unwrap_or_default();
    if !pending.is_empty() {
        agents::cancel_specific_pending_carriers(
            tx,
            root,
            conversation,
            &pending,
            quiet_carriers,
            "aborted",
            stop_count,
        )
        .await?;
        stopped_any = true;
    }
    Ok((stopped_any, withdrawn))
}

/// Filters `carriers` down to only those whose originating program or run is actually being
/// stopped, so unstopped senders are never silenced and their queued requests are not withdrawn.
async fn carriers_from_stopped_origins(
    tx: &Tx<'_>,
    carriers: &[TaskId],
    stopped_programs: &BTreeSet<TaskId>,
    stopped_runs: &BTreeSet<(ConversationId, TaskId)>,
) -> Result<BTreeSet<TaskId>, SessionError> {
    let mut matched = BTreeSet::new();
    for &carrier_id in carriers {
        if let Some(input) = carrier_input(tx, carrier_id).await?
            && carrier_matches_origin(&input, stopped_programs, stopped_runs)
        {
            matched.insert(carrier_id);
        }
    }
    Ok(matched)
}

/// Stops an agent's active turn and foreground program hosts, quieting/withdrawing ONLY carriers
/// belonging to actually-stopped origins (`stopped_scope_carriers`) and preserving personal
/// follow-ups and unrelated/unstopped senders' queued work in `Inbox` (never archiving).
async fn stop_agent_active_turn_in_tx(
    tx: &mut Tx<'_>,
    root: ConversationId,
    target: ConversationId,
    stopped_scope_carriers: &BTreeSet<TaskId>,
) -> Result<(), SessionError> {
    let stop_count = agents::record_stop(tx, target).await?;
    // Quiet only carriers whose sender/program is also being stopped, so unstopped senders
    // (including skipped intermediate agents or unrelated siblings on a shared turn) still hear
    // of the stop.
    agents::quiet_specific_carriers(tx, stopped_scope_carriers).await?;
    abort_foreground_in_tx(tx, target).await?;
    tx.abort_conversation(target, false);

    // Withdraw ONLY queued submissions belonging to `stopped_scope_carriers`; keep personal
    // follow-ups and unstopped senders' queued work in `Inbox` so they run next after
    // `Generation::abort`.
    let scope_subs = queued_submissions_for_carriers(tx, target, stopped_scope_carriers).await?;
    if !scope_subs.is_empty() {
        let inbox = tx.doc(target, Inbox::default).await?;
        let removed: Vec<_> = inbox
            .items
            .extract_if(.., |item| scope_subs.contains(&item.id))
            .collect();
        for item in removed {
            tx.settle_submission(item.id, runs::unanswered("aborted", None))
                .await?;
        }
    }

    // Cancel ONLY pre-queue carriers belonging to `stopped_scope_carriers`.
    agents::cancel_specific_pending_carriers(
        tx,
        root,
        target,
        stopped_scope_carriers,
        stopped_scope_carriers,
        "aborted",
        stop_count,
    )
    .await?;
    Ok(())
}

/// Withdraws only specific queued submissions and cancels specific pre-queue carriers on `target`
/// without interrupting or mutating `StopsDoc` for any active unrelated turn.
async fn stop_agent_pending_in_tx(
    tx: &mut Tx<'_>,
    root: ConversationId,
    target: ConversationId,
    submissions: &BTreeSet<SubmissionId>,
    carriers: &BTreeSet<TaskId>,
    quiet_carriers: &BTreeSet<TaskId>,
) -> Result<(), SessionError> {
    let stop_count = agents::stop_count_of(tx, target).await?;
    agents::quiet_specific_carriers(tx, quiet_carriers).await?;
    if !submissions.is_empty() {
        let inbox = tx.doc(target, Inbox::default).await?;
        let removed: Vec<_> = inbox
            .items
            .extract_if(.., |item| submissions.contains(&item.id))
            .collect();
        for item in removed {
            if let Some(carrier) = submission_carrier_task(tx, item.id).await?
                && quiet_carriers.contains(&carrier)
            {
                let mut one = BTreeSet::new();
                one.insert(carrier);
                agents::quiet_specific_carriers(tx, &one).await?;
            }
            tx.settle_submission(item.id, runs::unanswered("aborted", None))
                .await?;
        }
    }
    if !carriers.is_empty() {
        agents::cancel_specific_pending_carriers(
            tx,
            root,
            target,
            carriers,
            quiet_carriers,
            "aborted",
            stop_count,
        )
        .await?;
    }
    Ok(())
}

async fn scope_root(tx: &Tx<'_>, scope: StopScope) -> Result<ConversationId, SessionError> {
    match scope {
        StopScope::Program { conversation, .. } | StopScope::Turn { conversation } => {
            agents::root_of_tx(tx, conversation).await
        }
        StopScope::Family { root } => Ok(root),
    }
}

async fn program_is_live(tx: &Tx<'_>, task_id: TaskId) -> Result<bool, SessionError> {
    Ok(tx
        .task(task_id)
        .await?
        .is_some_and(|t| !is_terminal(&t) && !t.abort_requested))
}

/// Computes a fresh `StopPreview` inside `tx`.
async fn preview_stop_in_tx(
    tx: &mut Tx<'_>,
    scope: StopScope,
) -> Result<StopPreview, SessionError> {
    let root = scope_root(tx, scope).await?;
    let registry = tx
        .existing_doc::<Registry>(root)
        .await?
        .cloned()
        .unwrap_or_default();

    let mut programs = Vec::new();
    let mut visited_programs: BTreeSet<TaskId> = BTreeSet::new();
    let mut visited_runs: BTreeSet<(ConversationId, TaskId)> = BTreeSet::new();

    // Seed sets for recursive walk of active originating requests.
    let mut queue_programs: Vec<TaskId> = Vec::new();
    let mut queue_runs: Vec<(ConversationId, TaskId)> = Vec::new();

    match scope {
        StopScope::Program {
            conversation,
            program,
        } => {
            if let Some(live) = tx.existing_doc::<Live>(conversation).await?.cloned()
                && let Some(entry) = live.programs.iter().find(|p| p.task == program)
                && program_is_live(tx, entry.task).await?
            {
                programs.push(program_preview(conversation, entry));
                visited_programs.insert(program);
                queue_programs.push(program);
            }
        }
        StopScope::Turn { conversation } => {
            if let Some(live) = tx.existing_doc::<Live>(conversation).await?.cloned() {
                if let Some(run) = &live.run {
                    let origin = run.origin.unwrap_or(run.task);
                    visited_runs.insert((conversation, origin));
                    queue_runs.push((conversation, origin));
                }
                for entry in &live.programs {
                    if entry.state == ProgramState::Foreground
                        && program_is_live(tx, entry.task).await?
                    {
                        programs.push(program_preview(conversation, entry));
                        if visited_programs.insert(entry.task) {
                            queue_programs.push(entry.task);
                        }
                    }
                }
            }
        }
        StopScope::Family { root } => {
            let mut convs = vec![root];
            convs.extend(registry.agents.keys().copied());
            let mut agents_out = Vec::new();
            for conv in convs {
                let live = tx
                    .existing_doc::<Live>(conv)
                    .await?
                    .cloned()
                    .unwrap_or_default();
                let mut conv_programs = Vec::new();
                for entry in &live.programs {
                    if program_is_live(tx, entry.task).await? {
                        let preview = program_preview(conv, entry);
                        conv_programs.push(preview.clone());
                        programs.push(preview);
                    }
                }
                if conv != root
                    && let Some(rec) = registry.agents.get(&conv)
                {
                    let mut all_carriers = BTreeSet::new();
                    let pending_carriers: Vec<TaskId> = tx
                        .existing_doc::<CarriersDoc>(conv)
                        .await?
                        .map(|doc| doc.pending.iter().map(|p| p.task).collect())
                        .unwrap_or_default();
                    all_carriers.extend(pending_carriers.iter().copied());

                    let inbox_items = tx
                        .existing_doc::<Inbox>(conv)
                        .await?
                        .map(|inbox| inbox.items.clone())
                        .unwrap_or_default();
                    let mut queued_subs = Vec::new();
                    for item in &inbox_items {
                        queued_subs.push(item.id);
                        if let Some(c) = submission_carrier_task(tx, item.id).await? {
                            all_carriers.insert(c);
                        }
                    }

                    if let Some(run) = &live.run {
                        for &sub_id in &run.inputs {
                            if let Some(c) = submission_carrier_task(tx, sub_id).await? {
                                all_carriers.insert(c);
                            }
                        }
                        let run_origin = run.origin.unwrap_or(run.task);
                        agents_out.push(StopAgentPreview {
                            conversation: conv,
                            name: rec.name.clone(),
                            operation: StopOperation::ActiveTurn { run_origin },
                            carriers: all_carriers.into_iter().collect(),
                            other_senders: Vec::new(),
                        });
                    } else if !queued_subs.is_empty()
                        || !pending_carriers.is_empty()
                        || !conv_programs.is_empty()
                    {
                        agents_out.push(StopAgentPreview {
                            conversation: conv,
                            name: rec.name.clone(),
                            operation: StopOperation::PendingRequests {
                                submissions: queued_subs,
                                carriers: pending_carriers,
                            },
                            carriers: all_carriers.into_iter().collect(),
                            other_senders: Vec::new(),
                        });
                    }
                }
            }
            return Ok(StopPreview {
                scope,
                programs,
                agents: agents_out,
            });
        }
    }

    // Collect every active agent operation reachable via active originating Carrier requests.
    #[derive(Default)]
    struct AgentHits {
        active_run_origin: Option<TaskId>,
        active_carriers: BTreeSet<TaskId>,
        queued_subs: BTreeSet<SubmissionId>,
        pending_carriers: BTreeSet<TaskId>,
    }

    let mut hits: BTreeMap<ConversationId, AgentHits> = BTreeMap::new();
    let excluded_self = match scope {
        StopScope::Turn { conversation } => Some(conversation),
        _ => None,
    };
    let all_agents: Vec<ConversationId> = registry
        .agents
        .keys()
        .copied()
        .filter(|id| Some(*id) != excluded_self)
        .collect();

    loop {
        if queue_programs.is_empty() && queue_runs.is_empty() {
            break;
        }
        let step_programs: BTreeSet<TaskId> = queue_programs.drain(..).collect();
        let step_runs: BTreeSet<(ConversationId, TaskId)> = queue_runs.drain(..).collect();

        for &agent_id in &all_agents {
            // 1. Check active run inputs on `agent_id`.
            let live = tx.existing_doc::<Live>(agent_id).await?.cloned();
            if let Some(live) = &live
                && let Some(run) = &live.run
            {
                let mut matched_here = Vec::new();
                for &sub_id in &run.inputs {
                    if let Some((carrier_id, input)) = submission_carrier_input(tx, sub_id).await?
                        && carrier_matches_origin(&input, &step_programs, &step_runs)
                    {
                        matched_here.push(carrier_id);
                    }
                }
                if !matched_here.is_empty() {
                    let run_origin = run.origin.unwrap_or(run.task);
                    let entry = hits.entry(agent_id).or_default();
                    entry.active_run_origin = Some(run_origin);
                    entry.active_carriers.extend(matched_here);
                    if visited_runs.insert((agent_id, run_origin)) {
                        queue_runs.push((agent_id, run_origin));
                    }
                    // Foreground programs owned by this matched active turn are part of its
                    // recursive originating requests and previewed alongside it.
                    for prog in &live.programs {
                        if prog.state == ProgramState::Foreground
                            && program_is_live(tx, prog.task).await?
                            && visited_programs.insert(prog.task)
                        {
                            programs.push(program_preview(agent_id, prog));
                            queue_programs.push(prog.task);
                        }
                    }
                }
            }

            // 2. Check queued submissions in `Inbox(agent_id)`.
            if let Some(inbox) = tx.existing_doc::<Inbox>(agent_id).await?.cloned() {
                for item in &inbox.items {
                    if let Some((carrier_id, input)) = submission_carrier_input(tx, item.id).await?
                        && carrier_matches_origin(&input, &step_programs, &step_runs)
                    {
                        let entry = hits.entry(agent_id).or_default();
                        entry.queued_subs.insert(item.id);
                        entry.active_carriers.insert(carrier_id);
                    }
                }
            }

            // 3. Check pre-queue carriers in `CarriersDoc(agent_id)`.
            if let Some(doc) = tx.existing_doc::<CarriersDoc>(agent_id).await?.cloned() {
                for pending in &doc.pending {
                    if let Some(input) = carrier_input(tx, pending.task).await?
                        && carrier_matches_origin(&input, &step_programs, &step_runs)
                    {
                        let entry = hits.entry(agent_id).or_default();
                        entry.pending_carriers.insert(pending.task);
                        entry.active_carriers.insert(pending.task);
                    }
                }
            }
        }
    }

    // Build final `StopAgentPreview` list, naming additional senders on shared active turns.
    let mut agents_out = Vec::new();
    for (agent_id, hit) in hits {
        let name = registry
            .agents
            .get(&agent_id)
            .map(|rec| rec.name.clone())
            .unwrap_or_else(|| agent_id.0.to_string());
        if let Some(run_origin) = hit.active_run_origin {
            let other_senders =
                additional_senders_on_run(tx, &registry, root, agent_id, &hit.active_carriers)
                    .await?;
            agents_out.push(StopAgentPreview {
                conversation: agent_id,
                name,
                operation: StopOperation::ActiveTurn { run_origin },
                carriers: hit.active_carriers.into_iter().collect(),
                other_senders,
            });
        } else if !hit.queued_subs.is_empty() || !hit.pending_carriers.is_empty() {
            agents_out.push(StopAgentPreview {
                conversation: agent_id,
                name,
                operation: StopOperation::PendingRequests {
                    submissions: hit.queued_subs.into_iter().collect(),
                    carriers: hit.pending_carriers.into_iter().collect(),
                },
                carriers: hit.active_carriers.into_iter().collect(),
                other_senders: Vec::new(),
            });
        }
    }

    Ok(StopPreview {
        scope,
        programs,
        agents: agents_out,
    })
}

fn program_preview(conversation: ConversationId, entry: &LiveProgram) -> StopProgramPreview {
    StopProgramPreview {
        conversation,
        task: entry.task,
        call: entry.call.clone(),
        name: entry.name.clone(),
        description: entry.description.clone(),
        state: entry.state,
    }
}

fn carrier_matches_origin(
    input: &CarrierInput,
    programs: &BTreeSet<TaskId>,
    runs: &BTreeSet<(ConversationId, TaskId)>,
) -> bool {
    if let Some(prog) = input.origin_program
        && programs.contains(&prog)
    {
        return true;
    }
    if let Some(origin_run) = input.origin_run
        && runs.contains(&(input.from, origin_run))
    {
        return true;
    }
    false
}

async fn additional_senders_on_run(
    tx: &mut Tx<'_>,
    registry: &Registry,
    root: ConversationId,
    agent_id: ConversationId,
    scope_carriers: &BTreeSet<TaskId>,
) -> Result<Vec<StopSender>, SessionError> {
    let Some(live) = tx.existing_doc::<Live>(agent_id).await?.cloned() else {
        return Ok(Vec::new());
    };
    let Some(run) = live.run else {
        return Ok(Vec::new());
    };
    let mut senders = BTreeSet::new();
    for sub_id in run.inputs {
        let Some(sub) = tx.submission(sub_id).await? else {
            continue;
        };
        if let Some(notify) = sub.notify {
            if scope_carriers.contains(&notify.task_id) {
                continue;
            }
            if let Some(input) = carrier_input(tx, notify.task_id).await? {
                let name = if input.from == root {
                    "main".to_owned()
                } else {
                    registry
                        .agents
                        .get(&input.from)
                        .map(|r| r.name.clone())
                        .unwrap_or_else(|| input.from_name.clone())
                };
                senders.insert(StopSender::Agent {
                    conversation: input.from,
                    name,
                });
            }
        } else {
            // Check the placed entry to tell a person's message from a one-way agent message or
            // background notice.
            let sender = match placed_entry_sender(tx, &sub, registry, root).await? {
                Some(sender) => sender,
                None => continue,
            };
            senders.insert(sender);
        }
    }
    Ok(senders.into_iter().collect())
}

async fn placed_entry_sender(
    tx: &Tx<'_>,
    sub: &attnx_kernel::SubmissionRecord,
    registry: &Registry,
    root: ConversationId,
) -> Result<Option<StopSender>, SessionError> {
    let entry_id = match &sub.progress {
        attnx_kernel::SubmissionProgress::Input(attnx_kernel::InputProgress::Placed { entry })
        | attnx_kernel::SubmissionProgress::Input(attnx_kernel::InputProgress::Done {
            entry,
            ..
        }) => Some(*entry),
        _ => None,
    };
    let Some(entry_id) = entry_id else {
        return Ok(Some(StopSender::User));
    };
    let Some(entry) = tx.entry(entry_id).await? else {
        return Ok(Some(StopSender::User));
    };
    match Note::of(&entry) {
        Some(Note::Input { .. }) => Ok(Some(StopSender::User)),
        Some(Note::AgentMessage {
            from,
            from_name,
            report: false,
        }) => {
            let name = if from == root {
                "main".to_owned()
            } else {
                registry
                    .agents
                    .get(&from)
                    .map(|r| r.name.clone())
                    .unwrap_or(from_name)
            };
            Ok(Some(StopSender::Agent {
                conversation: from,
                name,
            }))
        }
        Some(Note::Background { .. }) | Some(Note::AgentMessage { report: true, .. }) => Ok(None),
        _ => Ok(Some(StopSender::User)),
    }
}

async fn queued_submissions_for_carriers(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    carriers: &BTreeSet<TaskId>,
) -> Result<BTreeSet<SubmissionId>, SessionError> {
    let mut matched = BTreeSet::new();
    let Some(inbox) = tx.existing_doc::<Inbox>(conversation).await?.cloned() else {
        return Ok(matched);
    };
    for item in inbox.items {
        if let Some(carrier) = submission_carrier_task(tx, item.id).await?
            && carriers.contains(&carrier)
        {
            matched.insert(item.id);
        }
    }
    Ok(matched)
}

async fn submission_carrier_task(
    tx: &Tx<'_>,
    sub_id: SubmissionId,
) -> Result<Option<TaskId>, SessionError> {
    let Some(notify) = tx.submission(sub_id).await?.and_then(|s| s.notify) else {
        return Ok(None);
    };
    let Some(task) = tx.task(notify.task_id).await? else {
        return Ok(None);
    };
    if task.kind == Carrier::KIND {
        Ok(Some(notify.task_id))
    } else {
        Ok(None)
    }
}

async fn carrier_input(tx: &Tx<'_>, task_id: TaskId) -> Result<Option<CarrierInput>, SessionError> {
    let Some(task) = tx.task(task_id).await? else {
        return Ok(None);
    };
    if task.kind != Carrier::KIND {
        return Ok(None);
    }
    Ok(serde_json::from_value::<CarrierInput>(task.input.clone()).ok())
}

async fn submission_carrier_input(
    tx: &Tx<'_>,
    sub_id: SubmissionId,
) -> Result<Option<(TaskId, CarrierInput)>, SessionError> {
    let Some(task_id) = submission_carrier_task(tx, sub_id).await? else {
        return Ok(None);
    };
    Ok(carrier_input(tx, task_id)
        .await?
        .map(|input| (task_id, input)))
}

fn is_terminal(task: &TaskRecord) -> bool {
    matches!(task.state, TaskState::Terminal { .. })
}
