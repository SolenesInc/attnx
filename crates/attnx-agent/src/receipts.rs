//! Atomic command execution with durable receipts for protocol-2 work operations.
//!
//! Each mutating command persists its effect and its `WorkReceipt` in the exact same kernel
//! transaction, keyed by `(subject_key, request)` on the root conversation. Retries return the
//! original receipt without repeating the effect; conflicting reuse of a request ID fails without
//! overwriting the stored receipt.

use std::collections::BTreeMap;

use attnx_kernel::delta::Op;
use attnx_kernel::{
    ContinueProgress, ConversationId, Delivery, Document, History, LatestFork, NewSubmission,
    Place, Session, SessionError, SubmissionId, SubmissionProgress, TaskId, Tx,
};
use attnx_telemetry::Event;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::agent::{Compact, Input};
use crate::agents::{self, AgentBindingState, BindDecision, Registry};
use crate::documents::{Ask, Decision, Inbox, Live, ModelRef, Queued, Settings, SlotStatus};
use crate::host::Host;
use crate::program::{self, MoveOutcome, StopSelection};
use crate::runs;

const CHANGES: usize = 60;

/// Durable receipt persisted atomically alongside a protocol-2 command's effect.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkReceipt {
    pub accepted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
}

impl WorkReceipt {
    pub fn accepted(value: Option<Value>) -> Self {
        Self {
            accepted: true,
            reason: None,
            value,
        }
    }

    pub fn rejected(reason: impl Into<String>) -> Self {
        Self {
            accepted: false,
            reason: Some(reason.into()),
            value: None,
        }
    }

    pub fn rejected_with(reason: impl Into<String>, value: Option<Value>) -> Self {
        Self {
            accepted: false,
            reason: Some(reason.into()),
            value,
        }
    }
}

/// Side effects reported to the caller after an atomic `WorkAction` commits.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkOutcome {
    pub replayed: bool,
    /// Conversation that started a new run as a result of this command.
    pub started_run: Option<ConversationId>,
    /// User/compact request IDs settled as withdrawn or aborted per conversation.
    pub submission_updates: Vec<(ConversationId, String)>,
}

/// Expected live state of one subject checked atomically before `WorkAction::StopGroup` mutates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExpectedStopTarget {
    /// Expects `conversation`'s current active run origin to match `run` (`None` requires idle).
    Conversation {
        conversation: ConversationId,
        run: Option<TaskId>,
    },
    /// Expects `program` to be live under `conversation` (and if `run` is `Some`, match `program`).
    Program {
        conversation: ConversationId,
        program: TaskId,
        run: Option<TaskId>,
    },
}

/// Wire-clean camelCase representation of a withdrawn user/compact submission in `StopGroup`.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct WireWithdrawn {
    id: SubmissionId,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
    #[serde(flatten)]
    ask: WireWithdrawnAsk,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
enum WireWithdrawnAsk {
    Answer {
        mode: crate::documents::Mode,
        content: Vec<attnx_models::Part>,
    },
    Compact {
        #[serde(skip_serializing_if = "Option::is_none")]
        instructions: Option<String>,
    },
}

fn wire_withdrawn(item: &Queued) -> Option<WireWithdrawn> {
    let ask = match &item.ask {
        Ask::Answer { mode, content } => WireWithdrawnAsk::Answer {
            mode: *mode,
            content: content.clone(),
        },
        Ask::Compact { instructions } => WireWithdrawnAsk::Compact {
            instructions: instructions.clone(),
        },
        Ask::Agent { .. } | Ask::Hear { .. } => return None,
    };
    Some(WireWithdrawn {
        id: item.id,
        request_id: item.request_id.clone(),
        ask,
    })
}

/// Wire-clean numeric-ID summary returned by `Archive` and `Restore` receipts.
fn wire_agent_receipt(agent: ConversationId, summary: &crate::agents::AgentSummary) -> Value {
    let parent: u64 = summary.parent.parse().unwrap_or(0);
    json!({
        "agent": agent,
        "parent": parent,
        "name": summary.name,
        "archived": summary.archived,
        "state": summary.state,
    })
}

/// One mutating protocol-2 command executed atomically with receipt persistence.
#[derive(Clone, Debug)]
pub enum WorkAction {
    Bind {
        agent: ConversationId,
        request: String,
        decision: BindDecision,
    },
    Submit {
        conversation: ConversationId,
        input: Input,
    },
    Compact {
        conversation: ConversationId,
        wanted: Compact,
    },
    Withdraw {
        conversation: ConversationId,
        original_request: String,
    },
    Configure {
        conversation: ConversationId,
        cwd: Option<String>,
        model: Option<ModelRef>,
        effort: Option<String>,
        instructions: Option<String>,
        free_tools: Option<Vec<String>>,
    },
    Continue {
        conversation: ConversationId,
    },
    Decide {
        conversation: ConversationId,
        program: Option<TaskId>,
        call: String,
        task: TaskId,
        decision: Decision,
    },
    StopConversation {
        conversation: ConversationId,
        expected_run: Option<TaskId>,
    },
    StopProgram {
        conversation: ConversationId,
        program: TaskId,
        expected_run: Option<TaskId>,
    },
    MoveProgram {
        conversation: ConversationId,
        program: TaskId,
    },
    ArchiveAgent {
        target: ConversationId,
    },
    RestoreAgent {
        target: ConversationId,
        name: Option<String>,
    },
    StopGroup {
        selection: StopSelection,
        expected: Vec<ExpectedStopTarget>,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReceiptsDoc {
    #[serde(default)]
    entries: BTreeMap<String, StoredReceipt>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredReceipt {
    fingerprint: String,
    receipt: WorkReceipt,
}

impl Document for ReceiptsDoc {
    const KIND: &'static str = "receipts";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], changes_since_whole: usize) -> bool {
        changes_since_whole >= CHANGES
    }
}

/// Executes `action` atomically inside one commit alongside its durable receipt keyed by `key`
/// under `root`.
pub(crate) async fn execute(
    session: &Session,
    host: &Host,
    root: ConversationId,
    key: String,
    fingerprint: String,
    action: WorkAction,
) -> Result<(WorkReceipt, WorkOutcome), SessionError> {
    let mut outcome = WorkOutcome::default();
    let receipt = session
        .commit(async |tx| {
            if let Some(doc) = tx.existing_doc::<ReceiptsDoc>(root).await?
                && let Some(existing) = doc.entries.get(&key)
            {
                if existing.fingerprint == fingerprint {
                    outcome.replayed = true;
                    return Ok::<_, SessionError>(existing.receipt.clone());
                }
                return Ok(WorkReceipt::rejected(
                    "This request ID was already used for a different command. Send a new request ID.",
                ));
            }
            let receipt = run_action(tx, host, root, action, &mut outcome).await?;
            let doc = tx.doc(root, ReceiptsDoc::default).await?;
            doc.entries.insert(
                key.clone(),
                StoredReceipt {
                    fingerprint: fingerprint.clone(),
                    receipt: receipt.clone(),
                },
            );
            Ok(receipt)
        })
        .await?;
    if let Some(conversation) = outcome.started_run {
        host.telemetry.emit(|| Event::RunStarted { conversation });
    }
    Ok((receipt, outcome))
}

async fn ensure_agent_writable(
    tx: &mut Tx<'_>,
    root: ConversationId,
    conversation: ConversationId,
) -> Result<Result<(), WorkReceipt>, SessionError> {
    if conversation == root {
        return Ok(Ok(()));
    }
    let Some(reg) = tx.existing_doc::<Registry>(root).await? else {
        return Ok(Err(WorkReceipt::rejected(format!(
            "Agent {conversation} does not belong to conversation {root}."
        ))));
    };
    let Some(rec) = reg.agents.get(&conversation) else {
        return Ok(Err(WorkReceipt::rejected(format!(
            "Agent {conversation} does not belong to conversation {root}."
        ))));
    };
    match &rec.binding {
        AgentBindingState::Pending { .. } => {
            return Ok(Err(WorkReceipt::rejected(format!(
                "Agent {conversation} is not ready yet (waiting to be bound). Try again once it starts."
            ))));
        }
        AgentBindingState::Refused { .. } => {
            return Ok(Err(WorkReceipt::rejected(format!(
                "Agent {conversation} never started because host binding was refused."
            ))));
        }
        AgentBindingState::Bound { .. } => {}
    }
    if rec.archived {
        return Ok(Err(WorkReceipt::rejected(format!(
            "Agent {conversation} is archived. Restore it before sending new work."
        ))));
    }
    Ok(Ok(()))
}

async fn run_action(
    tx: &mut Tx<'_>,
    host: &Host,
    root: ConversationId,
    action: WorkAction,
    outcome: &mut WorkOutcome,
) -> Result<WorkReceipt, SessionError> {
    match action {
        WorkAction::Bind {
            agent,
            request,
            decision,
        } => match agents::bind_agent_in_tx(tx, root, agent, &request, decision).await {
            Ok(_) => Ok(WorkReceipt::accepted(None)),
            Err(SessionError::Rejected(why)) => Ok(WorkReceipt::rejected(why)),
            Err(other) => Err(other),
        },
        WorkAction::Submit {
            conversation,
            input,
        } => {
            if let Err(rejected) = ensure_agent_writable(tx, root, conversation).await? {
                return Ok(rejected);
            }
            let Input {
                content,
                mode,
                request_id,
            } = input;
            if let Some(req) = &request_id
                && tx.submission_by_request(conversation, req).await?.is_some()
            {
                outcome.submission_updates.push((conversation, req.clone()));
                return Ok(WorkReceipt::accepted(None));
            }
            let (_, started) = runs::queue(
                tx,
                conversation,
                request_id.clone(),
                Ask::Answer { mode, content },
            )
            .await?;
            if started {
                outcome.started_run = Some(conversation);
            }
            if let Some(req) = request_id {
                outcome.submission_updates.push((conversation, req));
            }
            Ok(WorkReceipt::accepted(None))
        }
        WorkAction::Compact {
            conversation,
            wanted,
        } => {
            if let Err(rejected) = ensure_agent_writable(tx, root, conversation).await? {
                return Ok(rejected);
            }
            let Compact {
                instructions,
                request_id,
            } = wanted;
            if let Some(req) = &request_id
                && tx.submission_by_request(conversation, req).await?.is_some()
            {
                outcome.submission_updates.push((conversation, req.clone()));
                return Ok(WorkReceipt::accepted(None));
            }
            let (_, started) = runs::queue(
                tx,
                conversation,
                request_id.clone(),
                Ask::Compact { instructions },
            )
            .await?;
            if started {
                outcome.started_run = Some(conversation);
            }
            if let Some(req) = request_id {
                outcome.submission_updates.push((conversation, req));
            }
            Ok(WorkReceipt::accepted(None))
        }
        WorkAction::Withdraw {
            conversation,
            original_request,
        } => {
            let Some(submission) = tx
                .submission_by_request(conversation, &original_request)
                .await?
            else {
                return Ok(WorkReceipt::rejected(format!(
                    "Request {original_request:?} was not found in conversation {conversation}."
                )));
            };
            let withdrawn = withdraw_submission_in_tx(tx, conversation, submission.id).await?;
            outcome
                .submission_updates
                .push((conversation, original_request));
            Ok(WorkReceipt::accepted(Some(json!({
                "withdrawn": withdrawn.is_some(),
            }))))
        }
        WorkAction::Configure {
            conversation,
            cwd,
            model,
            effort,
            instructions,
            free_tools,
        } => {
            if let Err(rejected) = ensure_agent_writable(tx, root, conversation).await? {
                return Ok(rejected);
            }
            let now = tx.now();
            let first = host.models().into_iter().next().map(|offer| ModelRef {
                provider: offer.provider,
                model: offer.model.id,
            });
            let settings = tx.doc(conversation, Settings::default).await?;
            if settings.cache_key.is_empty() {
                settings.cache_key = format!("attnx-{now}-{conversation}");
            }
            settings.cwd = cwd;
            settings.model = model.or(first);
            settings.effort = effort;
            settings.instructions = instructions;
            settings.free_tools = free_tools;
            Ok(WorkReceipt::accepted(None))
        }
        WorkAction::Continue { conversation } => {
            if let Err(rejected) = ensure_agent_writable(tx, root, conversation).await? {
                return Ok(rejected);
            }
            if runs::is_busy(tx, conversation).await? {
                return Ok(WorkReceipt::rejected(format!(
                    "Conversation {conversation} is already running."
                )));
            }
            let submission = NewSubmission {
                conversation,
                request_id: None,
                notify: None,
                progress: SubmissionProgress::Continue(ContinueProgress::Placed),
            };
            let id = tx.create_submission(submission).await?;
            let placed = runs::place_messages(tx, conversation).await?;
            let first = placed.iter().map(|(_, entry)| *entry).min();
            let mut inputs: Vec<SubmissionId> = placed.into_iter().map(|(id, _)| id).collect();
            inputs.push(id);
            runs::start(tx, conversation, inputs, first).await?;
            outcome.started_run = Some(conversation);
            Ok(WorkReceipt::accepted(None))
        }
        WorkAction::Decide {
            conversation,
            program,
            call,
            task,
            decision,
        } => {
            let Some(live) = tx.existing_doc::<Live>(conversation).await? else {
                return Ok(WorkReceipt::rejected(format!(
                    "Tool call {call} is not waiting for approval on this target."
                )));
            };
            let matches_hold = match program {
                None => live.run.as_ref().is_some_and(|run| {
                    live.tools.iter().any(|slot| {
                        slot.task == task
                            && slot.status == SlotStatus::Asking
                            && format!("{}/{}", run.task, slot.call) == call
                    })
                }),
                Some(program_id) => live.programs.iter().any(|prog| {
                    prog.task == program_id
                        && ((prog.task == task
                            && prog.status == SlotStatus::Asking
                            && format!("{}/{}", prog.generation, prog.call) == call)
                            || prog.slots.iter().any(|slot| {
                                slot.task == task
                                    && slot.status == SlotStatus::Asking
                                    && format!("{}/{}", prog.generation, slot.call) == call
                            }))
                }),
            };
            if !matches_hold {
                return Ok(WorkReceipt::rejected(format!(
                    "Tool call {call} is not waiting for approval on this target."
                )));
            }
            let Some(task_rec) = tx.task(task).await? else {
                return Ok(WorkReceipt::rejected(format!(
                    "Tool call {call} was not found."
                )));
            };
            if task_rec.conversation_id != conversation {
                return Ok(WorkReceipt::rejected(format!(
                    "Tool call {call} belongs to a different conversation."
                )));
            }
            match tx.signal(task, Decision::KEY, &decision).await? {
                Delivery::Delivered => Ok(WorkReceipt::accepted(None)),
                _ => Ok(WorkReceipt::rejected(format!(
                    "Tool call {call} has already been decided."
                ))),
            }
        }
        WorkAction::StopConversation {
            conversation,
            expected_run,
        } => {
            if let Some(want) = expected_run {
                let current_run = tx
                    .existing_doc::<Live>(conversation)
                    .await?
                    .and_then(|live| live.run.as_ref())
                    .map(|run| run.origin.unwrap_or(run.task));
                if current_run != Some(want) {
                    return Ok(WorkReceipt::rejected(format!(
                        "Nothing was stopped because the active run on conversation {conversation} has already changed or ended."
                    )));
                }
            }
            let stop_count = agents::record_stop(tx, conversation).await?;
            program::abort_foreground_in_tx(tx, conversation).await?;
            tx.abort_conversation(conversation, false);
            let withdrawn = runs::extract_non_notices(tx, conversation).await?;
            let mut withdrawn_ids = Vec::new();
            for item in &withdrawn {
                tx.settle_submission(item.id, runs::unanswered("aborted", None))
                    .await?;
                if matches!(item.ask, Ask::Answer { .. } | Ask::Compact { .. })
                    && let Some(req) = &item.request_id
                {
                    withdrawn_ids.push(req.clone());
                    outcome.submission_updates.push((conversation, req.clone()));
                }
            }
            agents::cancel_pending_carriers(tx, root, conversation, None, "aborted", stop_count)
                .await?;
            Ok(WorkReceipt::accepted(Some(json!({
                "withdrawn": withdrawn_ids,
            }))))
        }
        WorkAction::StopProgram {
            conversation,
            program: program_id,
            expected_run,
        } => {
            if let Some(want) = expected_run
                && want != program_id
            {
                return Ok(WorkReceipt::rejected(format!(
                    "Nothing was stopped because program {program_id} does not match the expected run."
                )));
            }
            if program::stop_program_in_tx(tx, conversation, program_id).await? {
                Ok(WorkReceipt::accepted(None))
            } else {
                Ok(WorkReceipt::rejected(format!(
                    "Program {program_id} is not running."
                )))
            }
        }
        WorkAction::MoveProgram {
            conversation,
            program: program_id,
        } => match program::move_program_in_tx(tx, conversation, program_id).await? {
            MoveOutcome::Moved => Ok(WorkReceipt::accepted(Some(json!({"outcome": "moved"})))),
            MoveOutcome::AlreadyBackground => Ok(WorkReceipt::rejected_with(
                format!("Program {program_id} is already running in the background."),
                Some(json!({"outcome": "alreadyBackground"})),
            )),
            MoveOutcome::NotForeground => Ok(WorkReceipt::rejected_with(
                format!(
                    "Program {program_id} is not running in the foreground, so it cannot be moved to the background."
                ),
                Some(json!({"outcome": "notForeground"})),
            )),
        },
        WorkAction::ArchiveAgent { target } => {
            // Capture queued user request IDs before archive settles them so the client gets
            // Submission updates for any queued composer drafts.
            let queued_reqs: Vec<String> = tx
                .existing_doc::<Inbox>(target)
                .await?
                .map(|inbox| {
                    inbox
                        .items
                        .iter()
                        .filter_map(|item| match &item.ask {
                            Ask::Answer { .. } | Ask::Compact { .. } => item.request_id.clone(),
                            _ => None,
                        })
                        .collect()
                })
                .unwrap_or_default();
            match agents::archive_agent_in_tx(tx, host, root, target).await {
                Ok(summary) => {
                    for req in queued_reqs {
                        outcome.submission_updates.push((target, req));
                    }
                    Ok(WorkReceipt::accepted(Some(wire_agent_receipt(
                        target, &summary,
                    ))))
                }
                Err(SessionError::Rejected(why)) => Ok(WorkReceipt::rejected(why)),
                Err(other) => Err(other),
            }
        }
        WorkAction::RestoreAgent { target, name } => {
            match agents::restore_agent_in_tx(tx, host, root, target, name).await {
                Ok(summary) => Ok(WorkReceipt::accepted(Some(wire_agent_receipt(
                    target, &summary,
                )))),
                Err(SessionError::Rejected(why)) => Ok(WorkReceipt::rejected(why)),
                Err(other) => Err(other),
            }
        }
        WorkAction::StopGroup {
            selection,
            expected,
        } => {
            for target in &expected {
                let matches_target = match *target {
                    ExpectedStopTarget::Conversation { conversation, run } => {
                        let current = tx
                            .existing_doc::<Live>(conversation)
                            .await?
                            .and_then(|live| live.run.as_ref())
                            .map(|live_run| live_run.origin.unwrap_or(live_run.task));
                        current == run
                    }
                    ExpectedStopTarget::Program {
                        conversation,
                        program: program_id,
                        run,
                    } => {
                        let is_live = tx
                            .existing_doc::<Live>(conversation)
                            .await?
                            .is_some_and(|live| live.programs.iter().any(|p| p.task == program_id));
                        match run {
                            Some(want) => is_live && want == program_id,
                            None => !is_live,
                        }
                    }
                };
                if !matches_target {
                    return Ok(WorkReceipt::rejected(
                        "Nothing was stopped because the running work changed after the stop preview. Preview again before stopping.",
                    ));
                }
            }
            let result = program::stop_with_agents_in_tx(tx, selection).await?;
            let mut wire_map: BTreeMap<ConversationId, Vec<WireWithdrawn>> = BTreeMap::new();
            for (&conv_id, items) in &result.withdrawn {
                let mut conv_items = Vec::new();
                for item in items {
                    if let Some(projected) = wire_withdrawn(item) {
                        if let Some(req) = &projected.request_id {
                            outcome.submission_updates.push((conv_id, req.clone()));
                        }
                        conv_items.push(projected);
                    }
                }
                if !conv_items.is_empty() {
                    wire_map.insert(conv_id, conv_items);
                }
            }
            let mut value = json!({
                "stoppedPrimary": result.stopped_primary,
                "stoppedAgents": result.stopped_agents,
                "skipped": result.skipped,
            });
            if !wire_map.is_empty() {
                value["withdrawn"] = json!(wire_map);
            }
            Ok(WorkReceipt::accepted(Some(value)))
        }
    }
}

async fn withdraw_submission_in_tx(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    id: SubmissionId,
) -> Result<Option<Queued>, SessionError> {
    let Some(inbox) = tx.existing_doc::<Inbox>(conversation).await? else {
        return Ok(None);
    };
    let mut withdrawn: Vec<Queued> = inbox.items.extract_if(.., |item| item.id == id).collect();
    for item in &withdrawn {
        tx.settle_submission(item.id, runs::unanswered("withdrawn", None))
            .await?;
    }
    Ok(withdrawn.pop())
}
