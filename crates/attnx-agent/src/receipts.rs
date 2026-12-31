//! Atomic command execution with durable receipts for protocol-2 work operations.
//!
//! Each mutating command persists its effect and its `WorkReceipt` in the exact same kernel
//! transaction, keyed by `(subject_key, request)` on the root conversation. Retries return the
//! original receipt without repeating the effect; conflicting reuse of a request ID fails without
//! overwriting the stored receipt.

use std::collections::BTreeMap;

use attnx_kernel::delta::Op;
use attnx_kernel::{
    ContinueProgress, ConversationId, ConversationQuery, Delivery, Document, DocumentId,
    DocumentQuery, EntryId, History, LatestFork, NewSubmission, Place, Point, Scope, Session,
    SessionError, SubmissionId, SubmissionProgress, TaskId, Tx,
};
use attnx_telemetry::{Event, ToolCallEnd};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::agent::{Compact, Input};
use crate::agents::{self, AgentBindingState, BindDecision, MainActor, Registry};
use crate::context;
use crate::documents::{Ask, Decision, Inbox, Live, ModelRef, Note, Queued, Settings, SlotStatus};
use crate::host::Host;
use crate::program::{self, MoveOutcome, StopScope, StopSelection};
use crate::runs;

/// Setup fields applied atomically during [`Agent::create_root_with_receipt`].
#[derive(Clone, Debug, Default)]
pub struct CreateSetup {
    pub cwd: Option<String>,
    pub model: Option<ModelRef>,
    pub effort: Option<String>,
    pub instructions: Option<String>,
    pub free_tools: Option<Vec<String>>,
    pub extra_tools: Vec<String>,
}

/// Outcome of an atomic, idempotent [`Agent::create_root_with_receipt`] call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CreateOutcome {
    Created {
        conversation: ConversationId,
        replayed: bool,
    },
    Lost {
        conversation: ConversationId,
        after: Option<EntryId>,
        why: String,
    },
    Conflict(String),
}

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
        extra_tools: Vec<String>,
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

/// How long durable `ReceiptDoc`s are kept before `Agent::prune` deletes them (30 days, matching
/// attn's closed-chat retention window `kept_chat_logs`).
pub const RECEIPT_RETENTION_MS: u64 = 30 * 24 * 60 * 60 * 1000;

const RECEIPT_SCAN_PAGE: usize = 64;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReceiptDoc {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stored: Option<StoredReceipt>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredReceipt {
    fingerprint: String,
    receipt: WorkReceipt,
    #[serde(default)]
    stored_at: u64,
}

impl Document for ReceiptDoc {
    const KIND: &'static str = "receipt";
    const VERSION: u32 = 1;
    type Of = (ConversationId, String);

    fn place((root, key): (ConversationId, String)) -> Place {
        Place::conversation(root, History::Latest(LatestFork::Initial)).member(key)
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        true
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateReceiptDoc {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stored: Option<StoredCreateReceipt>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredCreateReceipt {
    fingerprint: String,
    conversation: ConversationId,
    #[serde(default)]
    stored_at: u64,
}

impl Document for CreateReceiptDoc {
    const KIND: &'static str = "create_receipt";
    const VERSION: u32 = 1;
    type Of = String;

    fn place(key: String) -> Place {
        Place::session().member(key)
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        true
    }
}

/// Creates or forks a root conversation atomically with its setup, optional durable actor, and
/// idempotent session-scoped receipt. Never calls `stop_others`.
pub(crate) async fn create_root(
    session: &Session,
    host: &Host,
    request: String,
    fingerprint: String,
    setup: CreateSetup,
    actor: Option<MainActor>,
    fork: Option<(ConversationId, EntryId)>,
) -> Result<CreateOutcome, SessionError> {
    let ended_bg = if let Some((from, at)) = fork {
        if session
            .read(move |records| records.conversation(from))
            .await?
            .is_some()
        {
            context::entries(session, from, Some(at))
                .await?
                .into_iter()
                .filter_map(|entry| match Note::of(&entry) {
                    Some(Note::Background { background, end }) => Some((background, end)),
                    _ => None,
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };

    session
        .commit(async |tx| {
            if let Some(doc) = tx.existing_doc::<CreateReceiptDoc>(request.clone()).await?
                && let Some(existing) = &doc.stored
            {
                if existing.fingerprint == fingerprint {
                    return Ok::<_, SessionError>(CreateOutcome::Created {
                        conversation: existing.conversation,
                        replayed: true,
                    });
                }
                return Ok(CreateOutcome::Conflict(
                    "This request ID was already used for a different create command. Send a new request ID."
                        .into(),
                ));
            }

            let conversation = match fork {
                Some((from, at)) => {
                    if tx.conversation(from).await?.is_none() {
                        return Ok(CreateOutcome::Lost {
                            conversation: from,
                            after: Some(at),
                            why: format!(
                                "Conversation {from} is not in this database. Start a new conversation instead."
                            ),
                        });
                    }
                    let visible = tx.read(|records| records.visible_entry(from, at)).await?;
                    if visible.is_none() {
                        return Ok(CreateOutcome::Lost {
                            conversation: from,
                            after: Some(at),
                            why: format!(
                                "Conversation {from} does not have position {at}. Fork from a position in this conversation, or start a new one."
                            ),
                        });
                    }
                    let live = tx.existing_doc::<Live>(from).await?;
                    let running = live.map(|live| live.background.clone()).unwrap_or_default();
                    let running = running.into_iter().map(|call| (call, ToolCallEnd::Aborted));
                    let queued_hear: Vec<_> = tx
                        .existing_doc::<Inbox>(from)
                        .await?
                        .map(|inbox| {
                            inbox
                                .items
                                .iter()
                                .filter_map(|item| match &item.ask {
                                    Ask::Hear {
                                        background, end, ..
                                    } => Some((background.clone(), *end)),
                                    _ => None,
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    let calls = ended_bg.into_iter().chain(queued_hear).chain(running);
                    let forked = tx.fork_conversation(from, at, None).await?;
                    for (call, end) in calls.filter(|(call, _)| call.id.0 < at.0) {
                        runs::tell_gone(tx, forked, call, end).await?;
                    }
                    forked
                }
                None => tx.create_conversation(None).await?,
            };

            let now = tx.now();
            let first = host.models().into_iter().next().map(|offer| ModelRef {
                provider: offer.provider,
                model: offer.model.id,
            });
            let settings = tx.doc(conversation, Settings::default).await?;
            if settings.cache_key.is_empty() {
                settings.cache_key = format!("attnx-{now}-{conversation}");
            }
            settings.cwd = setup.cwd;
            settings.model = setup.model.or(first);
            settings.effort = setup.effort;
            settings.instructions = setup.instructions;
            settings.free_tools = setup.free_tools;
            settings.extra_tools = setup.extra_tools;

            if let Some(actor) = actor {
                agents::set_main_actor_in_tx(tx, conversation, Some(actor)).await?;
            }

            let doc = tx.doc(request.clone(), CreateReceiptDoc::default).await?;
            doc.stored = Some(StoredCreateReceipt {
                fingerprint: fingerprint.clone(),
                conversation,
                stored_at: now,
            });

            Ok(CreateOutcome::Created {
                conversation,
                replayed: false,
            })
        })
        .await
}

/// Yields once to the host executor so sibling chats and streaming turns are not starved during
/// multi-page synchronous storage scans.
async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}

/// Finds current `ReceiptDoc` document IDs across all root conversations whose `stored_at` is at
/// least `max_age_ms` older than `session.now()`.
pub(crate) async fn aged_receipt_documents(
    session: &Session,
    max_age_ms: u64,
) -> Result<Vec<DocumentId>, SessionError> {
    let now = session.now();
    let mut aged = Vec::new();
    let mut conv_cursor = None;
    loop {
        let conv_page = session
            .read(move |records| {
                records.scan_conversations(
                    ConversationQuery::default(),
                    RECEIPT_SCAN_PAGE,
                    conv_cursor,
                )
            })
            .await?;
        for conv in conv_page.items {
            if conv.owner.is_some() {
                continue;
            }
            let mut doc_cursor = None;
            loop {
                let query = DocumentQuery {
                    scope: Scope::Conversation {
                        conversation_id: conv.id,
                    },
                    at: Point::Current,
                    kind: Some(ReceiptDoc::KIND.into()),
                };
                let doc_page = session
                    .read(move |records| {
                        records.scan_documents(query, RECEIPT_SCAN_PAGE, doc_cursor)
                    })
                    .await?;
                for doc in doc_page.items {
                    let doc_id = doc.document.id;
                    let stored = session
                        .read(move |records| records.document(doc_id, Point::Current))
                        .await?;
                    let is_aged = match stored
                        .and_then(|s| serde_json::from_value::<ReceiptDoc>(s.value).ok())
                        .and_then(|r| r.stored)
                    {
                        Some(receipt) => now.saturating_sub(receipt.stored_at) >= max_age_ms,
                        None => true,
                    };
                    if is_aged {
                        aged.push(doc_id);
                    }
                }
                doc_cursor = doc_page.next;
                yield_once().await;
                if doc_cursor.is_none() {
                    break;
                }
            }
        }
        conv_cursor = conv_page.next;
        if conv_cursor.is_none() {
            break;
        }
        yield_once().await;
    }

    // Also prune aged session-scoped `CreateReceiptDoc`s.
    let mut create_cursor = None;
    loop {
        let query = DocumentQuery {
            scope: Scope::Session,
            at: Point::Current,
            kind: Some(CreateReceiptDoc::KIND.into()),
        };
        let doc_page = session
            .read(move |records| records.scan_documents(query, RECEIPT_SCAN_PAGE, create_cursor))
            .await?;
        for doc in doc_page.items {
            let doc_id = doc.document.id;
            let stored = session
                .read(move |records| records.document(doc_id, Point::Current))
                .await?;
            let is_aged = match stored
                .and_then(|s| serde_json::from_value::<CreateReceiptDoc>(s.value).ok())
                .and_then(|r| r.stored)
            {
                Some(receipt) => now.saturating_sub(receipt.stored_at) >= max_age_ms,
                None => true,
            };
            if is_aged {
                aged.push(doc_id);
            }
        }
        create_cursor = doc_page.next;
        yield_once().await;
        if create_cursor.is_none() {
            break;
        }
    }

    Ok(aged)
}

/// Executes `action` atomically inside one commit alongside its durable receipt keyed by `key`
/// under `root`. Each receipt lives in its own `Place::member(key)` document so commands read and
/// write only their own receipt.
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
            let Some(root_conv) = tx.conversation(root).await? else {
                return Ok::<_, SessionError>(WorkReceipt::rejected(format!(
                    "Conversation {root} does not exist."
                )));
            };
            if root_conv.owner.is_some() {
                return Ok(WorkReceipt::rejected(format!(
                    "Conversation {root} is not a root conversation."
                )));
            }
            let address = (root, key.clone());
            if let Some(doc) = tx.existing_doc::<ReceiptDoc>(address.clone()).await?
                && let Some(existing) = &doc.stored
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
            let stored_at = tx.now();
            let doc = tx.doc(address, ReceiptDoc::default).await?;
            doc.stored = Some(StoredReceipt {
                fingerprint: fingerprint.clone(),
                receipt: receipt.clone(),
                stored_at,
            });
            Ok(receipt)
        })
        .await?;
    if let Some(conversation) = outcome.started_run {
        host.telemetry.emit(|| Event::RunStarted { conversation });
    }
    Ok((receipt, outcome))
}

async fn ensure_in_tree(
    tx: &Tx<'_>,
    root: ConversationId,
    target: ConversationId,
) -> Result<Result<(), WorkReceipt>, SessionError> {
    if tx.conversation(target).await?.is_none() {
        return Ok(Err(WorkReceipt::rejected(format!(
            "Conversation {target} does not exist."
        ))));
    }
    if agents::root_of_tx(tx, target).await? != root {
        return Ok(Err(WorkReceipt::rejected(format!(
            "Agent {target} does not belong to conversation {root}."
        ))));
    }
    Ok(Ok(()))
}

async fn ensure_agent_writable(
    tx: &mut Tx<'_>,
    root: ConversationId,
    conversation: ConversationId,
) -> Result<Result<(), WorkReceipt>, SessionError> {
    if let Err(rejected) = ensure_in_tree(tx, root, conversation).await? {
        return Ok(Err(rejected));
    }
    let reg = tx.existing_doc::<Registry>(root).await?;
    if conversation != root {
        let Some(rec) = reg.as_ref().and_then(|reg| reg.agents.get(&conversation)) else {
            return Ok(Err(WorkReceipt::rejected(format!(
                "Agent {conversation} does not belong to conversation {root}."
            ))));
        };
        match &rec.binding {
            AgentBindingState::Pending { .. } => {
                return Ok(Err(WorkReceipt::rejected(format!(
                    "Agent {conversation} is still starting. Try again in a moment."
                ))));
            }
            AgentBindingState::Refused { .. } => {
                return Ok(Err(WorkReceipt::rejected(format!(
                    "Agent {conversation} did not start because its session was refused."
                ))));
            }
            AgentBindingState::Bound { .. } => {}
        }
    }
    if reg.is_some_and(|reg| reg.is_archived(conversation)) {
        return Ok(Err(WorkReceipt::rejected(format!(
            "Conversation {conversation} is archived. Restore it before sending new work."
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
            if let Err(rejected) = ensure_in_tree(tx, root, conversation).await? {
                return Ok(rejected);
            }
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
            extra_tools,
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
            settings.extra_tools = extra_tools;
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
            if let Err(rejected) = ensure_in_tree(tx, root, conversation).await? {
                return Ok(rejected);
            }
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
            if let Err(rejected) = ensure_in_tree(tx, root, conversation).await? {
                return Ok(rejected);
            }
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
            let withdrawn = crate::agent::stop_conversation_in_tx(tx, conversation, false).await?;
            let mut withdrawn_ids = Vec::new();
            for item in &withdrawn {
                if matches!(item.ask, Ask::Answer { .. } | Ask::Compact { .. })
                    && let Some(req) = &item.request_id
                {
                    withdrawn_ids.push(req.clone());
                    outcome.submission_updates.push((conversation, req.clone()));
                }
            }
            Ok(WorkReceipt::accepted(Some(json!({
                "withdrawn": withdrawn_ids,
            }))))
        }
        WorkAction::StopProgram {
            conversation,
            program: program_id,
            expected_run,
        } => {
            if let Err(rejected) = ensure_in_tree(tx, root, conversation).await? {
                return Ok(rejected);
            }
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
        } => {
            if let Err(rejected) = ensure_in_tree(tx, root, conversation).await? {
                return Ok(rejected);
            }
            match program::move_program_in_tx(tx, conversation, program_id).await? {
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
            }
        }
        WorkAction::ArchiveAgent { target } => {
            if let Err(rejected) = ensure_in_tree(tx, root, target).await? {
                return Ok(rejected);
            }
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
            if let Err(rejected) = ensure_in_tree(tx, root, target).await? {
                return Ok(rejected);
            }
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
            let scope_conv = match selection.scope {
                StopScope::Program { conversation, .. } | StopScope::Turn { conversation } => {
                    conversation
                }
                StopScope::Family { root: scope_root } => scope_root,
            };
            if let Err(rejected) = ensure_in_tree(tx, root, scope_conv).await? {
                return Ok(rejected);
            }
            for confirmed in &selection.agents {
                if let Err(rejected) = ensure_in_tree(tx, root, confirmed.conversation).await? {
                    return Ok(rejected);
                }
            }
            for target in &expected {
                let target_conv = match *target {
                    ExpectedStopTarget::Conversation { conversation, .. }
                    | ExpectedStopTarget::Program { conversation, .. } => conversation,
                };
                if let Err(rejected) = ensure_in_tree(tx, root, target_conv).await? {
                    return Ok(rejected);
                }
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
            let mut withdrawn_ids: BTreeMap<ConversationId, Vec<String>> = BTreeMap::new();
            for (&conv_id, items) in &result.withdrawn {
                let ids: Vec<String> = items
                    .iter()
                    .filter_map(|item| {
                        matches!(item.ask, Ask::Answer { .. } | Ask::Compact { .. })
                            .then(|| item.request_id.clone())
                            .flatten()
                    })
                    .collect();
                for req in &ids {
                    outcome.submission_updates.push((conv_id, req.clone()));
                }
                if !ids.is_empty() {
                    withdrawn_ids.insert(conv_id, ids);
                }
            }
            let mut value = json!({
                "stoppedPrimary": result.stopped_primary,
                "stoppedAgents": result.stopped_agents,
                "skipped": result.skipped,
            });
            if !withdrawn_ids.is_empty() {
                value["withdrawn"] = json!(withdrawn_ids);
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
