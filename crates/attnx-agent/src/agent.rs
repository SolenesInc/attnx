use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use attnx_kernel::{
    Clock, ContinueProgress, ConversationId, ConversationQuery, Delivery, EntryId, EntryRecord,
    NewSubmission, PruneRequest, ROOT_CONVERSATION, Runner, Session, SessionError, Storage,
    SubmissionId, SubmissionProgress, SubmissionRecord, TaskId, Tasks, Tx, Watch,
};
use attnx_models::Part;
use attnx_telemetry::{Event, ToolCallEnd};

use crate::agents::{
    self, AgentAnswer, AgentSummary, Anchor, BindDecision, BindOutcome, Carrier, MainActor,
    PendingBinding, Registry,
};
use crate::ahead::Summary;
use crate::beside::{self, Beside};
use crate::compaction::Compaction;
use crate::context;
use crate::documents::{
    Ask, Decision, Inbox, Live, LiveProgram, Mode, ModelRef, Note, Queued, Settings, Totals,
};
use crate::generation::Generation;
use crate::host::{Host, Offer, Skill};
use crate::program::{self, MoveOutcome, StopPreview, StopResult, StopScope, StopSelection};
use crate::receipts::{
    self, CreateOutcome, CreateSetup, RECEIPT_RETENTION_MS, WorkAction, WorkOutcome, WorkReceipt,
    aged_receipt_documents,
};
use crate::runs;
use crate::tool::{NestedCall, ProgramTaskInfo, ToolTask};

/// The conversations of one session, and what works on them. A clone is the same agent.
#[derive(Clone)]
pub struct Agent {
    session: Session,
    runner: Runner,
    host: Rc<Host>,
}

/// One conversation of an agent.
#[derive(Clone)]
pub struct Conversation {
    agent: Agent,
    id: ConversationId,
}

/// A message for the model.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Input {
    pub content: Vec<Part>,
    pub mode: Mode,
    /// Two inputs with one request ID are the same input, so it is safe to send one again.
    pub request_id: Option<String>,
}

impl Input {
    pub fn text(text: impl Into<String>) -> Self {
        Input {
            content: vec![Part::text(text)],
            ..Input::default()
        }
    }

    pub fn steer(self) -> Self {
        let mode = Mode::Steer;
        Input { mode, ..self }
    }

    pub fn request_id(self, id: impl Into<String>) -> Self {
        let request_id = Some(id.into());
        Input { request_id, ..self }
    }
}

/// A wish for a summary in the place of the older part of a conversation.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Compact {
    /// What the summary should pay attention to.
    pub instructions: Option<String>,
    /// As that of an `Input`.
    pub request_id: Option<String>,
}

/// Result of pruning closed conversations and aged command receipts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PruneReport {
    /// Conversations permanently deleted (including newly leafless `prunable` ancestors).
    pub deleted: Vec<ConversationId>,
    /// Closed conversations marked `prunable` and kept whole while a forked or owned descendant
    /// still depends on them.
    pub deferred: Vec<ConversationId>,
    /// Aged command receipt documents removed from storage.
    pub pruned_receipts: usize,
}

impl Agent {
    /// Opens the session in the storage, or starts a new one in it. Nothing runs until the
    /// `runner` is driven. It then goes on with what the last process left.
    pub async fn open(
        storage: impl Storage + 'static,
        clock: impl Clock + 'static,
        host: Host,
    ) -> Result<Self, SessionError> {
        let session = Session::open(storage, clock).await?;
        let host = Rc::new(host);
        let telemetry = host.telemetry.clone();
        session.on_storage_call(move |call| telemetry.emit(|| call.into()));
        let tasks = Tasks::default()
            .with(Generation(host.clone()))
            .with(Compaction(host.clone()))
            .with(Summary(host.clone()))
            .with(ToolTask(host.clone()))
            .with(Anchor)
            .with(Carrier(host.clone()));
        agents::sweep_orphan_anchors(&session).await?;
        Ok(Agent {
            runner: Runner::new(session.clone(), tasks),
            session,
            host,
        })
    }

    pub fn session(&self) -> &Session {
        &self.session
    }

    pub fn runner(&self) -> &Runner {
        &self.runner
    }

    pub fn host(&self) -> &Rc<Host> {
        &self.host
    }

    /// The models that a person can choose from.
    pub fn models(&self) -> Vec<Offer> {
        self.host.models()
    }

    /// The model to start with when nobody has chosen one.
    pub fn first_model(&self) -> Option<ModelRef> {
        let Offer { provider, model } = self.models().into_iter().next()?;
        let model = model.id;
        Some(ModelRef { provider, model })
    }

    /// The conversation that every session starts with.
    pub fn root(&self) -> Conversation {
        self.conversation(ROOT_CONVERSATION)
    }

    /// Creates a new independent root conversation in this session without stopping other roots.
    pub async fn create_root(&self) -> Result<Conversation, SessionError> {
        let id = self
            .session
            .commit(async |tx| tx.create_conversation(None).await)
            .await?;
        Ok(self.conversation(id))
    }

    /// Creates a new independent root conversation forked from `from` at `at` without stopping
    /// other roots.
    pub async fn fork_root(
        &self,
        from: ConversationId,
        at: EntryId,
    ) -> Result<Conversation, SessionError> {
        self.conversation(from).fork(at).await
    }

    pub fn conversation(&self, id: ConversationId) -> Conversation {
        let agent = self.clone();
        Conversation { agent, id }
    }

    /// Lists all subagents registered under `root`.
    pub async fn agents(
        &self,
        root: ConversationId,
        include_archived: bool,
    ) -> Result<Vec<AgentSummary>, SessionError> {
        agents::list_all(&self.session, &self.host, root, include_archived).await
    }

    /// Reads the immediate current or latest answer of `target` without waiting.
    pub async fn agent_answer(&self, target: ConversationId) -> Result<AgentAnswer, SessionError> {
        agents::answer_of(&self.session, target).await
    }

    /// Lists spawned subagents under `root` awaiting external identity binding.
    pub async fn pending_bindings(
        &self,
        root: ConversationId,
    ) -> Result<Vec<PendingBinding>, SessionError> {
        agents::pending_bindings(&self.session, root).await
    }

    /// Applies an external identity binding decision for a deferred spawn.
    pub async fn bind_agent(
        &self,
        root: ConversationId,
        agent: ConversationId,
        request: &str,
        decision: BindDecision,
    ) -> Result<BindOutcome, SessionError> {
        agents::bind_agent(&self.session, root, agent, request, decision).await
    }

    /// Watches the family `Registry` of `root` for membership, archive, and binding updates.
    pub fn watch_registry(&self, root: ConversationId) -> Watch<Registry> {
        self.session.watch(root)
    }

    /// Archives `target` under `root`, stopping its active turn and withdrawing queued work.
    pub async fn archive_agent(
        &self,
        root: ConversationId,
        target: ConversationId,
    ) -> Result<AgentSummary, SessionError> {
        agents::archive_agent(&self.session, &self.host, root, target).await
    }

    /// Restores an archived agent under `root`, optionally renaming it to a free active name.
    pub async fn restore_agent(
        &self,
        root: ConversationId,
        target: ConversationId,
        name: Option<String>,
    ) -> Result<AgentSummary, SessionError> {
        agents::restore_agent(&self.session, &self.host, root, target, name).await
    }

    /// Sweeps any live `Anchor` tasks that have no registered conversation row in their root's `Registry`.
    pub async fn sweep_orphan_anchors(&self) -> Result<Vec<TaskId>, SessionError> {
        agents::sweep_orphan_anchors(&self.session).await
    }

    /// Persists or clears the bound attn actor identity for `conversation`.
    pub async fn set_main_actor(
        &self,
        conversation: ConversationId,
        actor: Option<MainActor>,
    ) -> Result<(), SessionError> {
        agents::set_main_actor(&self.session, conversation, actor).await
    }

    /// Returns the persisted attn actor identity for `conversation`, if set.
    pub async fn main_actor(
        &self,
        conversation: ConversationId,
    ) -> Result<Option<MainActor>, SessionError> {
        agents::main_actor(&self.session, conversation).await
    }

    /// Marks requested closed conversations `prunable`, retries conversations marked earlier,
    /// deletes every idle leafless one (cascading upward once the last descendant goes), prunes
    /// aged command receipts, and reclaims disk space.
    pub async fn prune(
        &self,
        conversations: &[ConversationId],
    ) -> Result<PruneReport, SessionError> {
        let mut requested = Vec::with_capacity(conversations.len());
        let mut known_roots = BTreeSet::new();
        let mut owner_roots: BTreeMap<ConversationId, ConversationId> = BTreeMap::new();
        let mut seen = BTreeSet::new();

        for &id in conversations {
            if !seen.insert(id) {
                continue;
            }
            requested.push(id);

            // Record pre-deletion root for `id` and any ancestors that could cascade-delete.
            let mut cursor = Some(id);
            let mut walked = BTreeSet::new();
            while let Some(conv_id) = cursor
                && walked.insert(conv_id)
            {
                let Some(record) = self
                    .session
                    .read(move |records| records.conversation(conv_id))
                    .await?
                else {
                    break;
                };
                if record.owner.is_some() {
                    let root = agents::root_of_session(&self.session, conv_id).await?;
                    owner_roots.insert(conv_id, root);
                } else {
                    known_roots.insert(conv_id);
                }
                cursor = record
                    .parent
                    .map(|p| p.conversation_id)
                    .or_else(|| record.owner.map(|o| o.conversation_id));
            }
        }

        let busy_carriers = agents::busy_carrier_conversations(&self.session, &requested).await?;
        let aged_receipts = aged_receipt_documents(&self.session, RECEIPT_RETENTION_MS).await?;
        let outcome = self
            .session
            .prune(PruneRequest {
                conversations: requested,
                busy_conversations: busy_carriers.into_iter().collect(),
                documents: aged_receipts,
            })
            .await?;

        let deleted_set: BTreeSet<ConversationId> =
            outcome.deleted_conversations.iter().copied().collect();
        let mut roots_to_clean: BTreeSet<ConversationId> = outcome
            .deleted_conversations
            .iter()
            .filter_map(|id| owner_roots.get(id).copied())
            .filter(|root| !deleted_set.contains(root))
            .collect();
        // If a previously-marked `prunable` child agent was deleted on retry (not in `conversations`
        // of this call), scan surviving roots so its stale `Registry` entry is cleaned too.
        let has_unknown_deleted = outcome
            .deleted_conversations
            .iter()
            .any(|id| !known_roots.contains(id) && !owner_roots.contains_key(id));
        if has_unknown_deleted {
            let mut cursor = None;
            loop {
                let page = self
                    .session
                    .read(move |records| {
                        records.scan_conversations(ConversationQuery::default(), 64, cursor)
                    })
                    .await?;
                for conv in page.items {
                    if conv.owner.is_none() {
                        roots_to_clean.insert(conv.id);
                    }
                }
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }
        }
        if !roots_to_clean.is_empty() {
            self.session
                .commit(async |tx| {
                    for root in &roots_to_clean {
                        if tx.conversation(*root).await?.is_some()
                            && let Some(reg) = tx.existing_doc::<Registry>(*root).await?
                        {
                            reg.agents.retain(|id, _| !deleted_set.contains(id));
                        }
                    }
                    Ok::<_, SessionError>(())
                })
                .await?;
        }

        Ok(PruneReport {
            deleted: outcome.deleted_conversations,
            deferred: outcome.deferred_conversations,
            pruned_receipts: outcome.deleted_documents.len(),
        })
    }

    /// Reads durable metadata of a `ToolInput::Program` task, even after it finishes.
    pub async fn program_task(
        &self,
        task: TaskId,
    ) -> Result<Option<ProgramTaskInfo>, SessionError> {
        ProgramTaskInfo::read(&self.session, task).await
    }

    /// Resolves the root conversation of `conversation` by following immutable owner links.
    pub async fn root_of(
        &self,
        conversation: ConversationId,
    ) -> Result<ConversationId, SessionError> {
        agents::root_of_session(&self.session, conversation).await
    }

    /// Creates or forks an independent root conversation atomically with its setup, optional
    /// durable actor, and idempotent session receipt. Never calls `stop_others`.
    pub async fn create_root_with_receipt(
        &self,
        request: String,
        fingerprint: String,
        setup: CreateSetup,
        actor: Option<MainActor>,
        fork: Option<(ConversationId, EntryId)>,
    ) -> Result<CreateOutcome, SessionError> {
        receipts::create_root(
            &self.session,
            &self.host,
            request,
            fingerprint,
            setup,
            actor,
            fork,
        )
        .await
    }

    /// Atomically executes a protocol-2 work action together with durable receipt persistence.
    pub async fn execute_work(
        &self,
        root: ConversationId,
        key: String,
        fingerprint: String,
        action: WorkAction,
    ) -> Result<(WorkReceipt, WorkOutcome), SessionError> {
        receipts::execute(&self.session, &self.host, root, key, fingerprint, action).await
    }

    /// Computes a fresh preview of the exact live programs and agent operations affected by
    /// stopping `scope`.
    pub async fn preview_stop(&self, scope: StopScope) -> Result<StopPreview, SessionError> {
        program::preview_stop(&self.session, scope).await
    }

    /// Atomically stops the primary target of `selection.scope` and only the confirmed live agent
    /// operations whose fresh state still matches `selection`. Never archives any agent.
    pub async fn stop_with_agents(
        &self,
        selection: StopSelection,
    ) -> Result<StopResult, SessionError> {
        program::stop_with_agents(&self.session, selection).await
    }
}

impl Conversation {
    pub fn id(&self) -> ConversationId {
        self.id
    }

    pub async fn settings(&self) -> Result<Settings, SessionError> {
        let settings = self.session().snapshot(self.id).await?;
        Ok(settings.unwrap_or_default())
    }

    /// The skills that the user can name for the conversation's current settings.
    pub async fn skills(&self) -> Result<Vec<Skill>, SessionError> {
        let settings = self.settings().await?;
        Ok(self.agent.host.find_skills(&settings).await)
    }

    /// Changes how the conversation works, from the next model call on.
    pub async fn configure(&self, change: impl FnOnce(&mut Settings)) -> Result<(), SessionError> {
        self.session()
            .commit(async |tx| {
                let now = tx.now();
                let settings = tx.doc(self.id, Settings::default).await?;
                if settings.cache_key.is_empty() {
                    settings.cache_key = format!("attnx-{now}-{}", self.id);
                }
                change(settings);
                Ok(())
            })
            .await
    }

    /// Takes the input in. The model gets it now, or when `Input::mode` says while a run goes on.
    pub async fn submit(&self, input: Input) -> Result<SubmissionId, SessionError> {
        let Input {
            content,
            mode,
            request_id,
        } = input;
        self.take(request_id, Ask::Answer { mode, content }).await
    }

    /// Has a summary written, now or once the run and the messages before it are done. The model
    /// then sees the summary and the last part of the conversation. A conversation that grows too
    /// long is compacted without this.
    pub async fn compact(&self, wanted: Compact) -> Result<SubmissionId, SessionError> {
        let Compact {
            instructions,
            request_id,
        } = wanted;
        self.take(request_id, Ask::Compact { instructions }).await
    }

    async fn take(
        &self,
        request_id: Option<String>,
        ask: Ask,
    ) -> Result<SubmissionId, SessionError> {
        let mut started = false;
        let id = self.session().commit(async |tx| {
            let root = agents::root_of_tx(tx, self.id).await?;
            if tx
                .existing_doc::<Registry>(root)
                .await?
                .is_some_and(|reg| reg.is_archived(self.id))
            {
                return Err(SessionError::Rejected(format!(
                    "Conversation {} is archived. Restore it before sending new work.",
                    self.id
                )));
            }
            if let Some(request) = &request_id
                && let Some(earlier) = tx.submission_by_request(self.id, request).await?
            {
                return Ok(earlier.id);
            }
            let (id, has_started) = runs::queue(tx, self.id, request_id, ask).await?;
            started = has_started;
            Ok::<_, SessionError>(id)
        });
        let id = id.await?;
        self.report_start(started);
        Ok(id)
    }

    /// Starts a run without a new message, for example after one that failed. The messages whose
    /// turn it is join it.
    pub async fn go_on(&self) -> Result<SubmissionId, SessionError> {
        let id = self.session().commit(async |tx| {
            let root = agents::root_of_tx(tx, self.id).await?;
            if tx
                .existing_doc::<Registry>(root)
                .await?
                .is_some_and(|reg| reg.is_archived(self.id))
            {
                return Err(SessionError::Rejected(format!(
                    "Conversation {} is archived. Restore it before sending new work.",
                    self.id
                )));
            }
            if runs::is_busy(tx, self.id).await? {
                let busy = format!("conversation {} works already", self.id);
                return Err(SessionError::Rejected(busy));
            }
            let submission = NewSubmission {
                conversation: self.id,
                request_id: None,
                notify: None,
                progress: SubmissionProgress::Continue(ContinueProgress::Placed),
            };
            let id = tx.create_submission(submission).await?;
            let placed = runs::place_messages(tx, self.id).await?;
            let first = placed.iter().map(|(_, entry)| *entry).min();
            let mut inputs: Vec<SubmissionId> = placed.into_iter().map(|(id, _)| id).collect();
            inputs.push(id);
            runs::start(tx, self.id, inputs, first).await?;
            Ok(id)
        });
        let id = id.await?;
        self.report_start(true);
        Ok(id)
    }

    /// Takes back a message that still waits, and returns it. None when it waits no more.
    pub async fn withdraw(&self, id: SubmissionId) -> Result<Option<Queued>, SessionError> {
        let withdrawn = self.session().commit(async |tx| {
            let withdrawn = self.withdraw_from(tx, "withdrawn", |item| item.id == id);
            withdrawn.await
        });
        Ok(withdrawn.await?.pop())
    }

    /// Decides whether a call runs that waits for it. The slot in `Live::tools` names its task. Only
    /// the first decision counts, also after a crash. Refuses tasks owned by another conversation.
    pub async fn decide(&self, call: TaskId, decision: Decision) -> Result<Delivery, SessionError> {
        self.session()
            .commit(async |tx| {
                let Some(task) = tx.task(call).await? else {
                    return Ok(Delivery::NotFound);
                };
                if task.conversation_id != self.id {
                    return Ok(Delivery::Closed);
                }
                tx.signal(call, Decision::KEY, &decision).await
            })
            .await
    }

    /// Active whole-program hosts currently running on this conversation (foreground and background).
    pub async fn programs(&self) -> Result<Vec<LiveProgram>, SessionError> {
        let live = self.session().snapshot::<Live>(self.id).await?;
        Ok(live.map(|live| live.programs).unwrap_or_default())
    }

    /// Atomically moves a foreground program on this conversation into the background and releases
    /// its launcher with a receipt.
    pub async fn move_program(&self, program: TaskId) -> Result<MoveOutcome, SessionError> {
        program::move_program(self.session(), self.id, program).await
    }

    /// Stops one program host (foreground or background) and its nested tool calls on this
    /// conversation without stopping subagents.
    pub async fn stop_program(&self, program: TaskId) -> Result<bool, SessionError> {
        program::stop_program(self.session(), self.id, program).await
    }

    /// Stops the run and everything below it, and returns the messages that waited, which no run
    /// takes any more. The run has ended once `wait_until_idle` returns. What goes on in the
    /// background does not stop.
    pub async fn abort(&self) -> Result<Vec<Queued>, SessionError> {
        self.session()
            .commit(async |tx| self.stop(tx, false).await)
            .await
    }

    /// Starts a conversation that goes on from `at`, an entry of this one, and knows nothing of what
    /// came after it. It only hears which calls no longer run that went on in the background at that
    /// point. This one stays as it is.
    pub async fn fork(&self, at: EntryId) -> Result<Conversation, SessionError> {
        let later = self.entries(Some(at)).await?;
        let ended = later.iter().filter_map(|entry| match Note::of(entry) {
            Some(Note::Background { background, end }) => Some((background, end)),
            _ => None,
        });
        let ended: Vec<_> = ended.collect();
        let fork = self.session().commit(async |tx| {
            let live = tx.existing_doc::<Live>(self.id).await?;
            let running = live.map(|live| live.background.clone()).unwrap_or_default();
            let running = running.into_iter().map(|call| (call, ToolCallEnd::Aborted));
            let queued_hear: Vec<_> = tx
                .existing_doc::<Inbox>(self.id)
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
            let calls = ended.into_iter().chain(queued_hear).chain(running);
            let fork = tx.fork_conversation(self.id, at, None).await?;
            for (call, end) in calls.filter(|(call, _)| call.id.0 < at.0) {
                runs::tell_gone(tx, fork, call, end).await?;
            }
            Ok::<_, SessionError>(fork)
        });
        Ok(self.agent.conversation(fork.await?))
    }

    /// Stops all work of the session's other root families, also what goes on in the background,
    /// and takes back the messages that wait there. Preserves this root conversation and all
    /// subagents owned beneath it. Refuses to run on an owned subagent conversation.
    pub async fn stop_others(&self) -> Result<(), SessionError> {
        self.session()
            .commit(async |tx| {
                if tx
                    .conversation(self.id)
                    .await?
                    .and_then(|c| c.owner)
                    .is_some()
                {
                    return Err(SessionError::Rejected(format!(
                        "Conversation {} is a helper agent and cannot be opened as the main conversation. Open its root conversation instead.",
                        self.id
                    )));
                }
                if let Some(reg) = tx.existing_doc::<Registry>(self.id).await? {
                    reg.retired = false;
                }
                let mut retired_roots = std::collections::BTreeSet::new();
                for id in tx.conversations_at_work() {
                    let root = agents::root_of_tx(tx, id).await?;
                    if root == self.id {
                        continue;
                    }
                    retired_roots.insert(root);
                    self.agent.conversation(id).stop(tx, true).await?;
                    let live = tx.doc(id, Live::default).await?;
                    for call in std::mem::take(&mut live.background) {
                        runs::tell_gone(tx, id, call, ToolCallEnd::Aborted).await?;
                    }
                }
                for root in retired_roots {
                    if let Some(reg) = tx.existing_doc::<Registry>(root).await? {
                        reg.retired = true;
                    }
                }
                Ok(())
            })
            .await
    }

    /// Asks the model something beside the conversation, which it knows up to here. Neither the
    /// question nor the answer joins the conversation, and nothing is stored, so a crash forgets
    /// both.
    pub async fn ask_beside(&self, question: impl Into<String>) -> Result<Beside, SessionError> {
        beside::ask(&self.agent.host, self.session(), self.id, question.into()).await
    }

    /// What became of the input with this request ID. None when it never came.
    pub async fn submission(
        &self,
        request_id: &str,
    ) -> Result<Option<SubmissionRecord>, SessionError> {
        self.session()
            .commit(async |tx| tx.submission_by_request(self.id, request_id).await)
            .await
    }

    pub async fn wait_until_idle(&self) -> Result<(), SessionError> {
        self.session().wait_until_idle(Some(self.id)).await
    }

    /// Waits until the submission is answered, or it is certain that it never will be.
    pub async fn wait_for(&self, id: SubmissionId) -> Result<SubmissionRecord, SessionError> {
        self.session().wait_for_submission(id).await
    }

    /// The entries after `after`, oldest first.
    pub async fn entries(&self, after: Option<EntryId>) -> Result<Vec<EntryRecord>, SessionError> {
        context::entries(self.session(), self.id, after).await
    }

    /// A call that another call made, by its task.
    pub async fn nested(&self, task: TaskId) -> Result<NestedCall, SessionError> {
        NestedCall::read(self.session(), task).await
    }

    /// Shows what happens now, whenever it changes.
    pub fn watch(&self) -> Watch<Live> {
        self.session().watch(self.id)
    }

    /// Shows the messages that wait, whenever they change.
    pub fn watch_inbox(&self) -> Watch<Inbox> {
        self.session().watch(self.id)
    }

    pub async fn usage(&self) -> Result<Totals, SessionError> {
        let totals = self.session().snapshot(self.id).await?;
        Ok(totals.unwrap_or_default())
    }

    pub fn session(&self) -> &Session {
        &self.agent.session
    }

    async fn stop(&self, tx: &mut Tx<'_>, background: bool) -> Result<Vec<Queued>, SessionError> {
        stop_conversation_in_tx(tx, self.id, background).await
    }

    async fn withdraw_from(
        &self,
        tx: &mut Tx<'_>,
        reason: &str,
        which: impl Fn(&Queued) -> bool,
    ) -> Result<Vec<Queued>, SessionError> {
        let Some(inbox) = tx.existing_doc::<Inbox>(self.id).await? else {
            return Ok(Vec::new());
        };
        let withdrawn = inbox.items.extract_if(.., |item| which(item));
        let withdrawn: Vec<Queued> = withdrawn.collect();
        for item in &withdrawn {
            let settlement = runs::unanswered(reason, None);
            tx.settle_submission(item.id, settlement).await?;
        }
        Ok(withdrawn)
    }

    fn report_start(&self, started: bool) {
        if started {
            let conversation = self.id;
            let event = || Event::RunStarted { conversation };
            self.agent.host.telemetry.emit(event);
        }
    }
}

/// Shared transactional implementation of stopping one conversation's active turn, foreground
/// programs (when `!background`), queued non-notice inbox items, and pending carriers.
pub(crate) async fn stop_conversation_in_tx(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    background: bool,
) -> Result<Vec<Queued>, SessionError> {
    let stop_count = agents::record_stop(tx, conversation).await?;
    if !background {
        program::abort_foreground_in_tx(tx, conversation).await?;
    }
    tx.abort_conversation(conversation, background);
    let withdrawn = runs::extract_non_notices(tx, conversation).await?;
    for item in &withdrawn {
        let settlement = runs::unanswered("aborted", None);
        tx.settle_submission(item.id, settlement).await?;
    }
    let root = agents::root_of_tx(tx, conversation).await?;
    agents::cancel_pending_carriers(tx, root, conversation, None, "aborted", stop_count).await?;
    Ok(withdrawn)
}
