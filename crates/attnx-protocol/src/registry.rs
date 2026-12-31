//! The registry of a profile: what each chat, agent and program does now, for the clients that
//! subscribe to it.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use attnx_agent::{
    Agent, AgentBindingState, AgentRecord, Live, LiveProgram, MainActor, ProgramState, Registry,
    Settings, SlotStatus,
};
use attnx_kernel::{
    ConversationId, ConversationQuery, Document as _, EntryId, EntryQuery, ScanOrder,
    SessionChanges, SessionError, TaskId,
};
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::LocalBoxFuture;

use crate::server::ClientState;
use crate::view::{call_id, is_program_owned};
use crate::wire::{HoldRef, Message, Subject, Unreadable, Work, WorkOrigin, WorkPhase};

pub(crate) const REGISTRY_DOCUMENT_KINDS: &[&str] =
    &[Registry::KIND, Live::KIND, Settings::KIND, MainActor::KIND];
/// Yield interval while scanning conversations/entries during initial `SubscribeProfile` or
/// multi-conversation incremental registry syncs so streaming chats and `Ping` never stall.
const REGISTRY_YIELD_EVERY: usize = 32;

/// What subscribers have to hear of. A subject is in at most one of the three.
#[derive(Default)]
struct Delta {
    changed: BTreeMap<Subject, Work>,
    removed: BTreeSet<Subject>,
    unreadable: BTreeMap<Subject, String>,
}

pub(crate) struct RegistrySyncResult {
    cache: RegistryCache,
    is_initial: bool,
    delta: Delta,
}

pub(crate) type RegistrySyncFuture<'a> =
    LocalBoxFuture<'a, Result<RegistrySyncResult, SessionError>>;

/// Yields once through the host clock so timers, streaming views, `Ping`, and sibling tasks get a
/// turn on single-threaded executors (including `tokio::task::LocalSet`) during multi-item reads.
async fn yield_now(agent: &Agent) {
    agent.session().sleep_until(0).await;
}

#[derive(Default)]
struct RegistryCache {
    works: BTreeMap<Subject, Work>,
    /// Why the state of a chat cannot be read. Such a chat is not in `works`.
    unreadable: BTreeMap<Subject, String>,
    registries: HashMap<ConversationId, Registry>,
    root_of_conv: HashMap<ConversationId, ConversationId>,
    programs_of_conv: HashMap<ConversationId, BTreeSet<TaskId>>,
}

impl RegistryCache {
    fn remove_conversation(&mut self, conv_id: ConversationId, delta: &mut Delta) {
        self.remove_work(
            Subject::Conversation {
                conversation: conv_id,
            },
            delta,
        );
        for pid in self.programs_of_conv.remove(&conv_id).unwrap_or_default() {
            self.remove_work(Subject::Program { program: pid }, delta);
        }
        self.registries.remove(&conv_id);
        if let Some(root) = self.root_of_conv.remove(&conv_id)
            && root != conv_id
            && let Some(reg) = self.registries.get_mut(&root)
        {
            reg.agents.remove(&conv_id);
        }
    }

    fn remove_work(&mut self, subject: Subject, delta: &mut Delta) {
        let was_readable = self.works.remove(&subject).is_some();
        let was_unreadable = self.unreadable.remove(&subject).is_some();
        if was_readable || was_unreadable {
            delta.removed.insert(subject);
        }
        delta.changed.remove(&subject);
        delta.unreadable.remove(&subject);
    }

    fn upsert_work(&mut self, work: Work, delta: &mut Delta) {
        let subject = work.subject;
        self.unreadable.remove(&subject);
        delta.unreadable.remove(&subject);
        delta.removed.remove(&subject);
        if self.works.get(&subject) != Some(&work) {
            self.works.insert(subject, work.clone());
            delta.changed.insert(subject, work);
        }
    }

    fn mark_unreadable(&mut self, conversation: ConversationId, why: String, delta: &mut Delta) {
        let subject = Subject::Conversation { conversation };
        self.works.remove(&subject);
        delta.changed.remove(&subject);
        delta.removed.remove(&subject);
        if self.unreadable.get(&subject) != Some(&why) {
            self.unreadable.insert(subject, why.clone());
            delta.unreadable.insert(subject, why);
        }
    }

    /// Keeps a chat that could not be read apart from the others. Any other error ends the server.
    fn note_unreadable(
        &mut self,
        conversation: ConversationId,
        refreshed: Result<(), SessionError>,
        delta: &mut Delta,
    ) -> Result<(), SessionError> {
        match refreshed {
            Err(SessionError::Rejected(why)) => {
                self.mark_unreadable(conversation, why, delta);
                Ok(())
            }
            other => other,
        }
    }

    fn sync_programs_for_conv(
        &mut self,
        root: ConversationId,
        conv_id: ConversationId,
        programs: &[LiveProgram],
        delta: &mut Delta,
    ) {
        let mut next_pids = BTreeSet::new();
        for prog in programs {
            next_pids.insert(prog.task);
            self.upsert_work(work_for_program(root, conv_id, prog), delta);
        }
        for old_pid in self.programs_of_conv.remove(&conv_id).unwrap_or_default() {
            if !next_pids.contains(&old_pid) {
                self.remove_work(Subject::Program { program: old_pid }, delta);
            }
        }
        if !next_pids.is_empty() {
            self.programs_of_conv.insert(conv_id, next_pids);
        }
    }
}

#[derive(Default)]
pub(crate) struct ProfileRegistry {
    pub(crate) initialized: bool,
    revision: u64,
    /// `None` while a `RegistrySyncFuture` owns the cache during an async sync.
    cache: Option<RegistryCache>,
    queued_changes: SessionChanges,
    pub(crate) subscribers: HashSet<u64>,
    /// Subscribers waiting for the current initial/catch-up sync to finish before receiving their
    /// full `Registry` snapshot (keeping `Lane::Control` ordered behind `SubscribeProfile`).
    pub(crate) pending_subscribers: Vec<(u64, oneshot::Sender<()>)>,
}

impl ProfileRegistry {
    /// A load that runs may have read a chat before it changed, so it needs the changes too, even
    /// when the subscriber that it was started for is gone.
    pub(crate) fn merge_changes(&mut self, incoming: SessionChanges, is_loading: bool) {
        if !self.initialized && !is_loading {
            // The first load reads everything when it starts.
            return;
        }
        self.queued_changes
            .conversations
            .extend(incoming.conversations);
        self.queued_changes.entries.extend(incoming.entries);
        self.queued_changes.documents.extend(incoming.documents);
    }

    pub(crate) fn has_queued_changes(&self) -> bool {
        !self.queued_changes.conversations.is_empty()
            || !self.queued_changes.entries.is_empty()
            || !self.queued_changes.documents.is_empty()
    }

    pub(crate) fn snapshot_message(&self) -> Message {
        let (works, unreadable) = match &self.cache {
            Some(cache) => (
                cache.works.values().cloned().collect(),
                unreadable_list(&cache.unreadable),
            ),
            None => Default::default(),
        };
        Message::Registry {
            revision: self.revision,
            full: true,
            changed: works,
            removed: Vec::new(),
            unreadable,
        }
    }

    pub(crate) fn finish_sync(
        &mut self,
        synced: RegistrySyncResult,
        clients: &HashMap<u64, ClientState>,
    ) {
        self.cache = Some(synced.cache);
        let delta = synced.delta;
        if synced.is_initial {
            self.initialized = true;
            if self.revision == 0 {
                self.revision = 1;
            }
        } else if !delta.changed.is_empty()
            || !delta.removed.is_empty()
            || !delta.unreadable.is_empty()
        {
            self.revision += 1;
            let msg = Message::Registry {
                revision: self.revision,
                full: false,
                changed: delta.changed.into_values().collect(),
                removed: delta.removed.into_iter().collect(),
                unreadable: unreadable_list(&delta.unreadable),
            };
            for &conn_id in &self.subscribers {
                if let Some(client) = clients.get(&conn_id) {
                    (client.send)(msg.clone());
                }
            }
        }

        // Deliver initial full snapshots to any clients waiting on `SubscribeProfile`.
        let pending = std::mem::take(&mut self.pending_subscribers);
        if !pending.is_empty() {
            let full_msg = self.snapshot_message();
            for (conn_id, done_tx) in pending {
                if let Some(client) = clients.get(&conn_id) {
                    self.subscribers.insert(conn_id);
                    (client.send)(full_msg.clone());
                }
                let _ = done_tx.send(());
            }
        }
    }
}

fn unreadable_list(unreadable: &BTreeMap<Subject, String>) -> Vec<Unreadable> {
    let list = unreadable.iter().map(|(&subject, why)| Unreadable {
        subject,
        why: why.clone(),
    });
    list.collect()
}

pub(crate) fn maybe_start_registry_sync<'a>(
    agent: &'a Agent,
    registry: &mut ProfileRegistry,
    registry_sync: &mut Option<RegistrySyncFuture<'a>>,
) {
    if registry_sync.is_some() {
        return;
    }
    if !registry.initialized {
        if !registry.pending_subscribers.is_empty() {
            registry.queued_changes = SessionChanges::default();
            *registry_sync = Some(load_initial_registry(agent).boxed_local());
        }
        return;
    }
    if (!registry.subscribers.is_empty() || !registry.pending_subscribers.is_empty())
        && registry.has_queued_changes()
    {
        let cache = registry.cache.take().unwrap_or_default();
        let changes = std::mem::take(&mut registry.queued_changes);
        *registry_sync = Some(sync_incremental_registry(agent, cache, changes).boxed_local());
    }
}

#[derive(Default)]
struct ConvDirtyFlags {
    full: bool,
    live: bool,
    settings: bool,
    actor: bool,
    entry: bool,
}

/// Builds the full initial profile registry asynchronously while yielding periodically so streaming
/// chats and `Ping` stay responsive even with thousands of archived chats.
async fn load_initial_registry(agent: &Agent) -> Result<RegistrySyncResult, SessionError> {
    let mut cache = RegistryCache::default();
    let mut roots = Vec::new();
    let mut cursor = None;

    loop {
        let page = agent
            .session()
            .read(move |records| {
                records.scan_conversations(ConversationQuery::default(), 64, cursor)
            })
            .await?;
        for conv in page.items {
            if conv.owner.is_none() {
                roots.push(conv.id);
            }
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
        yield_now(agent).await;
    }

    // Nobody hears of the first load as a change. Subscribers get a snapshot of the cache.
    let mut delta = Delta::default();
    let mut processed = 0usize;

    for root in roots {
        cache.root_of_conv.insert(root, root);
        let reg = match agent.session().snapshot::<Registry>(root).await {
            Ok(reg) => reg.unwrap_or_default(),
            Err(SessionError::Rejected(why)) => {
                cache.mark_unreadable(root, why, &mut delta);
                continue;
            }
            Err(fatal) => return Err(fatal),
        };
        let agent_entries: Vec<(ConversationId, AgentRecord)> = reg
            .agents
            .iter()
            .map(|(&id, rec)| (id, rec.clone()))
            .collect();
        let root_archived = reg.root_archived;
        cache.registries.insert(root, reg);

        let refreshed =
            refresh_root_work(agent, root, root_archived, None, &mut cache, &mut delta).await;
        cache.note_unreadable(root, refreshed, &mut delta)?;
        processed += 1;
        if processed.is_multiple_of(REGISTRY_YIELD_EVERY) {
            yield_now(agent).await;
        }

        for (agent_id, rec) in agent_entries {
            if !exists(agent, agent_id).await? {
                continue;
            }
            cache.root_of_conv.insert(agent_id, root);
            let refreshed =
                refresh_agent_work(agent, root, agent_id, &rec, None, &mut cache, &mut delta).await;
            cache.note_unreadable(agent_id, refreshed, &mut delta)?;
            processed += 1;
            if processed.is_multiple_of(REGISTRY_YIELD_EVERY) {
                yield_now(agent).await;
            }
        }
    }

    Ok(RegistrySyncResult {
        cache,
        is_initial: true,
        delta,
    })
}

async fn exists(agent: &Agent, id: ConversationId) -> Result<bool, SessionError> {
    let found = agent
        .session()
        .read(move |records| records.conversation(id))
        .await?;
    Ok(found.is_some())
}

/// Applies only the durable changes reported by `SessionChanges` to `cache`, avoiding full-DB
/// scans and whole-tree rebuilds. Only diffs a tree's `Registry` when its `Registry` document
/// changed, and even then only refreshes the specific agents whose records changed.
async fn sync_incremental_registry(
    agent: &Agent,
    mut cache: RegistryCache,
    changes: SessionChanges,
) -> Result<RegistrySyncResult, SessionError> {
    let mut delta = Delta::default();
    let mut pruned = BTreeSet::new();
    let mut registry_check_roots = BTreeSet::new();
    let mut dirty: BTreeMap<ConversationId, ConvDirtyFlags> = BTreeMap::new();
    let mut ops = 0usize;

    // 1. Handle created and pruned conversations directly by ID.
    for conv_id in changes.conversations {
        let rec = agent
            .session()
            .read(move |records| records.conversation(conv_id))
            .await?;
        match rec {
            None => {
                pruned.insert(conv_id);
                cache.remove_conversation(conv_id, &mut delta);
            }
            Some(conv) if conv.owner.is_none() => {
                cache.root_of_conv.insert(conv_id, conv_id);
                registry_check_roots.insert(conv_id);
                dirty.entry(conv_id).or_default().full = true;
            }
            Some(_) => {
                let root = match resolve_root(agent, &mut cache, conv_id).await {
                    Ok(root) => root,
                    Err(SessionError::Rejected(why)) => {
                        cache.mark_unreadable(conv_id, why, &mut delta);
                        continue;
                    }
                    Err(fatal) => return Err(fatal),
                };
                registry_check_roots.insert(root);
                dirty.entry(conv_id).or_default().full = true;
            }
        }
        ops += 1;
        if ops.is_multiple_of(REGISTRY_YIELD_EVERY) {
            yield_now(agent).await;
        }
    }

    // 2. Categorize watched document changes and entry appends.
    for conv_id in changes.entries {
        if !pruned.contains(&conv_id) {
            dirty.entry(conv_id).or_default().entry = true;
        }
    }
    for (conv_id, kind) in changes.documents {
        if pruned.contains(&conv_id) {
            continue;
        }
        match kind.as_str() {
            k if k == Registry::KIND => {
                registry_check_roots.insert(conv_id);
            }
            k if k == Live::KIND => {
                dirty.entry(conv_id).or_default().live = true;
            }
            k if k == Settings::KIND => {
                dirty.entry(conv_id).or_default().settings = true;
            }
            k if k == MainActor::KIND => {
                dirty.entry(conv_id).or_default().actor = true;
            }
            _ => {}
        }
    }

    // 3. Diff only the roots whose `Registry` document changed (refreshing only changed agents).
    for root_id in registry_check_roots {
        if pruned.contains(&root_id) {
            continue;
        }
        if !exists(agent, root_id).await? {
            pruned.insert(root_id);
            cache.remove_conversation(root_id, &mut delta);
            continue;
        }
        let new_reg = match agent.session().snapshot::<Registry>(root_id).await {
            Ok(reg) => reg.unwrap_or_default(),
            Err(SessionError::Rejected(why)) => {
                cache.registries.remove(&root_id);
                cache.mark_unreadable(root_id, why, &mut delta);
                continue;
            }
            Err(fatal) => return Err(fatal),
        };
        let old_reg = cache.registries.get(&root_id);
        if old_reg.is_none_or(|old| old.root_archived != new_reg.root_archived) {
            dirty.entry(root_id).or_default().full = true;
        }
        for (&agent_id, rec) in &new_reg.agents {
            if old_reg.and_then(|old| old.agents.get(&agent_id)) != Some(rec) {
                cache.root_of_conv.insert(agent_id, root_id);
                if !pruned.contains(&agent_id) {
                    dirty.entry(agent_id).or_default().full = true;
                }
            }
        }
        if let Some(old) = old_reg {
            let disappeared: Vec<ConversationId> = old
                .agents
                .keys()
                .copied()
                .filter(|id| !new_reg.agents.contains_key(id))
                .collect();
            for agent_id in disappeared {
                cache.remove_conversation(agent_id, &mut delta);
            }
        }
        cache.registries.insert(root_id, new_reg);
        ops += 1;
        if ops.is_multiple_of(REGISTRY_YIELD_EVERY) {
            yield_now(agent).await;
        }
    }

    // 4. Refresh ONLY the specific conversations that changed, using cached state where valid.
    for (conv_id, flags) in dirty {
        if pruned.contains(&conv_id) {
            continue;
        }
        let sub = Subject::Conversation {
            conversation: conv_id,
        };
        let existing_work = cache.works.get(&sub).cloned();

        // Fast path A: entry-only append on an already-known conversation -> 1 SQLite row read.
        if let Some(mut work) = existing_work.clone()
            && !flags.full
            && !flags.live
            && !flags.settings
            && !flags.actor
            && flags.entry
        {
            match latest_conversation_entry(agent, conv_id).await {
                Ok(last_entry) => {
                    work.last_entry = last_entry;
                    cache.upsert_work(work, &mut delta);
                }
                Err(SessionError::Rejected(why)) => {
                    cache.mark_unreadable(conv_id, why, &mut delta);
                }
                Err(fatal) => return Err(fatal),
            }
            ops += 1;
            if ops.is_multiple_of(REGISTRY_YIELD_EVERY) {
                yield_now(agent).await;
            }
            continue;
        }

        // Verify existence only when the conversation isn't already known in `cache.works`.
        if existing_work.is_none() && !exists(agent, conv_id).await? {
            cache.remove_conversation(conv_id, &mut delta);
            continue;
        }

        let root = match resolve_root(agent, &mut cache, conv_id).await {
            Ok(root) => root,
            Err(SessionError::Rejected(why)) => {
                cache.mark_unreadable(conv_id, why, &mut delta);
                continue;
            }
            Err(fatal) => return Err(fatal),
        };

        // Reuse cached `last_entry` when neither `entry` nor `full` (creation) changed it.
        let keep_last_entry = if !flags.entry && !flags.full {
            existing_work.as_ref().map(|w| w.last_entry)
        } else {
            None
        };

        // A tree whose `Registry` cannot be read waits for the next change of that document.
        let Some(reg) = cache.registries.get(&root) else {
            continue;
        };
        let refreshed = if conv_id == root {
            let root_archived = reg.root_archived;
            refresh_root_work(
                agent,
                root,
                root_archived,
                keep_last_entry,
                &mut cache,
                &mut delta,
            )
            .await
        } else if let Some(rec) = reg.agents.get(&conv_id).cloned() {
            refresh_agent_work(
                agent,
                root,
                conv_id,
                &rec,
                keep_last_entry,
                &mut cache,
                &mut delta,
            )
            .await
        } else {
            Ok(())
        };
        cache.note_unreadable(conv_id, refreshed, &mut delta)?;
        ops += 1;
        if ops.is_multiple_of(REGISTRY_YIELD_EVERY) {
            yield_now(agent).await;
        }
    }

    Ok(RegistrySyncResult {
        cache,
        is_initial: false,
        delta,
    })
}

async fn resolve_root(
    agent: &Agent,
    cache: &mut RegistryCache,
    conv_id: ConversationId,
) -> Result<ConversationId, SessionError> {
    if let Some(&root) = cache.root_of_conv.get(&conv_id) {
        return Ok(root);
    }
    let root = agent.root_of(conv_id).await?;
    cache.root_of_conv.insert(conv_id, root);
    Ok(root)
}

async fn refresh_root_work(
    agent: &Agent,
    root: ConversationId,
    root_archived: bool,
    cached_last_entry: Option<Option<EntryId>>,
    cache: &mut RegistryCache,
    delta: &mut Delta,
) -> Result<(), SessionError> {
    let live = agent
        .session()
        .snapshot::<Live>(root)
        .await?
        .unwrap_or_default();
    let settings = agent.conversation(root).settings().await?;
    let main_session = agent.main_actor(root).await?.map(|a: MainActor| a.session);
    let last_entry = match cached_last_entry {
        Some(cached) => cached,
        None => latest_conversation_entry(agent, root).await?,
    };
    let work = work_for_conversation(
        Subject::Conversation { conversation: root },
        root,
        root,
        main_session,
        None,
        "main".into(),
        root_archived,
        None,
        &live,
        &settings,
        last_entry,
    );
    cache.upsert_work(work, delta);
    cache.sync_programs_for_conv(root, root, &live.programs, delta);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn refresh_agent_work(
    agent: &Agent,
    root: ConversationId,
    id: ConversationId,
    rec: &AgentRecord,
    cached_last_entry: Option<Option<EntryId>>,
    cache: &mut RegistryCache,
    delta: &mut Delta,
) -> Result<(), SessionError> {
    let live = agent
        .session()
        .snapshot::<Live>(id)
        .await?
        .unwrap_or_default();
    let settings = agent.conversation(id).settings().await?;
    let last_entry = match cached_last_entry {
        Some(cached) => cached,
        None => latest_conversation_entry(agent, id).await?,
    };
    let work = work_for_registered_agent(root, id, rec, &live, &settings, last_entry);
    cache.upsert_work(work, delta);
    cache.sync_programs_for_conv(root, id, &live.programs, delta);
    Ok(())
}

/// Latest durable conversation-owned entry ID on `conv_id` (matching `Frame::Position.after`).
/// Uses a fast 1-row scan first so archived/normal chats avoid reading 16 full entry payloads.
async fn latest_conversation_entry(
    agent: &Agent,
    conv_id: ConversationId,
) -> Result<Option<EntryId>, SessionError> {
    let mut cursor = None;
    let mut page_size = 1;
    loop {
        let query = EntryQuery {
            conversation: conv_id,
            oldest: None,
            newest: None,
            order: Some(ScanOrder::Descending),
        };
        let page = agent
            .session()
            .read(move |records| records.scan_entries(query, page_size, cursor))
            .await?;
        for entry in page.items {
            if !is_program_owned(&entry) {
                return Ok(Some(entry.id));
            }
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
        page_size = 16;
    }
    Ok(None)
}

fn work_for_registered_agent(
    root: ConversationId,
    id: ConversationId,
    rec: &AgentRecord,
    live: &Live,
    settings: &Settings,
    last_entry: Option<EntryId>,
) -> Work {
    let (session, bind_override) = match &rec.binding {
        AgentBindingState::Pending { request, .. } => (
            None,
            Some((WorkPhase::Binding, Some(request.clone()), None)),
        ),
        AgentBindingState::Bound { session, .. } => (session.clone(), None),
        AgentBindingState::Refused { reason } => {
            (None, Some((WorkPhase::Refused, None, Some(reason.clone()))))
        }
    };
    let origin = origin_of(rec);
    work_for_conversation(
        Subject::Conversation { conversation: id },
        root,
        rec.parent,
        session,
        origin,
        rec.name.clone(),
        rec.archived,
        bind_override,
        live,
        settings,
        last_entry,
    )
}

#[allow(clippy::too_many_arguments)]
fn work_for_conversation(
    subject: Subject,
    root: ConversationId,
    owner: ConversationId,
    session: Option<String>,
    origin: Option<WorkOrigin>,
    title: String,
    archived: bool,
    binding_state: Option<(WorkPhase, Option<String>, Option<String>)>,
    live: &Live,
    settings: &Settings,
    last_entry: Option<EntryId>,
) -> Work {
    let holds: Vec<HoldRef> = match &live.run {
        Some(run) => live
            .tools
            .iter()
            .filter(|slot| slot.status == SlotStatus::Asking)
            .map(|slot| HoldRef {
                call: call_id(run.task, &slot.call),
                task: slot.task,
            })
            .collect(),
        None => Vec::new(),
    };
    let run = live.run.as_ref().map(|r| r.origin.unwrap_or(r.task));
    let (model, effort) = match live.run.as_ref().and_then(|r| r.frozen.as_ref()) {
        Some(frozen) => (
            frozen.model.as_ref().map(ToString::to_string),
            frozen.effort.clone(),
        ),
        None => (
            settings.model.as_ref().map(ToString::to_string),
            settings.effort.clone(),
        ),
    };
    let (phase, bind_request, error) = if let Some((p, req, err)) = binding_state {
        (p, req, err)
    } else if !holds.is_empty() {
        (WorkPhase::Asking, None, None)
    } else if live.run.is_some() {
        (WorkPhase::Working, None, None)
    } else if archived {
        (WorkPhase::Archived, None, None)
    } else if let Some(failure) = &live.failure {
        (WorkPhase::Failed, None, failure.detail.clone())
    } else {
        (WorkPhase::Idle, None, None)
    };
    Work {
        subject,
        root,
        session,
        owner,
        origin,
        title,
        phase,
        run,
        archived,
        model,
        effort,
        holds,
        error,
        bind_request,
        last_entry,
    }
}

fn work_for_program(root: ConversationId, owner: ConversationId, prog: &LiveProgram) -> Work {
    let mut holds = Vec::new();
    if prog.status == SlotStatus::Asking {
        holds.push(HoldRef {
            call: call_id(prog.generation, &prog.call),
            task: prog.task,
        });
    }
    for slot in &prog.slots {
        if slot.status == SlotStatus::Asking {
            holds.push(HoldRef {
                call: call_id(prog.generation, &slot.call),
                task: slot.task,
            });
        }
    }
    let phase = if !holds.is_empty() {
        WorkPhase::Asking
    } else {
        match prog.state {
            ProgramState::Foreground => WorkPhase::Foreground,
            ProgramState::Background => WorkPhase::Background,
        }
    };
    let title = prog.description.clone().unwrap_or_else(|| {
        if prog.name == "codemode" {
            "code mode program".into()
        } else {
            format!("{} program", prog.name)
        }
    });
    Work {
        subject: Subject::Program { program: prog.task },
        root,
        session: None,
        owner,
        origin: Some(WorkOrigin {
            generation: prog.generation,
            call: prog.call.clone(),
            program: None,
        }),
        title,
        phase,
        run: Some(prog.task),
        archived: false,
        model: None,
        effort: None,
        holds,
        error: None,
        bind_request: None,
        last_entry: None,
    }
}

fn origin_of(rec: &AgentRecord) -> Option<WorkOrigin> {
    Some(WorkOrigin {
        generation: rec.origin_generation?,
        call: rec.origin_call.clone()?,
        program: rec.origin_program,
    })
}
