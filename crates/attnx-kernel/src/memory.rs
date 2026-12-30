use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::Bound::{Excluded, Unbounded};

use futures::FutureExt;
use futures::future::ready;

use crate::batch::{
    Actions, Batch, Change, CheckState, Content, Refusal, Write, actions, claim, copied, replay,
};
use crate::ids::{
    ConversationId, DocumentId, EntryId, MAX_NUMBER, RawId, Seq, SubmissionId, TaskId,
};
use crate::records::{
    ConversationRecord, DocumentAddress, DocumentRecord, EntryRecord, Point, Scope,
    SubmissionRecord, TaskRecord, TaskState,
};
use crate::storage::{
    Call, ConversationQuery, Cursor, DocumentQuery, EntryQuery, Page, PruneOutcome, PruneRequest,
    Records, ScanOrder, ScanStart, Storage, StorageError, Stored, StoredDocument, StoredEntry,
    SubmissionQuery, TaskQuery,
};

/// Keeps a session in memory. Nothing survives it.
pub struct MemoryStorage(RefCell<Option<State>>);

struct State {
    initialized: bool,
    next_id: u64,
    next_seq: u64,
    check: CheckState,
    conversations: BTreeMap<ConversationId, ConversationRecord>,
    prunable: BTreeSet<ConversationId>,
    entries: BTreeMap<EntryId, StoredEntry>,
    entries_of: HashMap<ConversationId, BTreeSet<EntryId>>,
    tasks: BTreeMap<TaskId, TaskRecord>,
    submissions: BTreeMap<SubmissionId, SubmissionRecord>,
    requests: HashMap<(ConversationId, String), SubmissionId>,
    documents_in: HashMap<Scope, BTreeSet<DocumentId>>,
    lives: HashMap<DocumentAddress, Vec<DocumentId>>,
    contents: HashMap<DocumentId, Vec<(Seq, Content)>>,
}

impl Default for MemoryStorage {
    fn default() -> Self {
        MemoryStorage(RefCell::new(Some(State {
            initialized: false,
            next_id: 2,
            next_seq: 1,
            check: CheckState::default(),
            conversations: BTreeMap::new(),
            prunable: BTreeSet::new(),
            entries: BTreeMap::new(),
            entries_of: HashMap::new(),
            tasks: BTreeMap::new(),
            submissions: BTreeMap::new(),
            requests: HashMap::new(),
            documents_in: HashMap::new(),
            lives: HashMap::new(),
            contents: HashMap::new(),
        })))
    }
}

impl MemoryStorage {
    fn with<T>(
        &self,
        use_state: impl FnOnce(&mut State) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        match self.0.borrow_mut().as_mut() {
            Some(state) => use_state(state),
            None => Err(StorageError::Failed("the storage is closed".into())),
        }
    }

    fn read<'a, T: 'a>(&self, read: impl FnOnce(&State) -> Result<T, StorageError>) -> Call<'a, T> {
        ready(self.with(|state| read(state))).boxed_local()
    }
}

impl Storage for MemoryStorage {
    fn commit<'a>(&'a self, batches: &'a [Batch]) -> Call<'a, Stored> {
        let stored = self.with(|state| {
            let mut stored = Stored {
                seqs: Vec::with_capacity(batches.len()),
                refused: None,
            };
            for batch in batches {
                match state.commit(batch) {
                    Ok(seq) => stored.seqs.push(seq),
                    Err(refusal) => {
                        stored.refused = Some(refusal);
                        break;
                    }
                }
            }
            Ok(stored)
        });
        ready(stored).boxed_local()
    }

    fn prune<'a>(&'a self, request: &'a PruneRequest) -> Call<'a, PruneOutcome> {
        ready(self.with(|state| Ok(state.prune(request)))).boxed_local()
    }

    fn mint_id(&self) -> Call<'_, RawId> {
        ready(self.with(|state| {
            if state.next_id > MAX_NUMBER {
                return Err(StorageError::Failed("the ID space is exhausted".into()));
            }
            let id = RawId(state.next_id);
            state.next_id += 1;
            Ok(id)
        }))
        .boxed_local()
    }

    fn close(&self) -> Result<(), StorageError> {
        self.0.borrow_mut().take();
        Ok(())
    }
}

impl Records for MemoryStorage {
    fn session_initialized(&self) -> Call<'_, bool> {
        self.read(|state| Ok(state.initialized))
    }

    fn conversation(&self, id: ConversationId) -> Call<'_, Option<ConversationRecord>> {
        self.read(|state| Ok(state.conversations.get(&id).cloned()))
    }

    fn scan_conversations(
        &self,
        query: ConversationQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<ConversationRecord>> {
        self.read(|state| {
            let start = ScanStart::new(query.order, cursor, ScanOrder::Ascending)?;
            Ok(scan(&state.conversations, start, limit, |record| {
                let owner = record.owner;
                query
                    .owner_conversation
                    .is_none_or(|id| owner.is_some_and(|owner| owner.conversation_id == id))
                    && query
                        .owner_task
                        .is_none_or(|id| owner.is_some_and(|owner| owner.task_id == id))
            }))
        })
    }

    fn entry(&self, id: EntryId) -> Call<'_, Option<StoredEntry>> {
        self.read(|state| Ok(state.entries.get(&id).cloned()))
    }

    fn visible_entry(
        &self,
        conversation: ConversationId,
        id: EntryId,
    ) -> Call<'_, Option<StoredEntry>> {
        self.read(|state| {
            let segments = state.segments(conversation, Some(id), Some(id))?;
            Ok(state.entries.get(&id).cloned().filter(|stored| {
                segments
                    .iter()
                    .any(|segment| segment.conversation == stored.entry.conversation_id)
            }))
        })
    }

    fn latest_head_marker(
        &self,
        conversation: ConversationId,
        cutoff: Option<EntryId>,
    ) -> Call<'_, Option<EntryRecord>> {
        self.read(|state| {
            let segments = state.segments(conversation, None, cutoff)?;
            Ok(state
                .visible(&segments, None, ScanOrder::Descending)
                .find(|entry| entry.head.is_some())
                .cloned())
        })
    }

    fn scan_entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<EntryRecord>> {
        self.read(|state| {
            let start = ScanStart::new(query.order, cursor, ScanOrder::Descending)?;
            let (mut oldest, mut newest) = (query.oldest, query.newest);
            match (start.order, start.after) {
                (_, None) => {}
                (ScanOrder::Ascending, Some(RawId(after))) => {
                    oldest = oldest.max(Some(EntryId(after + 1)));
                }
                (ScanOrder::Descending, Some(RawId(after))) => {
                    let below = EntryId(after.saturating_sub(1));
                    newest = Some(newest.map_or(below, |newest| newest.min(below)));
                }
            }
            let segments = state.segments(query.conversation, oldest, newest)?;
            let found = state.visible(&segments, oldest, start.order).cloned();
            Ok(Page::collect(found, limit, start.order, |entry| {
                entry.id.into()
            }))
        })
    }

    fn task(&self, id: TaskId) -> Call<'_, Option<TaskRecord>> {
        self.read(|state| Ok(state.tasks.get(&id).cloned()))
    }

    fn scan_tasks(
        &self,
        query: TaskQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<TaskRecord>> {
        self.read(|state| {
            let start = ScanStart::new(query.order, cursor, ScanOrder::Ascending)?;
            Ok(scan(&state.tasks, start, limit, |task| {
                query
                    .conversation
                    .is_none_or(|id| task.conversation_id == id)
                    && query.kind.as_ref().is_none_or(|kind| task.kind == *kind)
                    && query
                        .status
                        .is_none_or(|status| task.state.status() == status)
                    && query
                        .abort_requested
                        .is_none_or(|asked| task.abort_requested == asked)
                    && query
                        .background
                        .is_none_or(|background| task.background == background)
            }))
        })
    }

    fn submission(&self, id: SubmissionId) -> Call<'_, Option<SubmissionRecord>> {
        self.read(|state| Ok(state.submissions.get(&id).cloned()))
    }

    fn submission_by_request(
        &self,
        conversation: ConversationId,
        request_id: &str,
    ) -> Call<'_, Option<SubmissionRecord>> {
        self.read(|state| {
            let id = state.requests.get(&(conversation, request_id.to_owned()));
            Ok(id.and_then(|id| state.submissions.get(id)).cloned())
        })
    }

    fn scan_submissions(
        &self,
        query: SubmissionQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<SubmissionRecord>> {
        self.read(|state| {
            let start = ScanStart::new(query.order, cursor, ScanOrder::Ascending)?;
            Ok(scan(&state.submissions, start, limit, |submission| {
                query
                    .conversation
                    .is_none_or(|id| submission.conversation_id == id)
                    && query
                        .status
                        .is_none_or(|status| submission.status() == status)
            }))
        })
    }

    fn find_document(
        &self,
        address: &DocumentAddress,
        at: Point,
    ) -> Call<'_, Option<DocumentRecord>> {
        self.read(|state| {
            let lives = state.lives.get(address).into_iter().flatten();
            Ok(lives
                .map(|id| &state.check.documents[id])
                .find(|record| record.alive_at(at))
                .cloned())
        })
    }

    fn document(&self, id: DocumentId, at: Point) -> Call<'_, Option<StoredDocument>> {
        self.read(|state| state.document(id, at))
    }

    fn scan_documents(
        &self,
        query: DocumentQuery,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Call<'_, Page<DocumentRecord>> {
        self.read(|state| {
            let start = ScanStart::new(None, cursor, ScanOrder::Ascending)?;
            let after = start
                .after
                .map_or(Unbounded, |id| Excluded(DocumentId::from(id)));
            let found = state
                .documents_in
                .get(&query.scope)
                .into_iter()
                .flat_map(|ids| ids.range::<DocumentId, _>((after, Unbounded)))
                .map(|id| &state.check.documents[id])
                .filter(|record| record.alive_at(query.at))
                .filter(|record| {
                    let kind = query.kind.as_ref();
                    kind.is_none_or(|kind| record.document.kind == *kind)
                })
                .cloned();
            Ok(Page::collect(found, limit, start.order, |record| {
                record.document.id.into()
            }))
        })
    }
}

/// The part of a conversation's history that one conversation in its fork chain holds.
struct Segment {
    conversation: ConversationId,
    newest: Option<EntryId>,
}

impl State {
    fn prune(&mut self, request: &PruneRequest) -> PruneOutcome {
        let mut outcome = PruneOutcome::default();

        let mut seen_docs = BTreeSet::new();
        for &doc_id in &request.documents {
            if seen_docs.insert(doc_id) && self.delete_document(doc_id) {
                outcome.deleted_documents.push(doc_id);
            }
        }

        let busy: BTreeSet<ConversationId> = request.busy_conversations.iter().copied().collect();

        // Always mark every requested, existing conversation so busy or parent chats are retried
        // on later prunes instead of being forgotten.
        for &id in &request.conversations {
            if self.conversations.contains_key(&id) {
                self.prunable.insert(id);
            }
        }

        // Retry every conversation currently marked prunable (newly requested or deferred earlier).
        let mut queue: VecDeque<ConversationId> = self.prunable.iter().copied().collect();
        while let Some(id) = queue.pop_front() {
            if !self.prunable.contains(&id)
                || !self.conversations.contains_key(&id)
                || busy.contains(&id)
                || self.has_live_tasks(id)
                || self.has_child_conversation(id)
            {
                continue;
            }
            let (parent_id, owner_id) = {
                let record = &self.conversations[&id];
                (
                    record.parent.map(|p| p.conversation_id),
                    record.owner.map(|o| o.conversation_id),
                )
            };
            self.delete_conversation(id);
            outcome.deleted_conversations.push(id);
            if let Some(parent_id) = parent_id {
                queue.push_back(parent_id);
            }
            if let Some(owner_id) = owner_id
                && Some(owner_id) != parent_id
            {
                queue.push_back(owner_id);
            }
        }

        outcome.deferred_conversations = self
            .prunable
            .iter()
            .copied()
            .filter(|id| self.conversations.contains_key(id))
            .collect();

        outcome
    }

    fn has_live_tasks(&self, id: ConversationId) -> bool {
        self.tasks.values().any(|task| {
            task.conversation_id == id && !matches!(task.state, TaskState::Terminal { .. })
        })
    }

    fn has_child_conversation(&self, id: ConversationId) -> bool {
        self.conversations.values().any(|record| {
            record.parent.is_some_and(|p| p.conversation_id == id)
                || record.owner.is_some_and(|o| o.conversation_id == id)
        })
    }

    fn delete_document(&mut self, id: DocumentId) -> bool {
        let Some(record) = self.check.documents.remove(&id) else {
            return false;
        };
        let address = record.document.address();
        let scope = record.document.lifetime.scope();
        self.check.versions.remove(&id);
        if self.check.current.get(&address) == Some(&id) {
            self.check.current.remove(&address);
        }
        self.check.claimed.remove(&id.into());
        self.contents.remove(&id);
        if let Some(ids) = self.documents_in.get_mut(&scope) {
            ids.remove(&id);
            if ids.is_empty() {
                self.documents_in.remove(&scope);
            }
        }
        if let Some(lives) = self.lives.get_mut(&address) {
            lives.retain(|&doc_id| doc_id != id);
            if lives.is_empty() {
                self.lives.remove(&address);
            }
        }
        true
    }

    fn delete_conversation(&mut self, id: ConversationId) {
        self.conversations.remove(&id);
        self.prunable.remove(&id);
        self.check.claimed.remove(&id.into());

        if let Some(entry_ids) = self.entries_of.remove(&id) {
            for entry_id in entry_ids {
                self.entries.remove(&entry_id);
                self.check.claimed.remove(&entry_id.into());
            }
        }

        let task_ids: Vec<TaskId> = self
            .tasks
            .iter()
            .filter(|(_, task)| task.conversation_id == id)
            .map(|(&task_id, _)| task_id)
            .collect();
        for task_id in task_ids {
            let scope = Scope::Task { task_id };
            if let Some(doc_ids) = self.documents_in.get(&scope).cloned() {
                for doc_id in doc_ids {
                    self.delete_document(doc_id);
                }
            }
            self.tasks.remove(&task_id);
            self.check.claimed.remove(&task_id.into());
        }

        let sub_ids: Vec<SubmissionId> = self
            .submissions
            .iter()
            .filter(|(_, sub)| sub.conversation_id == id)
            .map(|(&sub_id, _)| sub_id)
            .collect();
        for sub_id in sub_ids {
            if let Some(sub) = self.submissions.remove(&sub_id)
                && let Some(req) = sub.request_id
            {
                self.requests.remove(&(id, req));
            }
            self.check.claimed.remove(&sub_id.into());
        }

        let conv_scope = Scope::Conversation {
            conversation_id: id,
        };
        if let Some(doc_ids) = self.documents_in.get(&conv_scope).cloned() {
            for doc_id in doc_ids {
                self.delete_document(doc_id);
            }
        }
    }

    fn commit(&mut self, batch: &Batch) -> Result<Seq, Refusal> {
        let mut actions = actions(batch)?;
        self.check.check(batch, &actions)?;
        for action in actions.values_mut() {
            if let Some(Change::Copy(document, source, at)) = action.change {
                let base = copied(document, source, self.document(source, at))?;
                action.change = Some(Change::Create(document, std::borrow::Cow::Owned(base)));
            }
        }
        let seq = Seq(self.next_seq);
        self.next_seq += 1;
        self.check.apply(batch, &actions, seq);
        for write in batch {
            if let Some((RawId(id), _)) = claim(write) {
                self.next_id = self.next_id.max(id + 1);
            }
            self.write_record(write, seq);
        }
        self.write_documents(actions, seq);
        Ok(seq)
    }

    fn write_record(&mut self, write: &Write, seq: Seq) {
        match write {
            Write::Conversation(record) => {
                self.initialized = true;
                self.conversations.insert(record.id, record.clone());
            }
            Write::Entry(record) => {
                let ids = self.entries_of.entry(record.conversation_id).or_default();
                ids.insert(record.id);
                let stored = StoredEntry {
                    entry: record.clone(),
                    commit_seq: seq,
                };
                self.entries.insert(record.id, stored);
            }
            Write::Task(record) => {
                self.tasks.insert(record.id, TaskRecord::clone(record));
            }
            Write::Submission(record) => {
                if let Some(request) = &record.request_id {
                    let key = (record.conversation_id, request.clone());
                    self.requests.insert(key, record.id);
                }
                self.submissions.insert(record.id, record.clone());
            }
            Write::CreateDocument(..)
            | Write::CopyDocument { .. }
            | Write::ChangeDocument(..)
            | Write::RetireDocument(_) => {}
        }
    }

    fn write_documents(&mut self, actions: Actions<'_>, seq: Seq) {
        for (id, action) in actions {
            let keeps_history = self.check.documents[&id].document.lifetime.keeps_history();
            let contents = self.contents.entry(id).or_default();
            let content = match action.change {
                Some(Change::Create(document, base)) => {
                    let lives = self.lives.entry(document.address()).or_default();
                    lives.push(id);
                    let scope = document.lifetime.scope();
                    self.documents_in.entry(scope).or_default().insert(id);
                    Some(Content::Base(base.into_owned()))
                }
                Some(Change::Content(content)) => Some(content.clone()),
                Some(Change::Copy(..)) | None => None,
            };
            if let Some(content) = content {
                if !keeps_history && matches!(content, Content::Base(_)) {
                    contents.clear();
                }
                contents.push((seq, content));
            }
            if action.retire && !keeps_history {
                self.contents.remove(&id);
            }
        }
    }

    fn document(&self, id: DocumentId, at: Point) -> Result<Option<StoredDocument>, StorageError> {
        let Some(record) = self.check.documents.get(&id) else {
            return Ok(None);
        };
        if at != Point::Current && !record.document.lifetime.keeps_history() {
            return Err(StorageError::Request(format!(
                "document {id} does not retain historical content"
            )));
        }
        if !record.alive_at(at) {
            return Ok(None);
        }
        let contents = self.contents.get(&id).map_or(&[][..], Vec::as_slice);
        let end = match at {
            Point::Current => contents.len(),
            Point::At(seq) => contents.partition_point(|(written, _)| *written <= seq),
        };
        let newest_base = contents[..end].iter().enumerate().rev().find_map(
            |(index, (_, content))| match content {
                Content::Base(base) => Some((index, base.clone())),
                Content::Delta { .. } => None,
            },
        );
        let Some((index, base)) = newest_base else {
            return Err(StorageError::Failed(format!("document {id} has no base")));
        };
        let changes = contents[index + 1..end]
            .iter()
            .map(|(_, change)| change.clone());
        replay(record.clone(), base, changes).map(Some)
    }

    /// The fork chain from the conversation back to the oldest one that can hold an entry at or
    /// after `oldest`.
    fn segments(
        &self,
        conversation: ConversationId,
        oldest: Option<EntryId>,
        newest: Option<EntryId>,
    ) -> Result<Vec<Segment>, StorageError> {
        let unknown = || StorageError::Request(format!("unknown conversation {conversation}"));
        let mut record = self.conversations.get(&conversation).ok_or_else(unknown)?;
        let mut newest = newest;
        let mut segments = Vec::new();
        loop {
            segments.push(Segment {
                conversation: record.id,
                newest,
            });
            let Some(parent) = record.parent else { break };
            let cap = newest.map_or(parent.at, |newest| newest.min(parent.at));
            if oldest.is_some_and(|oldest| cap < oldest) {
                break;
            }
            newest = Some(cap);
            record = self
                .conversations
                .get(&parent.conversation_id)
                .ok_or_else(unknown)?;
        }
        Ok(segments)
    }

    fn visible<'a>(
        &'a self,
        segments: &'a [Segment],
        oldest: Option<EntryId>,
        order: ScanOrder,
    ) -> Box<dyn Iterator<Item = &'a EntryRecord> + 'a> {
        let within = move |segment: &'a Segment| {
            let from = oldest.unwrap_or(EntryId(0));
            let to = segment.newest.unwrap_or(EntryId(MAX_NUMBER));
            let ids = self.entries_of.get(&segment.conversation);
            ids.into_iter()
                .filter(move |_| from <= to)
                .flat_map(move |ids| ids.range(from..=to))
        };
        let entry = |id: &EntryId| &self.entries[id].entry;
        match order {
            ScanOrder::Descending => Box::new(
                segments
                    .iter()
                    .flat_map(move |s| within(s).rev())
                    .map(entry),
            ),
            ScanOrder::Ascending => Box::new(segments.iter().rev().flat_map(within).map(entry)),
        }
    }
}

fn scan<K, V>(
    records: &BTreeMap<K, V>,
    start: ScanStart,
    limit: usize,
    keep: impl Fn(&V) -> bool,
) -> Page<V>
where
    K: Ord + Copy + From<RawId> + Into<RawId>,
    V: Clone,
{
    let after = start.after.map(K::from);
    let range = match start.order {
        ScanOrder::Ascending => records.range((after.map_or(Unbounded, Excluded), Unbounded)),
        ScanOrder::Descending => records.range((Unbounded, after.map_or(Unbounded, Excluded))),
    };
    let ordered: Box<dyn Iterator<Item = (&K, &V)>> = match start.order {
        ScanOrder::Ascending => Box::new(range),
        ScanOrder::Descending => Box::new(range.rev()),
    };
    let found = ordered
        .filter(|(_, record)| keep(record))
        .map(|(id, record)| (*id, record.clone()));
    let page = Page::collect(found, limit, start.order, |(id, _)| (*id).into());
    Page {
        items: page.items.into_iter().map(|(_, record)| record).collect(),
        next: page.next,
    }
}
