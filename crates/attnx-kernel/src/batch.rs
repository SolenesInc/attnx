use std::borrow::Cow;
use std::collections::{HashMap, hash_map::Entry};
use std::fmt;

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::delta::{self, Op};
use crate::ids::{DocumentId, RawId, Seq};
use crate::records::{
    ConversationRecord, DocumentAddress, DocumentRecord, EntryRecord, Lifetime, NewDocument, Point,
    SubmissionRecord, TaskRecord,
};
use crate::storage::{StorageError, StoredDocument};

/// The writes of one atomic commit.
pub type Batch = Vec<Write>;

#[derive(Clone, Debug, PartialEq)]
pub enum Write {
    Conversation(ConversationRecord),
    Entry(EntryRecord),
    /// Replaces the whole record.
    Task(Box<TaskRecord>),
    /// Replaces the whole record.
    Submission(SubmissionRecord),
    CreateDocument(NewDocument, Base),
    /// Starts a document with the value that another had before this batch.
    CopyDocument {
        document: NewDocument,
        source: DocumentId,
        at: Point,
    },
    ChangeDocument(DocumentId, Content),
    /// Takes effect after a change in the same batch, wherever the batch lists it.
    RetireDocument(DocumentId),
}

/// A document's complete value, as the definition with this version wrote it.
#[derive(Clone, Debug, PartialEq)]
pub struct Base {
    pub version: u32,
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Content {
    Base(Base),
    /// Changes to the value before it, which has the same version.
    Delta {
        version: u32,
        ops: Vec<Op>,
    },
}

impl Content {
    pub fn version(&self) -> u32 {
        match self {
            Content::Base(base) => base.version,
            Content::Delta { version, .. } => *version,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RecordKind {
    Conversation,
    Entry,
    Task,
    Submission,
    Document,
}

impl fmt::Display for RecordKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            RecordKind::Conversation => "conversation",
            RecordKind::Entry => "entry",
            RecordKind::Task => "task",
            RecordKind::Submission => "submission",
            RecordKind::Document => "document",
        })
    }
}

/// Why a batch was not stored. The storage still works.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("ID {0} already belongs to {1}")]
    IdTaken(RawId, RecordKind),
    #[error("ID {0} is written more than once")]
    IdRepeated(RawId),
    #[error("document {0} has more than one content command")]
    ContentRepeated(DocumentId),
    #[error("document {0} is retired more than once")]
    RetireRepeated(DocumentId),
    #[error("unknown document {0}")]
    UnknownDocument(DocumentId),
    #[error("document {0} is retired")]
    Retired(DocumentId),
    #[error("document {0}: a version transition requires a base")]
    VersionWithoutBase(DocumentId),
    #[error("document {0}: its address already has a current incarnation")]
    AddressTaken(DocumentId),
    #[error("document {0} is copied and changed in one batch")]
    SourceChanged(DocumentId),
    #[error("document {0} cannot be copied: {1}")]
    SourceUnreadable(DocumentId, String),
    #[error("document {0} does not match its copy")]
    SourceMismatch(DocumentId),
}

pub(crate) enum Change<'a> {
    Create(&'a NewDocument, Cow<'a, Base>),
    Copy(&'a NewDocument, DocumentId, Point),
    Content(&'a Content),
}

impl<'a> Change<'a> {
    pub fn created(&self) -> Option<&'a NewDocument> {
        match self {
            Change::Create(document, _) | Change::Copy(document, ..) => Some(document),
            Change::Content(_) => None,
        }
    }
}

/// All that one batch does to one document.
#[derive(Default)]
pub(crate) struct Action<'a> {
    pub change: Option<Change<'a>>,
    pub retire: bool,
}

pub(crate) type Actions<'a> = IndexMap<DocumentId, Action<'a>>;

pub(crate) fn actions(batch: &Batch) -> Result<Actions<'_>, Refusal> {
    let mut actions = Actions::new();
    for write in batch {
        let (id, change) = match write {
            Write::CreateDocument(document, base) => {
                (document.id, Change::Create(document, Cow::Borrowed(base)))
            }
            Write::CopyDocument {
                document,
                source,
                at,
            } => (document.id, Change::Copy(document, *source, *at)),
            Write::ChangeDocument(id, content) => (*id, Change::Content(content)),
            Write::RetireDocument(id) => {
                let action = actions.entry(*id).or_default();
                if std::mem::replace(&mut action.retire, true) {
                    return Err(Refusal::RetireRepeated(*id));
                }
                continue;
            }
            Write::Conversation(_) | Write::Entry(_) | Write::Task(_) | Write::Submission(_) => {
                continue;
            }
        };
        if actions
            .entry(id)
            .or_default()
            .change
            .replace(change)
            .is_some()
        {
            return Err(Refusal::ContentRepeated(id));
        }
    }
    Ok(actions)
}

pub(crate) fn claim(write: &Write) -> Option<(RawId, RecordKind)> {
    match write {
        Write::Conversation(record) => Some((record.id.into(), RecordKind::Conversation)),
        Write::Entry(record) => Some((record.id.into(), RecordKind::Entry)),
        Write::Task(record) => Some((record.id.into(), RecordKind::Task)),
        Write::Submission(record) => Some((record.id.into(), RecordKind::Submission)),
        Write::CreateDocument(document, _) | Write::CopyDocument { document, .. } => {
            Some((document.id.into(), RecordKind::Document))
        }
        Write::ChangeDocument(..) | Write::RetireDocument(_) => None,
    }
}

/// What the checks of a batch read. Memory storage holds it whole, and SQLite reads the part that
/// a call needs.
#[derive(Default)]
pub(crate) struct CheckState {
    pub claimed: HashMap<RawId, RecordKind>,
    pub documents: HashMap<DocumentId, DocumentRecord>,
    /// The version of each document's newest content.
    pub versions: HashMap<DocumentId, u32>,
    pub current: HashMap<DocumentAddress, DocumentId>,
}

impl CheckState {
    pub fn check(&self, batch: &Batch, actions: &Actions<'_>) -> Result<(), Refusal> {
        self.check_ids(batch)?;
        self.check_documents(actions)
    }

    fn check_ids(&self, batch: &Batch) -> Result<(), Refusal> {
        let mut claimed = HashMap::new();
        for (id, kind) in batch.iter().filter_map(claim) {
            let replaceable = matches!(kind, RecordKind::Task | RecordKind::Submission);
            if let Some(owner) = self.claimed.get(&id)
                && !(replaceable && *owner == kind)
            {
                return Err(Refusal::IdTaken(id, *owner));
            }
            if let Some(earlier) = claimed.insert(id, kind)
                && !(replaceable && earlier == kind)
            {
                return Err(Refusal::IdRepeated(id));
            }
        }
        Ok(())
    }

    fn check_documents(&self, actions: &Actions<'_>) -> Result<(), Refusal> {
        let mut living = HashMap::<DocumentAddress, (i32, DocumentId)>::new();
        for (id, action) in actions {
            let created = action.change.as_ref().and_then(Change::created);
            let address = match (created, self.documents.get(id)) {
                (Some(document), _) => document.address(),
                (None, None) => return Err(Refusal::UnknownDocument(*id)),
                (None, Some(record)) if record.retired_at.is_some() => {
                    return Err(Refusal::Retired(*id));
                }
                (None, Some(record)) => record.document.address(),
            };
            match &action.change {
                Some(Change::Copy(_, source, _)) if actions.contains_key(source) => {
                    return Err(Refusal::SourceChanged(*source));
                }
                Some(Change::Content(Content::Delta { version, .. }))
                    if self.versions.get(id) != Some(version) =>
                {
                    return Err(Refusal::VersionWithoutBase(*id));
                }
                _ => {}
            }
            let (count, newest) = match living.entry(address) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let now = i32::from(self.current.contains_key(entry.key()));
                    entry.insert((now, *id))
                }
            };
            match (created.is_some(), action.retire) {
                (true, false) => {
                    *count += 1;
                    *newest = *id;
                }
                (false, true) => *count -= 1,
                (true, true) | (false, false) => {}
            }
        }
        match living.into_values().find(|(count, _)| *count > 1) {
            Some((_, id)) => Err(Refusal::AddressTaken(id)),
            None => Ok(()),
        }
    }

    pub fn apply(&mut self, batch: &Batch, actions: &Actions<'_>, seq: Seq) {
        self.claimed.extend(batch.iter().filter_map(claim));
        for (id, action) in actions {
            if let Some(document) = action.change.as_ref().and_then(Change::created) {
                self.documents.insert(
                    *id,
                    DocumentRecord {
                        document: document.clone(),
                        created_at: seq,
                        retired_at: action.retire.then_some(seq),
                    },
                );
                if !action.retire {
                    self.current.insert(document.address(), *id);
                }
            } else if action.retire
                && let Some(record) = self.documents.get_mut(id)
            {
                record.retired_at = Some(seq);
                if let Entry::Occupied(current) = self.current.entry(record.document.address())
                    && current.get() == id
                {
                    current.remove();
                }
            }
            match &action.change {
                Some(Change::Create(_, base)) => {
                    self.versions.insert(*id, base.version);
                }
                Some(Change::Content(content)) => {
                    self.versions.insert(*id, content.version());
                }
                Some(Change::Copy(..)) | None => {}
            }
        }
    }
}

/// The value that a copy starts with.
pub(crate) fn copied(
    document: &NewDocument,
    source: DocumentId,
    found: Result<Option<StoredDocument>, StorageError>,
) -> Result<Base, Refusal> {
    let stored = found
        .map_err(|error| Refusal::SourceUnreadable(source, error.to_string()))?
        .ok_or_else(|| Refusal::SourceUnreadable(source, "it does not exist then".into()))?;
    let original = &stored.record.document;
    let same_history = matches!(
        (original.lifetime, document.lifetime),
        (Lifetime::Conversation(_, a), Lifetime::Conversation(_, b)) if a == b
    );
    if !same_history || original.kind != document.kind || original.key != document.key {
        return Err(Refusal::SourceMismatch(source));
    }
    Ok(Base {
        version: stored.version,
        value: stored.value,
    })
}

/// Builds a document's value from its newest base and the changes after it.
pub(crate) fn replay(
    record: DocumentRecord,
    base: Base,
    changes: impl IntoIterator<Item = Content>,
) -> Result<StoredDocument, StorageError> {
    let id = record.document.id;
    let mut stored = StoredDocument {
        record,
        version: base.version,
        value: base.value,
        deltas_since_base: 0,
    };
    for change in changes {
        match change {
            Content::Delta { version, ops } if version == stored.version => {
                delta::apply(&mut stored.value, ops)
                    .map_err(|error| StorageError::Failed(format!("document {id}: {error}")))?;
                stored.deltas_since_base += 1;
            }
            Content::Delta { .. } | Content::Base(_) => {
                return Err(StorageError::Failed(format!(
                    "document {id} changes its version without a base"
                )));
            }
        }
    }
    Ok(stored)
}
