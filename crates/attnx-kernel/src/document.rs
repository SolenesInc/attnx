use std::any::Any;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::delta::Op;
use crate::ids::{ConversationId, TaskId};
use crate::records::{DocumentAddress, History, Lifetime};
use crate::session::SessionError;

/// State that a session keeps as one JSON value and stores as changes to it. The order of keys in a
/// map is not kept.
pub trait Document: Serialize + DeserializeOwned + 'static {
    /// Names the document in storage, so it can never change.
    const KIND: &'static str;
    /// Goes up when the stored shape changes. `migrate` then reads the older ones.
    const VERSION: u32;
    /// What tells one document of this kind from another, such as its conversation.
    type Of;

    fn place(of: Self::Of) -> Place;

    /// Whether to store this change as the whole value. Opening a document replays the changes
    /// since its last whole value, so one that never answers yes opens slower with each change.
    fn checkpoint(&self, changes: &[Op], changes_since_whole: usize) -> bool;

    fn migrate(stored: Value, version: u32) -> Result<Self, String> {
        let _ = stored;
        Err(format!("version {version} cannot be read any more"))
    }
}

/// Where a document lives, and until when.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    pub lifetime: Lifetime,
    pub key: Option<String>,
}

impl Place {
    pub fn session() -> Self {
        Self::new(Lifetime::Session)
    }

    pub fn conversation(id: ConversationId, history: History) -> Self {
        Self::new(Lifetime::Conversation(id, history))
    }

    /// The document is retired when the task ends.
    pub fn task(id: TaskId) -> Self {
        Self::new(Lifetime::Task(id))
    }

    /// One of several documents of the same kind.
    pub fn member(self, key: impl Into<String>) -> Self {
        Place {
            key: Some(key.into()),
            ..self
        }
    }

    fn new(lifetime: Lifetime) -> Self {
        Place {
            lifetime,
            key: None,
        }
    }

    pub(crate) fn address(&self, kind: &str) -> DocumentAddress {
        DocumentAddress {
            kind: kind.into(),
            scope: self.lifetime.scope(),
            key: self.key.clone(),
        }
    }
}

pub(crate) fn read<T: Document>(
    stored: Lifetime,
    place: &Place,
    version: u32,
    value: &Value,
) -> Result<T, SessionError> {
    check_lifetime::<T>(stored, place)?;
    let read = if version == T::VERSION {
        T::deserialize(value).map_err(|error| error.to_string())
    } else if version < T::VERSION {
        T::migrate(value.clone(), version)
    } else {
        Err(format!("version {version} is newer than {}", T::VERSION))
    };
    read.map_err(|error| rejected::<T>(&error))
}

pub(crate) fn check_lifetime<T: Document>(
    stored: Lifetime,
    place: &Place,
) -> Result<(), SessionError> {
    match stored == place.lifetime {
        true => Ok(()),
        false => Err(rejected::<T>("it is stored with another history")),
    }
}

pub(crate) fn rejected<T: Document>(why: &str) -> SessionError {
    SessionError::Rejected(format!("document {}: {why}", T::KIND))
}

/// A document that a commit may change, without its type.
pub(crate) trait Draft {
    fn version(&self) -> u32;
    fn value(&self) -> Result<Value, SessionError>;
    /// Refuses a value that its own type could not read again, such as one with a NaN.
    fn require_readable(&self, value: &Value) -> Result<(), SessionError>;
    fn checkpoint(&self, changes: &[Op], changes_since_whole: usize) -> bool;
    fn as_any(&mut self) -> &mut dyn Any;
}

impl<T: Document> Draft for T {
    fn version(&self) -> u32 {
        T::VERSION
    }

    fn value(&self) -> Result<Value, SessionError> {
        match serde_json::to_value(self) {
            Ok(value) if value.is_object() => Ok(value),
            Ok(_) => Err(rejected::<T>("it is no JSON object")),
            Err(error) => Err(rejected::<T>(&error.to_string())),
        }
    }

    fn require_readable(&self, value: &Value) -> Result<(), SessionError> {
        match T::deserialize(value) {
            Ok(_) => Ok(()),
            Err(error) => Err(rejected::<T>(&format!("it cannot be read again: {error}"))),
        }
    }

    fn checkpoint(&self, changes: &[Op], changes_since_whole: usize) -> bool {
        Document::checkpoint(self, changes, changes_since_whole)
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }
}
