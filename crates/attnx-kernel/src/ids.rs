use std::fmt;

use serde::{Deserialize, Serialize};

/// The largest integer that JavaScript and a Durable Object's SQL return exactly: 2^53 - 1.
pub const MAX_NUMBER: u64 = (1 << 53) - 1;

macro_rules! numbers {
    ($($(#[$doc:meta])* $name:ident),+ $(,)?) => {$(
        $(#[$doc])*
        #[derive(
            Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(try_from = "u64")]
        pub struct $name(pub u64);

        impl TryFrom<u64> for $name {
            type Error = String;

            fn try_from(number: u64) -> Result<Self, String> {
                match number {
                    0..=MAX_NUMBER => Ok(Self(number)),
                    _ => Err(format!("{number} is above {MAX_NUMBER}")),
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }
    )+};
}

numbers!(
    /// An ID from the one number space that every kind of record shares.
    RawId,
    ConversationId,
    EntryId,
    TaskId,
    SubmissionId,
    DocumentId,
    /// The position of a commit. It increases from one commit to the next and may skip numbers.
    Seq,
);

macro_rules! from_raw {
    ($($name:ident),+ $(,)?) => {$(
        impl From<RawId> for $name {
            fn from(id: RawId) -> Self {
                Self(id.0)
            }
        }

        impl From<$name> for RawId {
            fn from(id: $name) -> Self {
                Self(id.0)
            }
        }
    )+};
}

from_raw!(ConversationId, EntryId, TaskId, SubmissionId, DocumentId);

pub const ROOT_CONVERSATION: ConversationId = ConversationId(1);
