use indexmap::IndexMap;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::records::{SignalKey, SubmissionRecord, TaskRecord};
use crate::session::SessionError;

/// A value that reaches a live task from outside, such as a person's answer.
pub trait Signal: Serialize + DeserializeOwned {
    /// Names the signal in storage, so it can never change. It has no `/`.
    const NAME: &'static str;
    /// Goes up when the stored shape changes. `migrate` then reads the older ones.
    const VERSION: u32;

    fn migrate(stored: Value, version: u32) -> Result<Self, String> {
        let _ = stored;
        Err(format!("version {version} cannot be read any more"))
    }

    /// What a task sleeps on. Each wait needs its own key.
    fn key(key: impl Into<String>) -> SignalKey {
        SignalKey {
            signal: Self::NAME.into(),
            key: key.into(),
        }
    }
}

/// Tells the task that asked for it how a submission settled.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SubmissionSettled(pub SubmissionRecord);

impl Signal for SubmissionSettled {
    const NAME: &'static str = "submission-settled";
    const VERSION: u32 = 1;
}

/// What a task finds under a key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Signalled<S> {
    Value(S),
    /// The sleep on the key ended first. No value can come any more.
    Expired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    Delivered,
    /// The key holds a value already.
    Duplicate,
    /// The task ended or is aborted, or its sleep on the key ended first.
    Closed,
    NotFound,
}

/// What the memos of a task hold for a key.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum Held {
    Value {
        version: u32,
        value: Value,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        consumed: bool,
    },
    Expired {
        expired: bool,
    },
}

pub(crate) const EXPIRED: Held = Held::Expired { expired: true };

pub(crate) const MEMO_PREFIX: &str = "signal.";

fn memo(key: &SignalKey) -> String {
    format!("{MEMO_PREFIX}{}/{}", key.signal, key.key)
}

pub(crate) fn held(record: &TaskRecord, key: &SignalKey) -> Option<Held> {
    let stored = record.memos.as_ref()?.get(&memo(key))?;
    serde_json::from_value(stored.clone()).ok()
}

pub(crate) fn hold(record: &mut TaskRecord, key: &SignalKey, held: Held) {
    let memos = record.memos.get_or_insert_with(IndexMap::new);
    let held = serde_json::to_value(held).expect("a held signal is plain JSON");
    memos.insert(memo(key), held);
}

/// Whether the key holds a value that has not woken the task yet.
pub(crate) fn unused(record: &TaskRecord, key: &SignalKey) -> bool {
    let held = held(record, key);
    matches!(
        held,
        Some(Held::Value {
            consumed: false,
            ..
        })
    )
}

/// Whether the key served a wait already.
pub(crate) fn used(record: &TaskRecord, key: &SignalKey) -> bool {
    let held = held(record, key);
    matches!(
        held,
        Some(Held::Value { consumed: true, .. } | Held::Expired { .. })
    )
}

pub(crate) fn consume(record: &mut TaskRecord, key: &SignalKey) {
    if let Some(Held::Value { version, value, .. }) = held(record, key) {
        let consumed = true;
        hold(
            record,
            key,
            Held::Value {
                version,
                value,
                consumed,
            },
        );
    }
}

pub(crate) fn read<S: Signal>(held: Held) -> Result<Signalled<S>, SessionError> {
    let Held::Value { version, value, .. } = held else {
        return Ok(Signalled::Expired);
    };
    let read = if version == S::VERSION {
        serde_json::from_value(value).map_err(|error| error.to_string())
    } else if version < S::VERSION {
        S::migrate(value, version)
    } else {
        Err(format!("version {version} is newer than {}", S::VERSION))
    };
    read.map(Signalled::Value)
        .map_err(|error| SessionError::Rejected(format!("signal {}: {error}", S::NAME)))
}
