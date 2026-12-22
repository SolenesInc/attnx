use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::{Rc, Weak};

use attnx_agent::{Call, ToolError};
use futures::lock::Mutex;
use unicode_normalization::UnicodeNormalization;

use crate::machine::{Bytes, FileError, Files};

pub(crate) struct SharedFiles {
    pub files: Rc<dyn Files>,
    locks: RefCell<HashMap<String, Weak<Mutex<()>>>>,
}

impl SharedFiles {
    pub fn new(files: Rc<dyn Files>) -> Self {
        SharedFiles {
            files,
            locks: RefCell::default(),
        }
    }

    pub async fn resolve(&self, call: &Call<'_>, path: &str) -> Result<String, ToolError> {
        let resolved = self.files.resolve(call.cwd(), path).await;
        resolved.map_err(|error| failed("open", path, error))
    }

    /// Opens a file that exists, also when the model spells its name a little differently.
    pub async fn open(&self, call: &Call<'_>, path: &str) -> Result<(String, Bytes), ToolError> {
        for spelling in spellings(path) {
            let resolved = self.resolve(call, &spelling).await?;
            match self.files.read(&resolved).await {
                Ok(bytes) => return Ok((resolved, bytes)),
                Err(FileError::NotFound) => {}
                Err(error) => return Err(failed("read", path, error)),
            }
        }
        Err(failed("read", path, FileError::NotFound))
    }

    /// Lets one call at a time change a file. The model makes several edits of one file at once,
    /// and each of them reads the file before it writes it.
    pub fn lock(&self, resolved: &str) -> Rc<Mutex<()>> {
        let mut locks = self.locks.borrow_mut();
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(resolved).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Rc::default();
        locks.insert(resolved.into(), Rc::downgrade(&lock));
        lock
    }
}

pub(crate) fn failed(what: &str, path: &str, error: FileError) -> ToolError {
    ToolError::Failed(format!("Could not {what} {path}: {error}."))
}

/// The path, the path with plain spaces, and what macOS makes of such names: a narrow space before AM
/// and PM in the names of screenshots, accents apart from their letters, and a curly apostrophe.
fn spellings(path: &str) -> Vec<String> {
    let plain = path.replace(['\u{a0}', '\u{202f}'], " ");
    let narrow = path
        .replace(" AM", "\u{202f}AM")
        .replace(" PM", "\u{202f}PM");
    let apart: String = path.nfd().collect();
    let curly = |path: &str| path.replace('\'', "\u{2019}");
    let all = [
        path.into(),
        plain,
        narrow,
        curly(path),
        curly(&apart),
        apart,
    ];
    let mut spellings: Vec<String> = Vec::new();
    for spelling in all {
        if !spellings.contains(&spelling) {
            spellings.push(spelling);
        }
    }
    spellings
}
