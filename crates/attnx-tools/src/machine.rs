use futures::future::LocalBoxFuture;
use futures::stream::LocalBoxStream;

/// The files that the tools work on.
pub trait Files {
    /// The absolute path of a file. Every path of one file gives the same, also while there is no
    /// file yet. A relative path starts from `cwd`.
    fn resolve<'a>(
        &'a self,
        cwd: Option<&'a str>,
        path: &'a str,
    ) -> LocalBoxFuture<'a, Result<String, FileError>>;

    fn read<'a>(&'a self, path: &'a str) -> LocalBoxFuture<'a, Result<Bytes, FileError>>;

    /// The names of what is in a folder.
    fn list<'a>(&'a self, path: &'a str) -> LocalBoxFuture<'a, Result<Vec<String>, FileError>>;

    /// Replaces the file, or creates it with the folders that it needs.
    fn write<'a>(
        &'a self,
        path: &'a str,
        content: &'a [u8],
    ) -> LocalBoxFuture<'a, Result<(), FileError>>;
}

/// A file in pieces.
pub type Bytes = LocalBoxStream<'static, Result<Vec<u8>, FileError>>;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum FileError {
    #[error("there is no such file")]
    NotFound,
    #[error("{0}")]
    Other(String),
}

/// Runs commands with bash.
pub trait Shell {
    /// All that the command puts out also goes to the file `output`, when there is one.
    /// `anchor` is the bound chat terminal anchor (`ATTN_TERMINAL_ID`) for the calling actor, if any.
    fn start<'a>(
        &'a self,
        cwd: Option<&'a str>,
        command: &'a str,
        output: Option<&'a str>,
        anchor: Option<&'a str>,
    ) -> LocalBoxFuture<'a, Result<Box<dyn Process>, String>>;

    /// Makes an empty file for the output of a command, and returns its path.
    fn output_file(&self) -> LocalBoxFuture<'_, Result<String, String>>;
}

/// A command that runs. It stops, with all that it started, when this is dropped before its end, and
/// when the process of the host ends in any way.
pub trait Process {
    /// Waits for the end of the command, and hands on what it puts out, on both channels.
    fn run<'a>(
        &'a mut self,
        hear: &'a mut dyn FnMut(&[u8]),
    ) -> LocalBoxFuture<'a, Result<Exit, String>>;

    /// Leaves a file with all of the output, and returns its path. None when there is no such file.
    fn keep_output(&mut self) -> Option<String>;
}

/// How a command ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Exit {
    /// 128 and the signal's number when a signal ended it.
    pub code: i32,
    /// A program that the command left running still had the output, and nobody reads that now.
    pub cuts_output: bool,
}
