mod bash;
mod edit;
mod image;
mod machine;
mod read;
mod shared;
mod splice;
mod write;

use std::rc::Rc;

use attnx_agent::Tool;

pub use machine::{Bytes, Exit, FileError, Files, Process, Shell};

/// Read, write and edit. Writes and edits of one file wait for each other.
pub fn file_tools(files: Rc<dyn Files>) -> [Rc<dyn Tool>; 3] {
    let shared = Rc::new(shared::SharedFiles::new(files));
    [
        Rc::new(read::Read(shared.clone())),
        Rc::new(write::Write(shared.clone())),
        Rc::new(edit::Edit(shared)),
    ]
}

/// Runs commands.
pub fn bash(shell: Rc<dyn Shell>) -> Rc<dyn Tool> {
    Rc::new(bash::Bash(shell))
}
