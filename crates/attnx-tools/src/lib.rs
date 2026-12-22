mod bash;
mod edit;
mod image;
mod machine;
mod project;
mod read;
mod shared;
mod splice;
mod write;

use std::rc::Rc;

use attnx_agent::{Tool, ToolOutput};

pub use machine::{Bytes, Exit, FileError, Files, Process, Shell};
pub use project::project_sections;

/// Read, write and edit. Writes and edits of one file wait for each other.
pub fn file_tools(files: Rc<dyn Files>) -> [Rc<dyn Tool>; 3] {
    let shared = Rc::new(shared::SharedFiles::new(files));
    [
        Rc::new(read::Read(shared.clone())),
        Rc::new(write::Write(shared.clone())),
        Rc::new(edit::Edit(shared)),
    ]
}

/// An image as a model can take it, smaller when it was too large. None when the bytes are no image
/// that models take.
pub fn show_image(name: &str, content: &[u8]) -> Option<Result<ToolOutput, String>> {
    let format = image::format(content)?;
    Some(image::show(name, content, format))
}

/// Runs commands.
pub fn bash(shell: Rc<dyn Shell>) -> Rc<dyn Tool> {
    Rc::new(bash::Bash(shell))
}
