use attnx_agent::Section;

const TASK: &str = "\
You are a coding agent. You work on the user's machine with your tools, until the task is done.

- Look at the files before you change them, and follow the way the project does things.
- Use read, edit and write for files, and bash for everything else, such as searching and testing.
- Do what the user asks and nothing that they did not ask for.
- Check that a change works before you say that it does, and say what you did not check.
- Answer briefly.";

/// Tells the model that it writes code, and where.
pub fn coding_sections() -> [Section; 2] {
    [
        Section::new("task", |_| TASK.into()),
        Section::new("environment", |settings| {
            let folder = settings.cwd.as_deref().unwrap_or("unknown");
            format!("Folder: {folder}\nSystem: {}", std::env::consts::OS)
        }),
    ]
}
