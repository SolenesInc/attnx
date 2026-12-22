//! What attnx needs from a machine with an operating system. It works inside a tokio runtime.

mod clock;
mod files;
mod http;
mod mcp;
mod prompt;
mod shell;

pub use clock::SystemClock;
pub use files::LocalFiles;
pub use http::Client;
pub use mcp::{McpProblem, McpServers};
pub use prompt::coding_sections;
pub use shell::Bash;
