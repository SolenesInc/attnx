use std::error::Error;
use std::process::ExitCode;

use clap::{Args, Parser};
use tokio::runtime::Builder;

mod printer;
mod run;

/// A coding agent whose work outlives its process.
#[derive(Parser)]
#[command(version)]
enum Command {
    Run(Run),
}

/// Give the agent a task, and see its answer as it comes.
#[derive(Args)]
struct Run {
    /// What to do. Without it, the session goes on where it was cut off or where it failed.
    prompt: Option<String>,
    /// The file that keeps the session. Without it, a new session starts.
    #[arg(long, value_name = "FILE")]
    session: Option<std::path::PathBuf>,
    /// Such as openai/gpt-6.1-terra, which is what a new session starts with.
    #[arg(long, value_name = "PROVIDER/MODEL")]
    model: Option<attnx_agent::ModelRef>,
    /// How hard the model thinks, such as low, medium or high.
    #[arg(long)]
    effort: Option<String>,
}

fn main() -> ExitCode {
    let Command::Run(options) = Command::parse();
    match block_on(run::run(options)) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("attnx: {error}");
            ExitCode::FAILURE
        }
    }
}

fn block_on<T>(work: impl Future<Output = Result<T, Box<dyn Error>>>) -> Result<T, Box<dyn Error>> {
    let runtime = Builder::new_current_thread().enable_all().build()?;
    let done = runtime.block_on(work);
    // A disk that does not answer must not keep the program.
    runtime.shutdown_background();
    done
}
