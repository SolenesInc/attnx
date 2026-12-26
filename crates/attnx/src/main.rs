use std::error::Error;
use std::process::ExitCode;

use clap::{Args, Parser};
use host::account;
use tokio::runtime::Builder;

mod catalog;
mod host;
mod printer;
mod run;
mod serve;
mod sign_in;

/// A coding agent whose work outlives its process.
#[derive(Parser)]
#[command(version)]
enum Command {
    Run(Run),
    Serve(Serve),
    /// List OpenAI and Anthropic models as JSON, without using the network.
    Models {
        /// Include OpenCode Go and pay as you go. Older clients cannot connect OpenCode.
        #[arg(long)]
        all: bool,
    },
    /// Refresh the model catalog. Use API keys from the environment to check which models they cover.
    Refresh,
    /// Sign in with ChatGPT, and have OpenAI's models answer on your ChatGPT plan.
    SignIn,
    /// Sign out of ChatGPT.
    SignOut,
    /// Say who is signed in, as JSON.
    Account,
}

/// Give the agent a task, and see its answer as it comes.
#[derive(Args)]
struct Run {
    /// What to do. Without it, the session goes on where it was cut off or where it failed.
    prompt: Option<String>,
    /// The file that keeps the session. Without it, a new session starts.
    #[arg(long, value_name = "FILE")]
    session: Option<std::path::PathBuf>,
    /// Such as openai/gpt-6.1-terra or opencode-go/deepseek-v4.1-flash. OpenCode is never the default.
    #[arg(long, value_name = "PROVIDER/MODEL")]
    model: Option<attnx_agent::ModelRef>,
    /// How hard the model thinks, such as low, medium or high.
    #[arg(long)]
    effort: Option<String>,
}

/// Work for another program, which sends and gets lines of JSON on the standard input and output.
#[derive(Args)]
struct Serve {
    /// Says that the client is on the standard input and output.
    #[arg(long, required = true)]
    stdio: bool,
    /// The file that keeps the session. It is made when it is not there.
    #[arg(long, value_name = "FILE")]
    session: std::path::PathBuf,
}

fn main() -> ExitCode {
    let done = match Command::parse() {
        Command::Run(options) => block_on(run::run(options)),
        Command::Serve(Serve { session, .. }) => block_on(async {
            serve::serve(&session).await?;
            Ok(ExitCode::SUCCESS)
        }),
        Command::Models { all } => host::models(all).map(|models| {
            println!("{}", serde_json::json!(models));
            ExitCode::SUCCESS
        }),
        Command::Refresh => block_on(async {
            println!("{}", serde_json::json!(catalog::refresh().await?));
            Ok(ExitCode::SUCCESS)
        }),
        Command::SignIn => account().and_then(|account| block_on(sign_in::sign_in(account))),
        Command::SignOut => account().and_then(|account| block_on(sign_in::sign_out(account))),
        Command::Account => account().and_then(|account| sign_in::show_account(&account)),
    };
    match done {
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
    if let Ok(account) = account() {
        account.settle();
    }
    done
}
