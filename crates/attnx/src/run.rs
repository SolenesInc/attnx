use std::error::Error;
use std::path::PathBuf;
use std::process::ExitCode;
use std::rc::Rc;

use attnx::{Bash, Client, LocalFiles, SystemClock, coding_sections};
use attnx_agent::{Agent, Conversation, Host, Input, Live, ModelRef};
use attnx_kernel::Clock;
use attnx_models::{Message, OpenAi};
use attnx_tools::{bash, file_tools};
use tokio::signal::ctrl_c;

use crate::Run;
use crate::printer::Printer;

const KEY: &str = "OPENAI_API_KEY";
/// Lets the requests go to a proxy or a test.
const BASE_URL: &str = "OPENAI_BASE_URL";
/// What shells give a program that Ctrl-C ended.
const STOPPED: u8 = 130;

pub async fn run(options: Run) -> Result<ExitCode, Box<dyn Error>> {
    let host = host()?;
    let is_new = options.session.is_none();
    let path = options.session.map_or_else(new_session, Ok)?;
    if !is_new && options.prompt.is_none() && !path.exists() {
        return Err(format!("there is no session {}", path.display()).into());
    }
    let storage = attnx_sqlite::open(&path)
        .map_err(|error| format!("could not open the session {}: {error}", path.display()))?;
    let agent = Agent::open(storage, SystemClock, host).await?;
    let chat = agent.root();
    let folder = std::env::current_dir()?.to_string_lossy().into_owned();
    chat.configure(|settings| {
        settings.cwd.get_or_insert(folder);
        settings.effort = options.effort.or(settings.effort.take());
        settings.model = options.model.or(settings.model.take()).or(Some(ModelRef {
            provider: OpenAi::NAME.into(),
            model: "gpt-6.1-terra".into(),
        }));
    })
    .await?;
    eprintln!("Session: {}", path.display());
    let mut printer = Printer::new(chat.clone()).await?;
    match options.prompt {
        Some(prompt) => {
            chat.submit(Input::text(prompt)).await?;
        }
        None => {
            if let Some(answer) = go_on(&chat).await? {
                eprintln!("Nothing is left to do. This was the last answer:");
                println!("{answer}");
                agent.session().close().await?;
                return Ok(ExitCode::SUCCESS);
            }
        }
    }
    let code = tokio::select! {
        live = follow(&chat, &mut printer) => match live?.failure {
            None => ExitCode::SUCCESS,
            Some(failure) => {
                let why = failure.detail.unwrap_or_else(|| "it was stopped".into());
                eprintln!("No answer: {why}");
                ExitCode::FAILURE
            }
        },
        stopped = agent.runner().serve() => return Err(stopped.into()),
        pressed = ctrl_c() => {
            pressed?;
            ExitCode::from(STOPPED)
        }
    };
    agent.session().close().await?;
    if code != ExitCode::SUCCESS {
        eprintln!("Go on with: attnx run --session {}", path.display());
    }
    Ok(code)
}

fn host() -> Result<Host, Box<dyn Error>> {
    let key = std::env::var(KEY).map_err(|_| format!("{KEY} must hold a key of the OpenAI API"))?;
    let mut openai = OpenAi::new(Rc::new(Client::new()?), key);
    if let Ok(url) = std::env::var(BASE_URL) {
        openai = openai.at(url);
    }
    let mut host = Host::default()
        .provider(openai)
        .tool(bash(Rc::new(Bash::default().hide(KEY))));
    for tool in file_tools(Rc::new(LocalFiles)) {
        host = host.tool(tool);
    }
    for section in coding_sections() {
        host = host.section(section);
    }
    Ok(host)
}

fn new_session() -> Result<PathBuf, Box<dyn Error>> {
    let state = std::env::var_os("XDG_STATE_HOME").map(PathBuf::from);
    let home = std::env::home_dir().ok_or("there is no home folder for the session")?;
    let folder = state.unwrap_or_else(|| home.join(".local/state"));
    let folder = folder.join("attnx/sessions");
    std::fs::create_dir_all(&folder)?;
    let name = format!("{}-{}.db", SystemClock.now(), std::process::id());
    Ok(folder.join(name))
}

/// Starts a run where the last one failed, unless one goes on already. Returns the last answer when
/// there is nothing left to do.
async fn go_on(chat: &Conversation) -> Result<Option<String>, Box<dyn Error>> {
    let live = chat.watch().next().await?.unwrap_or_default();
    match (live.run, live.failure) {
        (Some(_), _) => Ok(None),
        (None, Some(_)) => {
            chat.go_on().await?;
            Ok(None)
        }
        (None, None) => {
            let entries = chat.entries(None).await?.into_iter().rev();
            let mut messages = entries.filter_map(|entry| entry.model?.pop());
            let last = messages.next().map(serde_json::from_value).transpose()?;
            match last {
                Some(Message::Assistant(answer)) => Ok(Some(answer.text())),
                _ => Err("this session has nothing to go on with, so give it a task".into()),
            }
        }
    }
}

/// Prints until nothing is left to do.
async fn follow(chat: &Conversation, printer: &mut Printer) -> Result<Live, Box<dyn Error>> {
    let mut watch = chat.watch();
    loop {
        tokio::select! {
            biased;
            live = watch.next() => printer.show(&live?.unwrap_or_default()).await?,
            idle = chat.wait_until_idle() => {
                idle?;
                let live = chat.watch().next().await?.unwrap_or_default();
                printer.show(&live).await?;
                return Ok(live);
            }
        }
    }
}
