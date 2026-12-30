use std::fs::File;
use std::io::{self, Write};
use std::os::fd::OwnedFd;
use std::os::unix::process::ExitStatusExt;
use std::pin::pin;
use std::process::Stdio;
use std::time::Duration;

use attnx_tools::{Exit, Process, Shell};
use futures::FutureExt;
use futures::future::{LocalBoxFuture, ready};
use rustix::process::setsid;
use tempfile::{NamedTempFile, TempPath};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::unix::pipe;
use tokio::process::{Child, ChildStdin, Command};
use tokio::task::yield_now;
use tokio::time::sleep;

/// Becomes the command, and leaves the watcher beside it. The watcher is no child of the command,
/// which could wait for it.
const COMMAND: &str = r#"
(exec bash -c "$1" watcher $$ <&0 >/dev/null 2>&1 &)
exec bash -c "$0" </dev/null"#;

/// Waits for a line. When its input ends without one, attnx wants the command to stop, or is gone
/// itself. Then it stops the command's process group, and what the group started in other groups, as
/// `timeout` does. Without `ps` it stops the group alone.
const WATCHER: &str = r#"
unset TMOUT
read -r && exit
kill -9 $(ps -A -o pid=,ppid=,pgid= | awk -v command="$1" -v self=$$ '
    { parent[$1] = $2; group[$1] = $3 }
    END {
        ours[command]
        do {
            more = 0
            for (id in parent)
                if (!(id in ours) && (parent[id] in ours || group[id] in ours)) {
                    ours[id]
                    more = 1
                }
        } while (more)
        for (id in ours) if (id != self) print id
    }')
kill -9 0"#;

/// How long a program that the command left running can still add to the output. It is enough for
/// the first words of a server. pi waits as long.
const GRACE: Duration = Duration::from_millis(100);

/// How much of the output is read at once. A pipe holds no more.
const PIECE: usize = 64 * 1024;

/// Runs commands on this machine, as the user that runs attnx.
#[derive(Default)]
pub struct Bash {
    hidden: Vec<String>,
    /// When true (used by `attnx serve`), explicitly sets `ATTN_TERMINAL_ID` from the calling
    /// actor's bound anchor or strips it when absent, and always strips inherited `ATTN_SESSION_ID`.
    manage_actor_env: bool,
}

impl Bash {
    /// Keeps the variable out of the environment of the commands.
    pub fn hide(mut self, variable: impl Into<String>) -> Self {
        self.hidden.push(variable.into());
        self
    }

    /// Explicitly sets or strips `ATTN_TERMINAL_ID` per command from the calling actor's bound
    /// anchor and removes conflicting inherited caller variables (`ATTN_SESSION_ID`).
    pub fn with_actor_env(mut self) -> Self {
        self.manage_actor_env = true;
        self
    }

    fn spawn(
        &self,
        cwd: Option<&str>,
        command: &str,
        file: Option<&str>,
        anchor: Option<&str>,
    ) -> io::Result<Running> {
        let all = match file {
            Some(path) => Some(All {
                file: File::options().append(true).open(path)?,
                path: AllPath::Given(path.into()),
            }),
            None => new_file().ok().map(|new| {
                let (file, path) = new.into_parts();
                let path = AllPath::Temporary(path);
                All { file, path }
            }),
        };
        let (output, input) = io::pipe()?;
        let mut bash = Command::new("bash");
        bash.args(["-c", COMMAND, command, WATCHER])
            .stdin(Stdio::piped())
            .stdout(input.try_clone()?)
            .stderr(input);
        // SAFETY: between fork and exec only a system call is safe, and this is one.
        unsafe {
            // In a session of its own the command has no terminal, so nothing can stop to ask there.
            bash.pre_exec(|| {
                setsid()?;
                Ok(())
            });
        }
        if let Some(cwd) = cwd {
            bash.current_dir(cwd);
        }
        for variable in &self.hidden {
            bash.env_remove(variable);
        }
        if self.manage_actor_env || anchor.is_some() {
            bash.env_remove("ATTN_SESSION_ID");
            match anchor {
                Some(anchor) => {
                    bash.env("ATTN_TERMINAL_ID", anchor);
                }
                None => {
                    bash.env_remove("ATTN_TERMINAL_ID");
                }
            }
        }
        let mut child = bash.spawn()?;
        // It holds the writing end of the output, which must close with the command's own.
        drop(bash);
        Ok(Running {
            watcher: child.stdin.take(),
            child,
            output: Output {
                pipe: pipe::Receiver::from_owned_fd(OwnedFd::from(output))?,
                piece: Vec::with_capacity(PIECE),
                all,
            },
        })
    }
}

impl Shell for Bash {
    fn start<'a>(
        &'a self,
        cwd: Option<&'a str>,
        command: &'a str,
        output: Option<&'a str>,
        anchor: Option<&'a str>,
    ) -> LocalBoxFuture<'a, Result<Box<dyn Process>, String>> {
        let started = match self.spawn(cwd, command, output, anchor) {
            Ok(running) => Ok(Box::new(running) as Box<dyn Process>),
            Err(error) => Err(format!("Could not start bash: {error}.")),
        };
        ready(started).boxed_local()
    }

    fn output_file(&self) -> LocalBoxFuture<'_, Result<String, String>> {
        let made = new_file().and_then(|new| Ok(new.keep()?.1));
        let path = match made.map(|path| path.into_os_string().into_string()) {
            Ok(Ok(path)) => Ok(path),
            Ok(Err(path)) => Err(format!("The path {path:?} is not UTF-8.")),
            Err(error) => Err(format!("Could not make a file for the output: {error}.")),
        };
        ready(path).boxed_local()
    }
}

fn new_file() -> io::Result<NamedTempFile> {
    let mut file = tempfile::Builder::new();
    file.prefix("attnx-").suffix(".log").tempfile()
}

struct Running {
    child: Child,
    /// Stops the command when it closes without a line.
    watcher: Option<ChildStdin>,
    output: Output,
}

impl Running {
    async fn run_to_end(&mut self, hear: &mut dyn FnMut(&[u8])) -> io::Result<Exit> {
        let mut is_open = true;
        let status = loop {
            tokio::select! {
                read = self.output.next(hear), if is_open => is_open = read? > 0,
                status = self.child.wait() => break status?,
            }
            // Without this, timers get no turn while a command puts out more than is read.
            yield_now().await;
        };
        // What the command put out itself fits into one more piece.
        let (mut late, mut grace) = (0, pin!(sleep(GRACE)));
        while is_open && late <= PIECE {
            tokio::select! {
                biased;
                read = self.output.next(hear) => {
                    let read = read?;
                    is_open = read > 0;
                    late += read;
                }
                () = &mut grace => break,
            }
        }
        if let Some(mut watcher) = self.watcher.take() {
            // The command can have stopped it.
            let _ = watcher.write_all(b"\n").await;
        }
        let signal = || 128 + status.signal().unwrap_or_default();
        Ok(Exit {
            code: status.code().unwrap_or_else(signal),
            cuts_output: is_open,
        })
    }
}

struct Output {
    pipe: pipe::Receiver,
    piece: Vec<u8>,
    /// All of it. None when there is no room for it.
    all: Option<All>,
}

struct All {
    file: File,
    path: AllPath,
}

enum AllPath {
    /// The file goes away unless it is kept.
    Temporary(TempPath),
    Given(String),
}

impl Output {
    /// Hands on the next piece, and returns its length, which is 0 at the end.
    async fn next(&mut self, hear: &mut dyn FnMut(&[u8])) -> io::Result<usize> {
        self.piece.clear();
        let read = self.pipe.read_buf(&mut self.piece).await?;
        let all = self.all.take();
        self.all = all.filter(|all| (&all.file).write_all(&self.piece).is_ok());
        hear(&self.piece);
        Ok(read)
    }
}

impl Process for Running {
    fn run<'a>(
        &'a mut self,
        hear: &'a mut dyn FnMut(&[u8]),
    ) -> LocalBoxFuture<'a, Result<Exit, String>> {
        async move {
            let ended = self.run_to_end(hear).await;
            ended.map_err(|error| format!("Lost the command: {error}."))
        }
        .boxed_local()
    }

    fn keep_output(&mut self) -> Option<String> {
        match self.output.all.take()?.path {
            AllPath::Temporary(path) => path.keep().ok()?.into_os_string().into_string().ok(),
            AllPath::Given(path) => Some(path),
        }
    }
}
