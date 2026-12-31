use std::error::Error;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::rc::Rc;
use std::time::Duration;

use attnx::{McpManager, McpNotice, SystemClock};
use attnx_agent::Agent;
use attnx_kernel::{SessionError, StorageError};
use attnx_protocol::{
    ClientConnection, EXIT_DATABASE_CORRUPT, EXIT_NEWER_SCHEMA, EXIT_STORAGE_FAILED, Message,
    serve_one, serve_profile,
};
use attnx_telemetry::{Event, Telemetry};
use futures::Stream;
use futures::stream::{self, StreamExt, unfold};
use tokio::io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader, stdin, stdout};
use tokio::net::UnixListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::timeout;

use crate::host::{LiveConfig, SECRETS, env_mcp_servers, host_for_serve};

/// How long the last lines may take on `--stdio` exit. A client that reads has them within
/// milliseconds, and one that does not gets them when it opens the session again.
const LAST_LINES: Duration = Duration::from_secs(1);

/// Maximum byte length of a temporary Unix socket path before falling back to direct bind.
const MAX_TMP_SOCKET_BYTES: usize = 100;

/// Removes ONLY the Unix socket file when dropped. Never touches `<session>.lock`.
struct SocketGuard(PathBuf);

impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

enum Opened {
    Ready {
        agent: Agent,
        config: LiveConfig,
        mcp: McpManager,
        initial_mcp: Option<std::collections::BTreeMap<String, serde_json::Value>>,
        external: UnboundedReceiver<Message>,
    },
    Exit(ExitCode),
}

async fn open_server(session: &Path) -> Result<Opened, Box<dyn Error>> {
    let initial_mcp = env_mcp_servers()?;
    let (ext_tx, ext_rx) = unbounded_channel::<Message>();
    let events_tx = ext_tx.clone();
    let telemetry = Telemetry::to(move |event| {
        // One for each commit is more than the conversation itself.
        if !matches!(event, Event::Stored { .. }) {
            let _ = events_tx.send(Message::Event { event });
        }
    });
    let (host, parts) = host_for_serve(telemetry)?;

    let storage = match attnx_sqlite::open(session) {
        Ok(storage) => storage,
        Err(StorageError::Corrupt(why)) => {
            eprintln!("attnx: database corrupt: {why}");
            return Ok(Opened::Exit(ExitCode::from(EXIT_DATABASE_CORRUPT)));
        }
        Err(StorageError::NewerSchema { found, supported }) => {
            eprintln!(
                "attnx: newer schema: This database uses schema version {found}, and this attnx supports up to version {supported}. Nothing is lost. Update attnx to open it."
            );
            return Ok(Opened::Exit(ExitCode::from(EXIT_NEWER_SCHEMA)));
        }
        Err(error) => {
            return Err(
                format!("could not open the database {}: {error}", session.display()).into(),
            );
        }
    };

    let agent = match Agent::open(storage, SystemClock, host).await {
        Ok(agent) => agent,
        Err(SessionError::Corrupt(why)) => {
            eprintln!("attnx: database corrupt: {why}");
            return Ok(Opened::Exit(ExitCode::from(EXIT_DATABASE_CORRUPT)));
        }
        Err(SessionError::Failed(why)) => {
            eprintln!("attnx: storage failed: {why}");
            return Ok(Opened::Exit(ExitCode::from(EXIT_STORAGE_FAILED)));
        }
        Err(error) => return Err(error.into()),
    };

    let mcp_tx = ext_tx.clone();
    let mcp = McpManager::new(agent.host().clone(), &SECRETS, move |notice| {
        let msg = match notice {
            McpNotice::Problem(problem) => Message::Problem {
                server: problem.server,
                why: problem.why,
            },
            McpNotice::Ready { server, tools } => Message::McpReady { server, tools },
        };
        let _ = mcp_tx.send(msg);
    });
    let config = LiveConfig::new(agent.host().clone(), parts, mcp.clone());

    Ok(Opened::Ready {
        agent,
        config,
        mcp,
        initial_mcp,
        external: ext_rx,
    })
}

fn bind_unix_socket(path: &Path) -> Result<(UnixListener, SocketGuard), Box<dyn Error>> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }

    let tmp_path = {
        let mut os = path.as_os_str().to_os_string();
        os.push(format!(".tmp.{}", std::process::id()));
        PathBuf::from(os)
    };
    let tmp_len = tmp_path.as_os_str().as_encoded_bytes().len();

    let listener = if tmp_len <= MAX_TMP_SOCKET_BYTES {
        let _ = std::fs::remove_file(&tmp_path);
        let listener = UnixListener::bind(&tmp_path)?;
        if let Err(err) =
            std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600))
                .and_then(|()| std::fs::rename(&tmp_path, path))
        {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(err.into());
        }
        listener
    } else {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
        let listener = UnixListener::bind(path)?;
        if let Err(err) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)) {
            let _ = std::fs::remove_file(path);
            return Err(err.into());
        }
        listener
    };

    Ok((listener, SocketGuard(path.to_path_buf())))
}

/// Serves all chats of a profile over a Unix domain socket (`0600`) until `SIGTERM`/`SIGINT` or a
/// fatal storage error.
pub async fn serve_socket(socket: &Path, session: &Path) -> Result<ExitCode, Box<dyn Error>> {
    // Open SQLite first so the advisory `<session>.lock` is acquired BEFORE touching any stale
    // socket file at `socket`.
    let (agent, config, mcp, initial_mcp, external) = match open_server(session).await? {
        Opened::Exit(code) => return Ok(code),
        Opened::Ready {
            agent,
            config,
            mcp,
            initial_mcp,
            external,
        } => (agent, config, mcp, initial_mcp, external),
    };
    let (listener, _socket_guard) = match bind_unix_socket(socket) {
        Ok(bound) => bound,
        Err(err) => {
            let _ = agent.session().close().await;
            mcp.stop_all().await;
            config.account().settle();
            return Err(err);
        }
    };
    // Connect initial MCP servers asynchronously AFTER SQLite and socket bind.
    if let Some(servers) = initial_mcp {
        mcp.apply(servers);
    }

    let (conn_tx, conn_rx) = unbounded_channel::<ClientConnection>();
    let (accept_err_tx, mut accept_err_rx) = tokio::sync::oneshot::channel::<std::io::Error>();
    let accept_task = tokio::task::spawn_local(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let (read_half, write_half) = stream.into_split();
                    let (msg_tx, msg_rx) = unbounded_channel::<Message>();
                    tokio::task::spawn_local(write_messages(write_half, msg_rx));
                    let lines = socket_lines(read_half, msg_tx.clone()).boxed_local();
                    let send: Rc<dyn Fn(Message)> = Rc::new(move |msg| {
                        let _ = msg_tx.send(msg);
                    });
                    if conn_tx.send(ClientConnection { lines, send }).is_err() {
                        break;
                    }
                }
                Err(err) => {
                    eprintln!("attnx: could not accept a client connection: {err}");
                    let _ = accept_err_tx.send(err);
                    break;
                }
            }
        }
    });

    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;

    let mut accept_failed: Option<std::io::Error> = None;
    let outcome = tokio::select! {
        // The end of the accept task also ends `serve_profile` when no client is there, and the
        // error has to win.
        biased;
        Ok(err) = &mut accept_err_rx => {
            accept_failed = Some(err);
            Ok(())
        }
        res = serve_profile(
            &agent,
            &config,
            receiver_stream(conn_rx),
            receiver_stream(external),
        ) => res,
        _ = sigterm.recv() => Ok(()),
        _ = sigint.recv() => Ok(()),
    };

    accept_task.abort();
    // Drop `_socket_guard` after stopping accept so no new client connects during shutdown;
    // `<session>.lock` stays intact until `session.close()` finishes and is never unlinked.
    drop(_socket_guard);

    let close_res = agent.session().close().await;
    mcp.stop_all().await;
    config.account().settle();

    if let Some(err) = accept_failed {
        return Err(format!("could not accept a client connection: {err}").into());
    }
    finalize_outcome(outcome, close_res)
}

/// Thin single-connection adapter over stdin/stdout speaking the same multi-root protocol 2.
pub async fn serve_stdio(session: &Path) -> Result<ExitCode, Box<dyn Error>> {
    let (agent, config, mcp, initial_mcp, external) = match open_server(session).await? {
        Opened::Exit(code) => return Ok(code),
        Opened::Ready {
            agent,
            config,
            mcp,
            initial_mcp,
            external,
        } => (agent, config, mcp, initial_mcp, external),
    };
    if let Some(servers) = initial_mcp {
        mcp.apply(servers);
    }

    let (queue, lines) = unbounded_channel::<Message>();
    // So a client that is slow to read holds up nothing but its own lines.
    let writer = tokio::task::spawn_local(write_messages(stdout(), lines));
    let send_queue = queue.clone();
    let send = move |message: Message| {
        let _ = send_queue.send(message);
    };

    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;

    let outcome = tokio::select! {
        res = serve_one(
            &agent,
            &config,
            stdin_lines(),
            send,
            receiver_stream(external),
        ) => res,
        () = queue.closed() => Ok(()),
        _ = sigterm.recv() => Ok(()),
        _ = sigint.recv() => Ok(()),
    };

    drop(queue);
    let _ = timeout(LAST_LINES, writer).await;
    let close_res = agent.session().close().await;
    mcp.stop_all().await;
    config.account().settle();

    finalize_outcome(outcome, close_res)
}

fn finalize_outcome(
    outcome: Result<(), SessionError>,
    close_res: Result<(), SessionError>,
) -> Result<ExitCode, Box<dyn Error>> {
    match outcome.and(close_res) {
        Ok(()) => Ok(ExitCode::SUCCESS),
        Err(SessionError::Corrupt(why)) => {
            eprintln!("attnx: database corrupt: {why}");
            Ok(ExitCode::from(EXIT_DATABASE_CORRUPT))
        }
        Err(SessionError::Failed(why)) => {
            eprintln!("attnx: storage failed: {why}");
            Ok(ExitCode::from(EXIT_STORAGE_FAILED))
        }
        Err(SessionError::Closed) => Ok(ExitCode::SUCCESS),
        Err(other) => Err(other.into()),
    }
}

fn receiver_stream<T>(rx: UnboundedReceiver<T>) -> impl Stream<Item = T> {
    stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    })
}

fn stdin_lines() -> impl Stream<Item = String> {
    let lines = BufReader::new(stdin()).split(b'\n');
    unfold(lines, async |mut lines| match lines.next_segment().await {
        Ok(line) => Some((String::from_utf8_lossy(&line?).into_owned(), lines)),
        Err(error) => {
            eprintln!("attnx: the input failed: {error}");
            None
        }
    })
}

fn socket_lines(
    reader: tokio::net::unix::OwnedReadHalf,
    writer_check: UnboundedSender<Message>,
) -> impl Stream<Item = String> {
    let lines = BufReader::new(reader).split(b'\n');
    unfold((lines, writer_check), async |(mut lines, writer_check)| {
        tokio::select! {
            biased;
            () = writer_check.closed() => None,
            res = lines.next_segment() => match res {
                Ok(Some(line)) => Some((String::from_utf8_lossy(&line).into_owned(), (lines, writer_check))),
                Ok(None) | Err(_) => None,
            }
        }
    })
}

/// Ends when all is written, or when nobody can read it any more.
async fn write_messages<W: AsyncWrite + Unpin>(
    mut output: W,
    mut messages: UnboundedReceiver<Message>,
) {
    while let Some(message) = messages.recv().await {
        let mut line = serde_json::to_vec(&message).expect("a message is plain JSON");
        line.push(b'\n');
        if output.write_all(&line).await.is_err() || output.flush().await.is_err() {
            return;
        }
    }
}
