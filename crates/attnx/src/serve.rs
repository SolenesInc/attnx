use std::error::Error;
use std::path::Path;
use std::time::Duration;

use attnx::{McpProblem, SystemClock};
use attnx_agent::{Agent, Host};
use attnx_protocol::Message;
use attnx_telemetry::{Event, Telemetry};
use futures::Stream;
use futures::stream::unfold;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, stdin, stdout};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::timeout;

use crate::host::{Background, host, with_mcp_servers};

/// How long the last lines may take. A client that reads has them within milliseconds, and one that
/// does not gets them when it opens the session again.
const LAST_LINES: Duration = Duration::from_secs(1);

/// Works for the client on the standard input and output until one of them ends.
pub async fn serve(session: &Path) -> Result<(), Box<dyn Error>> {
    let (queue, lines) = unbounded_channel();
    // So a client that is slow to read holds up nothing but its own lines.
    let writer = tokio::spawn(write(lines));
    let (host, servers, problems) = with_mcp_servers(host(Background::Offered)?).await?;
    for McpProblem { server, why } in problems {
        let _ = queue.send(Message::Problem { server, why });
    }
    let done = work(host, session, queue).await;
    let _ = timeout(LAST_LINES, writer).await;
    servers.stop().await;
    done
}

async fn work(
    host: Host,
    session: &Path,
    queue: UnboundedSender<Message>,
) -> Result<(), Box<dyn Error>> {
    let storage = attnx_sqlite::open(session)
        .map_err(|error| format!("could not open the session {}: {error}", session.display()))?;
    let events = queue.clone();
    let host = host.telemetry(Telemetry::to(move |event| {
        // One for each commit is more than the conversation itself.
        if !matches!(event, Event::Stored { .. }) {
            let _ = events.send(Message::Event { event });
        }
    }));
    let agent = Agent::open(storage, SystemClock, host).await?;
    let send = |message| {
        let _ = queue.send(message);
    };
    let done = tokio::select! {
        done = attnx_protocol::serve(&agent, commands(), send) => done,
        () = queue.closed() => Ok(()),
    };
    agent.session().close().await?;
    Ok(done?)
}

fn commands() -> impl Stream<Item = String> {
    let lines = BufReader::new(stdin()).split(b'\n');
    unfold(lines, async |mut lines| match lines.next_segment().await {
        Ok(line) => Some((String::from_utf8_lossy(&line?).into_owned(), lines)),
        Err(error) => {
            eprintln!("attnx: the input failed: {error}");
            None
        }
    })
}

/// Ends when all is written, or when nobody can read it any more.
async fn write(mut messages: UnboundedReceiver<Message>) {
    let mut output = stdout();
    while let Some(message) = messages.recv().await {
        let mut line = serde_json::to_vec(&message).expect("a message is plain JSON");
        line.push(b'\n');
        if output.write_all(&line).await.is_err() || output.flush().await.is_err() {
            return;
        }
    }
}
