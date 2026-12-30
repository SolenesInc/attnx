//! Measures how many runs a second attnx finishes when each storage call takes a while.
//! tests/pi-durable/throughput.mjs measures pi-durable with the same run. Both keep their records in
//! memory, so that the disk of the machine does not decide the result.
//!
//!   cargo run --release --example throughput -- [milliseconds per call] [conversations] [runs in each]

use std::cell::{Cell, RefCell};
use std::pin::pin;
use std::rc::Rc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use attnx_kernel::delta::Op;
use attnx_kernel::*;
use attnx_sqlite::File;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::executor::block_on;
use futures::future::{Either, LocalBoxFuture, join_all, select};
use serde::{Deserialize, Serialize};
use serde_json::json;

struct SlowFile {
    file: File,
    latency: Duration,
    calls: Rc<Cell<usize>>,
}

impl Sql for SlowFile {
    fn query(&self, sql: &str, values: &[SqlValue]) -> Result<Vec<Vec<SqlValue>>, StorageError> {
        self.file.query(sql, values)
    }

    fn transaction(
        &self,
        work: &mut dyn FnMut() -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        self.file.transaction(work)
    }

    fn sync(&self) -> LocalBoxFuture<'_, Result<(), StorageError>> {
        self.calls.set(self.calls.get() + 1);
        after(self.latency).map(Ok).boxed_local()
    }
}

fn after(time: Duration) -> LocalBoxFuture<'static, ()> {
    if time.is_zero() {
        return async {}.boxed_local();
    }
    let (done, wait) = oneshot::channel();
    thread::spawn(move || {
        thread::sleep(time);
        done.send(())
    });
    wait.map(drop).boxed_local()
}

struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> u64 {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        now.as_millis() as u64
    }

    fn sleep_until(&self, time: u64) -> LocalBoxFuture<'static, ()> {
        after(Duration::from_millis(time.saturating_sub(self.now())))
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Live {
    step: u32,
}

impl Document for Live {
    const KIND: &'static str = "live";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], changes_since_whole: usize) -> bool {
        changes_since_whole >= 100
    }
}

/// Asks a model, calls a tool, and answers.
struct Turn;

#[derive(Serialize, Deserialize)]
enum At {
    Ask,
    Call,
    Answer,
    End,
}

impl Task for Turn {
    const KIND: &'static str = "turn";
    const VERSION: u32 = 1;
    type Input = ();
    type Checkpoint = At;
    type Output = ();

    fn start(_: &()) -> At {
        At::Ask
    }

    async fn run(&self, run: &Run<Self>, at: At) -> Result<(), TaskError> {
        let conversation = run.conversation();
        run.commit(async |tx| {
            Ok::<_, SessionError>(match at {
                At::Ask => {
                    tx.doc(conversation, Live::default).await?.step += 1;
                    Step::Go(At::Call)
                }
                At::Call => {
                    let owner = TaskOwner::Task(run.id());
                    let tool = tx.create_task::<Tool>(owner, ()).await?;
                    tx.append_entry(conversation, message("tool call")).await?;
                    Step::Wait {
                        then: At::Answer,
                        on: vec![tool],
                        policy: JoinPolicy::AllSettled,
                    }
                }
                At::Answer => {
                    tx.doc(conversation, Live::default).await?.step += 1;
                    Step::Go(At::End)
                }
                At::End => {
                    tx.append_entry(conversation, message("answer")).await?;
                    Step::Done(())
                }
            })
        })
        .await?;
        Ok(())
    }

    async fn abort(&self, _: &Run<Self>, _: At) -> Result<(), TaskError> {
        Ok(())
    }
}

struct Tool;

impl Task for Tool {
    const KIND: &'static str = "tool";
    const VERSION: u32 = 1;
    type Input = ();
    type Checkpoint = ();
    type Output = ();

    fn start(_: &()) {}

    async fn run(&self, run: &Run<Self>, _: ()) -> Result<(), TaskError> {
        run.commit(async |tx| {
            tx.append_entry(run.conversation(), message("tool result"))
                .await?;
            Ok::<_, SessionError>(Step::Done(()))
        })
        .await?;
        Ok(())
    }

    async fn abort(&self, _: &Run<Self>, _: ()) -> Result<(), TaskError> {
        Ok(())
    }
}

fn message(text: &str) -> NewEntry {
    NewEntry {
        kind: "message".into(),
        data: Some(json!({"text": text})),
        ..NewEntry::default()
    }
}

async fn ask(session: &Session, conversation: ConversationId) -> Result<(), SessionError> {
    let turn = session.commit(async |tx| {
        let owner = TaskOwner::Conversation(conversation);
        let turn = tx.create_task::<Turn>(owner, ()).await?;
        tx.append_entry(conversation, message("question")).await?;
        Ok::<_, SessionError>(turn)
    });
    session.wait_for_task(turn.await?).await?;
    Ok(())
}

fn main() {
    let mut given = std::env::args()
        .skip(1)
        .map(|number| number.parse().unwrap());
    let latency = Duration::from_millis(given.next().unwrap_or(4));
    let conversations = given.next().unwrap_or(32);
    let runs = given.next().unwrap_or(20);

    let calls = Rc::new(Cell::new(0));
    let storage = SlowFile {
        file: File::open(":memory:").unwrap(),
        latency,
        calls: calls.clone(),
    };
    let times = RefCell::new(Vec::new());
    let measured = async {
        let storage = SqliteStorage::open(storage).unwrap();
        let session = Session::open(storage, SystemClock).await?;
        let tasks = Tasks::default().with(Turn).with(Tool);
        let runner = Runner::new(session.clone(), tasks);
        let users = async {
            let create = async |tx: &mut Tx<'_>| {
                let mut all = Vec::new();
                for _ in 0..conversations {
                    all.push(tx.create_conversation(None).await?);
                }
                Ok::<_, SessionError>(all)
            };
            let conversations = session.commit(create).await?;
            calls.set(0);
            let started = Instant::now();
            let user = async |conversation: ConversationId| {
                for _ in 0..runs {
                    let asked = Instant::now();
                    ask(&session, conversation).await?;
                    times.borrow_mut().push(asked.elapsed());
                }
                Ok::<_, SessionError>(())
            };
            let users = conversations.into_iter().map(user);
            let done: Result<Vec<()>, SessionError> = join_all(users).await.into_iter().collect();
            done.map(|_| started.elapsed())
        };
        match select(pin!(users), pin!(runner.serve())).await {
            Either::Left((elapsed, _)) => elapsed,
            Either::Right((ended, _)) => Err(ended),
        }
    };
    let elapsed = block_on(measured).unwrap();
    let mut times = times.take();
    times.sort();
    println!(
        "attnx: {:.0} runs/s, median {:.1} ms, {:.2} ms between calls",
        times.len() as f64 / elapsed.as_secs_f64(),
        times[times.len() / 2].as_secs_f64() * 1000.0,
        elapsed.as_secs_f64() * 1000.0 / calls.get() as f64,
    );
}
