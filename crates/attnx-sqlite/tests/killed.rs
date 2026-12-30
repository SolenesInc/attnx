//! Kills a process at every step of its writing and looks at what it left.

use std::cell::Cell;
use std::env;
use std::future::poll_fn;
use std::io::Write;
use std::path::Path;
use std::process::{Command, ExitStatus, id};
use std::rc::Rc;
use std::task::Poll;

use attnx_kernel::*;
use attnx_sqlite::File;
use futures::FutureExt;
use futures::executor::block_on;
use futures::future::{LocalBoxFuture, join, join_all};
use serde_json::{Value, json};

const CALLERS: u64 = 8;
const STEP: &str = "ATTNX_TEST_KILL_AT_STEP";
const FOLDER: &str = "ATTNX_TEST_FOLDER";

#[test]
fn a_kill_at_any_step_leaves_the_first_commits_whole_and_every_caller_told_the_truth() {
    if let (Ok(step), Ok(folder)) = (env::var(STEP), env::var(FOLDER)) {
        return write_until_killed(Path::new(&folder), step.parse().unwrap());
    }
    let mut kills = Vec::new();
    for step in 1.. {
        let folder = tempfile::tempdir().unwrap();
        block_on(created(folder.path()));
        let ended = run_writer(folder.path(), step);
        let stored = block_on(stored(folder.path()));
        let whole: Vec<Value> = (0..stored.len() as u64 / 2)
            .flat_map(|caller| [json!([caller, "a"]), json!([caller, "b"])])
            .collect();
        assert_eq!(stored, whole, "killed at step {step}");
        let commits = stored.len() / 2;
        let told = std::fs::read_to_string(folder.path().join("told")).unwrap_or_default();
        let told: Vec<usize> = told.lines().map(|line| line.parse().unwrap()).collect();
        for caller in &told {
            assert!(*caller < commits, "{caller} was told at step {step}");
        }
        if ended.success() {
            assert_eq!(told.len() as u64, CALLERS);
            break;
        }
        kills.push((commits, told.len()));
    }
    kills.dedup();
    let during_the_first = [(0, 0), (1, 0)];
    let during_the_group = [(1, 1), (CALLERS as usize, 1)];
    assert_eq!(kills, [during_the_first, during_the_group].concat());
}

fn run_writer(folder: &Path, step: usize) -> ExitStatus {
    let name = "a_kill_at_any_step_leaves_the_first_commits_whole_and_every_caller_told_the_truth";
    let mut writer = Command::new(env::current_exe().unwrap());
    writer.args(["--exact", name]);
    writer.env(STEP, step.to_string()).env(FOLDER, folder);
    writer.output().unwrap().status
}

async fn created(folder: &Path) {
    let storage = attnx_sqlite::open(folder.join("session.db")).unwrap();
    let session = Session::open(storage, NoClock).await.unwrap();
    session.close().await.unwrap();
}

async fn stored(folder: &Path) -> Vec<Value> {
    let storage = attnx_sqlite::open(folder.join("session.db")).unwrap();
    let session = Session::open(storage, NoClock).await.unwrap();
    let query = EntryQuery {
        conversation: ROOT_CONVERSATION,
        oldest: None,
        newest: None,
        order: Some(ScanOrder::Ascending),
    };
    let page = session.read(|records| records.scan_entries(query, 1000, None));
    let entries = page.await.unwrap().items;
    entries
        .into_iter()
        .map(|entry| entry.data.unwrap())
        .collect()
}

/// The first caller's commit is stored alone, and the others wait and are stored together.
fn write_until_killed(folder: &Path, step: usize) {
    let file = File::open(folder.join("session.db")).unwrap();
    let left = Rc::new(Cell::new(usize::MAX));
    let syncs = Rc::new(Cell::new(false));
    let all_came = Rc::new(Cell::new(true));
    let mortal = Mortal {
        file,
        left: left.clone(),
        syncs: syncs.clone(),
        all_came: all_came.clone(),
    };
    let storage = SqliteStorage::open(mortal).unwrap();
    let told = std::fs::File::create(folder.join("told")).unwrap();
    block_on(async {
        let session = Session::open(storage, NoClock).await.unwrap();
        left.set(step);
        syncs.set(false);
        all_came.set(false);
        let callers = (0..CALLERS).map(async |caller| {
            if caller > 0 {
                until(&syncs).await;
            }
            let commit = session.commit(async |tx| {
                for half in ["a", "b"] {
                    let entry = NewEntry {
                        kind: "message".into(),
                        data: Some(json!([caller, half])),
                        ..NewEntry::default()
                    };
                    tx.append_entry(ROOT_CONVERSATION, entry).await?;
                }
                Ok::<_, SessionError>(())
            });
            commit.await.unwrap();
            writeln!(&told, "{caller}").unwrap();
        });
        let come = async {
            until(&syncs).await;
            all_came.set(true);
        };
        join(join_all(callers), come).await;
    });
}

async fn until(it_is: &Cell<bool>) {
    poll_fn(|context| {
        if it_is.get() {
            return Poll::Ready(());
        }
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// A file whose process is killed after a number of steps. A sync ends once every caller has come.
struct Mortal {
    file: File,
    left: Rc<Cell<usize>>,
    syncs: Rc<Cell<bool>>,
    all_came: Rc<Cell<bool>>,
}

impl Mortal {
    fn step(&self) {
        let left = self.left.get() - 1;
        self.left.set(left);
        if left == 0 {
            let this = id().to_string();
            Command::new("kill")
                .args(["-KILL", &this])
                .status()
                .unwrap();
            unreachable!("this process was killed");
        }
    }
}

impl Sql for Mortal {
    fn query(&self, sql: &str, values: &[SqlValue]) -> Result<Vec<Vec<SqlValue>>, StorageError> {
        self.step();
        self.file.query(sql, values)
    }

    fn transaction(
        &self,
        work: &mut dyn FnMut() -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        self.file.transaction(&mut || {
            work()?;
            self.step();
            Ok(())
        })
    }

    fn sync(&self) -> LocalBoxFuture<'_, Result<(), StorageError>> {
        self.step();
        self.syncs.set(true);
        until(&self.all_came).map(Ok).boxed_local()
    }
}

struct NoClock;

impl Clock for NoClock {
    fn now(&self) -> u64 {
        0
    }

    fn sleep_until(&self, _: u64) -> LocalBoxFuture<'static, ()> {
        std::future::pending().boxed_local()
    }
}
