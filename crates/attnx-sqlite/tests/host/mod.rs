//! A host whose disk and clock a test controls.

#![allow(dead_code)]

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::rc::Rc;
use std::task::{Poll, Waker};

use attnx_kernel::{Clock, Session, SessionError, Sql, SqlValue, SqliteStorage};
use attnx_sqlite::File;
use futures::FutureExt;
use futures::executor::LocalPool;
use futures::future::{LocalBoxFuture, RemoteHandle};
use futures::task::LocalSpawnExt;
use tempfile::TempDir;

pub struct Host {
    folder: TempDir,
    disk: Rc<Disk>,
    time: Rc<Time>,
    pool: RefCell<LocalPool>,
}

#[derive(Default)]
struct Disk {
    syncs: Cell<usize>,
    held: Cell<bool>,
    /// Syncs up to this one end also while the disk is held.
    finished: Cell<usize>,
    broken: Cell<bool>,
    unreadable: Cell<bool>,
    waiting: RefCell<Vec<Waker>>,
}

struct SlowFile(File, Rc<Disk>);

#[derive(Default)]
struct Time {
    now: Cell<u64>,
    sleepers: RefCell<Vec<Waker>>,
}

struct TestClock(Rc<Time>);

/// A call that the host works on beside the test.
pub struct Running<T>(Option<RemoteHandle<T>>);

impl<T: 'static> Running<T> {
    /// The answer, when there is one by now.
    pub fn answer(&mut self) -> Option<T> {
        let answer = self.0.as_mut()?.now_or_never();
        if answer.is_some() {
            self.0 = None;
        }
        answer
    }

    /// The caller loses interest.
    pub fn drop_it(self) {}
}

impl Host {
    pub fn new() -> Self {
        Host {
            folder: tempfile::tempdir().unwrap(),
            disk: Rc::default(),
            time: Rc::default(),
            pool: RefCell::default(),
        }
    }

    /// Opens the session that the disk holds, as a new process would.
    pub fn open(&self) -> Session {
        self.try_open().unwrap()
    }

    pub fn try_open(&self) -> Result<Session, SessionError> {
        let file = File::open(self.folder.path().join("session.db")).unwrap();
        let storage = SqliteStorage::open(SlowFile(file, self.disk.clone())).unwrap();
        self.run(Session::open(storage, TestClock(self.time.clone())))
    }

    /// Everything that runs is gone, as after a kill. What the disk holds stays.
    pub fn crash(&self) {
        self.pool.take();
        self.disk.waiting.take();
        self.time.sleepers.take();
    }

    /// Works on the call until it answers.
    pub fn run<T>(&self, call: impl Future<Output = T>) -> T {
        self.pool.borrow_mut().run_until(call)
    }

    /// Starts work that nobody asks for an answer.
    pub fn spawn(&self, work: impl Future<Output = ()> + 'static) {
        self.pool.borrow().spawner().spawn_local(work).unwrap();
        self.work();
    }

    /// Starts the call and works on everything until all of it waits for the disk.
    pub fn start<T: 'static>(&self, call: impl Future<Output = T> + 'static) -> Running<T> {
        let spawner = self.pool.borrow().spawner();
        let handle = spawner.spawn_local_with_handle(call).unwrap();
        self.work();
        Running(Some(handle))
    }

    pub fn work(&self) {
        self.pool.borrow_mut().run_until_stalled();
    }

    pub fn pass(&self, milliseconds: u64) {
        self.time.now.set(self.time.now.get() + milliseconds);
        self.time.sleepers.take().into_iter().for_each(Waker::wake);
        self.work();
    }

    /// From now on the disk keeps every sync waiting.
    pub fn hold_disk(&self) {
        self.disk.held.set(true);
    }

    /// Finishes the syncs that wait, and lets later ones through.
    pub fn release_disk(&self) {
        self.disk.held.set(false);
        self.wake();
    }

    /// Finishes the sync that waits. The next one waits again.
    pub fn finish_one_sync(&self) {
        self.disk.finished.set(self.disk.syncs.get());
        self.wake();
    }

    /// Every sync fails from now on, those that wait included.
    pub fn break_disk(&self) {
        self.disk.broken.set(true);
        self.wake();
    }

    pub fn break_reads(&self) {
        self.disk.unreadable.set(true);
    }

    pub fn repair_disk(&self) {
        self.disk.broken.set(false);
        self.disk.unreadable.set(false);
    }

    pub fn syncs(&self) -> usize {
        self.disk.syncs.get()
    }

    fn wake(&self) {
        self.disk.waiting.take().into_iter().for_each(Waker::wake);
        self.work();
    }
}

impl Sql for SlowFile {
    fn query(&self, sql: &str, values: &[SqlValue]) -> Result<Vec<Vec<SqlValue>>, String> {
        if self.1.unreadable.get() {
            return Err("the disk cannot be read".into());
        }
        self.0.query(sql, values)
    }

    fn transaction(&self, work: &mut dyn FnMut() -> Result<(), String>) -> Result<(), String> {
        self.0.transaction(work)
    }

    fn sync(&self) -> LocalBoxFuture<'_, Result<(), String>> {
        let disk = self.1.clone();
        let sync = disk.syncs.get() + 1;
        disk.syncs.set(sync);
        poll_fn(move |context| {
            if disk.broken.get() {
                return Poll::Ready(Err("the disk is gone".into()));
            }
            if !disk.held.get() || sync <= disk.finished.get() {
                return Poll::Ready(Ok(()));
            }
            disk.waiting.borrow_mut().push(context.waker().clone());
            Poll::Pending
        })
        .boxed_local()
    }
}

impl Clock for TestClock {
    fn now(&self) -> u64 {
        self.0.now.get()
    }

    fn sleep_until(&self, time: u64) -> LocalBoxFuture<'static, ()> {
        let clock = self.0.clone();
        poll_fn(move |context| {
            if clock.now.get() >= time {
                return Poll::Ready(());
            }
            clock.sleepers.borrow_mut().push(context.waker().clone());
            Poll::Pending
        })
        .boxed_local()
    }
}
