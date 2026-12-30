//! The engine that runs a program. Nothing outside this file knows which one it is.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use attnx_agent::{MAX_STORE_BYTES, MAX_STORE_VALUE_BYTES};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use psychoscript::{
    Clock, ClockProvider, CompileOptions, CompiledModule, Diagnostic, DiagnosticKind, HostCtx,
    Limits, LiveSession, ProgramOptions, Root, Runtime, SeededRandom, Val,
};
use serde_json::{Map, Value};

#[derive(Default)]
struct ThreadMetrics {
    active_vms: AtomicUsize,
    #[cfg(not(target_arch = "wasm32"))]
    in_flight: std::sync::Mutex<usize>,
    #[cfg(not(target_arch = "wasm32"))]
    in_flight_done: std::sync::Condvar,
}

thread_local! {
    static THREAD_METRICS: Arc<ThreadMetrics> = Arc::new(ThreadMetrics::default());
}

fn current_metrics() -> Arc<ThreadMetrics> {
    THREAD_METRICS.with(Arc::clone)
}

/// Number of live PsychoScript VM sessions owned by this session thread (including those running
/// on off-thread workers). Drops to 0 when every waiting program has parked or finished.
pub fn active_vms() -> usize {
    THREAD_METRICS.with(|metrics| metrics.active_vms.load(Ordering::Acquire))
}

#[cfg(not(target_arch = "wasm32"))]
mod sync_drain {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::{ThreadMetrics, current_metrics};

    /// RAII handle that settles an in-flight stretch at most once, whether the worker finishes,
    /// panics, or the session-thread future is dropped on cancellation.
    pub(crate) struct Ticket {
        metrics: Arc<ThreadMetrics>,
        settled: Arc<AtomicBool>,
    }

    impl Ticket {
        pub fn start(metrics: Arc<ThreadMetrics>) -> (Self, Self) {
            {
                let mut count = metrics.in_flight.lock().unwrap_or_else(|e| e.into_inner());
                *count += 1;
            }
            let settled = Arc::new(AtomicBool::new(false));
            (
                Ticket {
                    metrics: metrics.clone(),
                    settled: settled.clone(),
                },
                Ticket { metrics, settled },
            )
        }
    }

    impl Drop for Ticket {
        fn drop(&mut self) {
            if !self.settled.swap(true, Ordering::AcqRel) {
                let mut count = self
                    .metrics
                    .in_flight
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.metrics.in_flight_done.notify_all();
                }
            }
        }
    }

    /// Waits until every currently awaited off-thread code-mode stretch started by this thread
    /// finishes, returning whether any stretch was in flight. For synchronous
    /// `LocalPool::run_until_stalled` test harnesses that need to wake on off-thread completions
    /// without sleeping.
    pub fn wait_for_stretches() -> bool {
        let metrics = current_metrics();
        let mut count = metrics.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        if *count == 0 {
            return false;
        }
        while *count > 0 {
            count = metrics
                .in_flight_done
                .wait(count)
                .unwrap_or_else(|e| e.into_inner());
        }
        true
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[doc(hidden)]
pub use sync_drain::wait_for_stretches;

/// How many steps a program computes until its next call. The largest healthy one that was measured, a
/// diff of 1,500 by 1,500 lines, takes 117 million. A loop without an end reaches the limit after
/// 0.8 s, and in wasm after 6 s. There it can be the only limit on time, because Cloudflare stops the
/// clock while a program computes. For a regular expression it is the only one everywhere: the slowest
/// on plain text that was measured reached it after 3.6 s of computing.
const STEPS: u64 = 250_000_000;
/// How many milliseconds that can take, for steps that are long: 10 million of a loop that writes and
/// parses JSON take 20 s. The healthy programs took up to 0.2 s. The engine looks at the clock only
/// after 20,000 turns of a loop, so a loop that searched 1 MB of text ran for 5.2 s.
const TIME: u64 = 5000;
/// How many bytes a program holds. The largest healthy one, which counts what 100,000 lines of a log
/// say, holds 29 MB. With this limit the process grew by 33 to 85 MB, and by 153 MB when each turn split
/// a text into 100,000 parts. All that runs in an isolate on Cloudflare shares 128 MB.
const MEMORY: u64 = 64 << 20;
/// How many bytes the arguments of the calls hold that have no result yet. They are outside of
/// `MEMORY`. A model rarely has a file of more than 1 MB to write, and so many of them fit at once as
/// can run. Endless calls with 1 MB each made the process grow by 0.3 GB, and by 7.6 GB without this.
const ARGUMENTS: usize = 16 << 20;

const PRELUDE: &str = include_str!("prelude.js");

/// A program that runs. What it does follows from its code, the tools, its start values, the time,
/// the seed and what it hears, and from nothing else.
struct Machine {
    engine: LiveSession,
    /// The functions of the prelude.
    start: Root,
    hear: Root,
    time: Arc<AtomicU64>,
    told: Told,
    open: Rc<RefCell<Open>>,
    store: Rc<RefCell<StoreState>>,
    metrics: Arc<ThreadMetrics>,
}

struct StoreState {
    values: BTreeMap<String, Value>,
    entry_bytes: BTreeMap<String, usize>,
    total_bytes: usize,
    touched: BTreeSet<String>,
}

impl StoreState {
    fn from_start(start_values: &BTreeMap<String, Value>) -> Self {
        let mut entry_bytes = BTreeMap::new();
        let mut total_bytes = 0usize;
        for (key, value) in start_values {
            let bytes = key.len()
                + serde_json::to_string(value)
                    .expect("stored value is valid JSON")
                    .len();
            entry_bytes.insert(key.clone(), bytes);
            total_bytes += bytes;
        }
        StoreState {
            values: start_values.clone(),
            entry_bytes,
            total_bytes,
            touched: BTreeSet::new(),
        }
    }

    fn delete(&mut self, key: String) {
        if let Some(old) = self.entry_bytes.remove(&key) {
            self.total_bytes -= old;
        }
        self.values.remove(&key);
        self.touched.insert(key);
    }

    fn put(&mut self, key: String, raw: &str) -> Result<(), String> {
        if key.is_empty() {
            return Err("Stored key cannot be empty.".into());
        }
        if key.len() > MAX_STORE_BYTES {
            return Err(format!(
                "The store would hold {} bytes, over the {} KiB limit.",
                key.len(),
                MAX_STORE_BYTES / 1024
            ));
        }
        // Reject wildly oversized raw inputs before parsing so a single call cannot amplify
        // memory past a Durable Object isolate's budget.
        if raw.len() > MAX_STORE_VALUE_BYTES * 2 {
            return Err(format!(
                "Stored value for {key:?} is {} bytes, over the {} KiB limit.",
                raw.len(),
                MAX_STORE_VALUE_BYTES / 1024
            ));
        }
        let value: Value =
            serde_json::from_str(raw).map_err(|error| format!("cannot store {key:?}: {error}"))?;
        let value_bytes = serde_json::to_string(&value)
            .expect("parsed JSON value serializes")
            .len();
        if value_bytes > MAX_STORE_VALUE_BYTES {
            return Err(format!(
                "Stored value for {key:?} is {value_bytes} bytes, over the {} KiB limit.",
                MAX_STORE_VALUE_BYTES / 1024
            ));
        }
        let new_entry = key.len() + value_bytes;
        let old_entry = self.entry_bytes.get(&key).copied().unwrap_or(0);
        let next_total = self.total_bytes - old_entry + new_entry;
        if next_total > MAX_STORE_BYTES {
            return Err(format!(
                "The store would hold {next_total} bytes, over the {} KiB limit.",
                MAX_STORE_BYTES / 1024
            ));
        }
        self.total_bytes = next_total;
        self.entry_bytes.insert(key.clone(), new_entry);
        self.values.insert(key.clone(), value);
        self.touched.insert(key);
        Ok(())
    }

    fn take_updates(&mut self) -> BTreeMap<String, Option<Value>> {
        let touched = std::mem::take(&mut self.touched);
        touched
            .into_iter()
            .map(|key| {
                let value = self.values.remove(&key);
                (key, value)
            })
            .collect()
    }
}

/// The calls that have no result yet.
#[derive(Default)]
struct Open {
    made: usize,
    /// How many bytes the arguments of each call hold, by its number.
    bytes: HashMap<usize, usize>,
    all: usize,
}

/// What a program did until it waited or ended.
#[derive(Debug, Default)]
pub(crate) struct Stretch {
    /// The calls that it made, each with its tool and arguments.
    pub calls: Vec<(String, Map<String, Value>)>,
    /// What it wrote to the console.
    pub lines: Vec<String>,
    /// What it returned, or why it failed.
    pub end: Option<Result<Option<String>, String>>,
    /// Store mutations collected once the program ends with `Ok`.
    pub store_updates: BTreeMap<String, Option<Value>>,
}

type Told = Rc<RefCell<Stretch>>;

/// The time that a program sees. It stands still while the program computes.
struct Time(Arc<AtomicU64>);

impl ClockProvider for Time {
    fn now_ms(&self) -> Result<f64, String> {
        Ok(self.0.load(Ordering::Relaxed) as f64)
    }
}

impl Machine {
    /// Takes the body of an async function. Fails when that is no program.
    fn new(
        code: &str,
        tools: &[String],
        start_values: &BTreeMap<String, Value>,
        now: u64,
        seed: u64,
        cancelled: Arc<AtomicBool>,
        metrics: Arc<ThreadMetrics>,
    ) -> Result<Self, String> {
        if cancelled.load(Ordering::Acquire) {
            return Err("cancelled".into());
        }
        let time = Arc::new(AtomicU64::new(now));
        let limits = Limits {
            max_steps: Some(STEPS),
            timeout_ms: Some(TIME),
            clock: Clock::ThreadCpu,
            max_heap_bytes: Some(MEMORY),
            ..Limits::default()
        };
        let runtime = Runtime::make()
            .limits(limits)
            .clock(Time(time.clone()))
            .random(SeededRandom::new(seed));
        let prelude = runtime.compile_module(PRELUDE, "attnx").map_err(why)?;
        let program = format!("return (tools, store, load) => async () => {{\n{code}\n}};");
        let options = CompileOptions::new().typescript(true).line_offset(1);
        let program = runtime.compile_module_with(&program, "program", &options);
        let program = program.map_err(why)?;
        let (told, open) = (Told::default(), Rc::default());
        let store = Rc::new(RefCell::new(StoreState::from_start(start_values)));
        let options = ProgramOptions::default();
        let mut engine = LiveSession::start_boot_only(&runtime, &options).map_err(why)?;
        let roots = engine.enter(|cx| {
            let roots = set_up(
                cx,
                &prelude,
                &program,
                tools,
                (&told, &open, &store),
                &cancelled,
            );
            roots.map_err(|error| cx.format_val(error))
        });
        let (start, hear) = roots.map_err(why)??;
        metrics.active_vms.fetch_add(1, Ordering::AcqRel);
        Ok(Machine {
            engine,
            start,
            hear,
            time,
            told,
            open,
            store,
            metrics,
        })
    }

    /// Runs the program until it waits or ends.
    fn start(&mut self) -> Stretch {
        self.run(self.start, |_| Vec::new())
    }

    /// Gives the program the result of its call, and runs it until it waits again or ends.
    fn hear(&mut self, call: usize, at: u64, result: Result<Value, String>) -> Stretch {
        self.time.store(at, Ordering::Relaxed);
        self.open.borrow_mut().end(call);
        self.run(self.hear, |cx| {
            let (is_error, is_json, text) = match result {
                Ok(Value::String(text)) => (false, false, text),
                Ok(value) => (
                    false,
                    true,
                    serde_json::to_string(&value).expect("tool value is valid JSON"),
                ),
                Err(text) => (true, false, text),
            };
            let call = Val::num(call as f64);
            vec![
                call,
                Val::bool(is_error),
                Val::bool(is_json),
                cx.string(&text),
            ]
        })
    }

    /// Calls a function of the prelude, and then runs the jobs that this leaves behind. The program
    /// is always one of those jobs, because the engine frees no memory before the call has returned.
    fn run(
        &mut self,
        function: Root,
        arguments: impl for<'a> FnOnce(&mut HostCtx<'a>) -> Vec<Val<'a>>,
    ) -> Stretch {
        let ran = self.engine.enter(|cx| {
            let arguments = arguments(cx);
            let function = cx.get_root(function).unwrap_or(Val::undefined());
            let returned = cx.call(function, Val::undefined(), &arguments);
            returned.map(drop).map_err(|error| cx.format_val(error))
        });
        let mut stretch = self.told.take();
        stretch.lines = self.engine.take_logs();
        let unhandled = self.engine.take_unhandled_rejections().into_iter();
        let unhandled = unhandled.map(|error| format!("Nothing caught this error: {error}"));
        stretch.lines.extend(unhandled);
        if let Err(error) = ran.map_err(why).flatten() {
            stretch.end = Some(Err(error));
        }
        if matches!(stretch.end, Some(Ok(_))) {
            stretch.store_updates = self.store.borrow_mut().take_updates();
        }
        stretch
    }
}

impl Drop for Machine {
    fn drop(&mut self) {
        self.metrics.active_vms.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Drives a program's stretches off the session thread on native targets (with atomic
/// cancellation) and inline on `wasm32`.
pub(crate) struct Worker {
    #[cfg(not(target_arch = "wasm32"))]
    inner: NativeWorker,
    #[cfg(target_arch = "wasm32")]
    machine: Option<Machine>,
}

#[cfg(not(target_arch = "wasm32"))]
struct NativeWorker {
    cmd_tx: Option<std::sync::mpsc::Sender<WorkerCmd>>,
    cancelled: Arc<AtomicBool>,
    in_flight: bool,
    metrics: Arc<ThreadMetrics>,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[cfg(not(target_arch = "wasm32"))]
enum WorkerCmd {
    Hear {
        call: usize,
        at: u64,
        result: Result<Value, String>,
        reply: futures::channel::oneshot::Sender<Stretch>,
        ticket: sync_drain::Ticket,
    },
}

#[cfg(not(target_arch = "wasm32"))]
impl Drop for NativeWorker {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        // Dropping `cmd_tx` wakes an idle worker blocked on `cmd_rx.recv()`.
        drop(self.cmd_tx.take());
        // If no stretch is currently running (normal completion or VM parking), join so the VM
        // has finished dropping (`active_vms()` reflects 0) before drop returns. If a stretch is
        // actively running when cancelled, never stall the session thread waiting on it: the
        // worker observes `cancelled` at host callbacks (or its CPU/step limit) and exits on its
        // own.
        if !self.in_flight
            && let Some(thread) = self.thread.take()
        {
            let _ = thread.join();
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn finish_or_reply(
    machine: &mut Option<Machine>,
    stretch: Stretch,
    send: impl FnOnce(Stretch) -> bool,
    ticket: sync_drain::Ticket,
    cancelled: &AtomicBool,
) -> bool {
    let finished = stretch.end.is_some();
    if finished {
        // Drop the VM before replying so `active_vms()` is already decremented when the reply
        // arrives on the session thread.
        drop(machine.take());
    }
    let sent = send(stretch);
    drop(ticket);
    !finished && sent && !cancelled.load(Ordering::Acquire)
}

impl Worker {
    /// Compiles and runs the program's first stretch.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn start(
        code: String,
        tools: Vec<String>,
        start_values: BTreeMap<String, Value>,
        now: u64,
        seed: u64,
    ) -> LocalBoxFuture<'static, Result<(Self, Stretch), String>> {
        let metrics = current_metrics();
        async move {
            let cancelled = Arc::new(AtomicBool::new(false));
            let worker_cancelled = cancelled.clone();
            let worker_metrics = metrics.clone();
            let (cmd_tx, cmd_rx) = std::sync::mpsc::channel::<WorkerCmd>();
            let (first_tx, first_rx) =
                futures::channel::oneshot::channel::<Result<Stretch, String>>();
            let (session_ticket, worker_ticket) = sync_drain::Ticket::start(metrics.clone());

            let thread = std::thread::Builder::new()
                .name("attnx-codemode".into())
                .spawn(move || {
                    let first_ticket = worker_ticket;
                    let mut machine = match Machine::new(
                        &code,
                        &tools,
                        &start_values,
                        now,
                        seed,
                        worker_cancelled.clone(),
                        worker_metrics,
                    ) {
                        Ok(machine) => Some(machine),
                        Err(why) => {
                            let _ = first_tx.send(Err(why));
                            drop(first_ticket);
                            return;
                        }
                    };
                    if worker_cancelled.load(Ordering::Acquire) {
                        return;
                    }
                    let first = machine.as_mut().unwrap().start();
                    if !finish_or_reply(
                        &mut machine,
                        first,
                        |s| first_tx.send(Ok(s)).is_ok(),
                        first_ticket,
                        &worker_cancelled,
                    ) {
                        return;
                    }
                    while let Ok(WorkerCmd::Hear {
                        call,
                        at,
                        result,
                        reply,
                        ticket,
                    }) = cmd_rx.recv()
                    {
                        if worker_cancelled.load(Ordering::Acquire) {
                            return;
                        }
                        let stretch = machine.as_mut().unwrap().hear(call, at, result);
                        if !finish_or_reply(
                            &mut machine,
                            stretch,
                            |s| reply.send(s).is_ok(),
                            ticket,
                            &worker_cancelled,
                        ) {
                            return;
                        }
                    }
                })
                .map_err(|error| format!("Could not start the program worker: {error}"))?;

            let mut worker = Worker {
                inner: NativeWorker {
                    cmd_tx: Some(cmd_tx),
                    cancelled,
                    in_flight: true,
                    metrics,
                    thread: Some(thread),
                },
            };

            let outcome = first_rx
                .await
                .map_err(|_| "The program worker stopped unexpectedly.".to_owned())?;
            worker.inner.in_flight = false;
            drop(session_ticket);
            let stretch = outcome?;
            Ok((worker, stretch))
        }
        .boxed_local()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn hear<'a>(
        &'a mut self,
        call: usize,
        at: u64,
        result: Result<Value, String>,
    ) -> LocalBoxFuture<'a, Result<Stretch, String>> {
        async move {
            let Some(cmd_tx) = self.inner.cmd_tx.as_ref() else {
                return Err("The program worker is no longer running.".into());
            };
            let (reply_tx, reply_rx) = futures::channel::oneshot::channel();
            let (session_ticket, worker_ticket) =
                sync_drain::Ticket::start(self.inner.metrics.clone());
            self.inner.in_flight = true;
            if cmd_tx
                .send(WorkerCmd::Hear {
                    call,
                    at,
                    result,
                    reply: reply_tx,
                    ticket: worker_ticket,
                })
                .is_err()
            {
                self.inner.in_flight = false;
                drop(session_ticket);
                return Err("The program worker stopped unexpectedly.".into());
            }
            let stretch = reply_rx
                .await
                .map_err(|_| "The program worker stopped unexpectedly.".to_owned())?;
            self.inner.in_flight = false;
            drop(session_ticket);
            Ok(stretch)
        }
        .boxed_local()
    }

    /// Compiles and runs the program's first stretch inline on `wasm32`.
    #[cfg(target_arch = "wasm32")]
    pub fn start(
        code: String,
        tools: Vec<String>,
        start_values: BTreeMap<String, Value>,
        now: u64,
        seed: u64,
    ) -> LocalBoxFuture<'static, Result<(Self, Stretch), String>> {
        let outcome = Machine::new(
            &code,
            &tools,
            &start_values,
            now,
            seed,
            Arc::new(AtomicBool::new(false)),
            current_metrics(),
        )
        .map(|mut machine| {
            let stretch = machine.start();
            let machine = stretch.end.is_none().then_some(machine);
            (Worker { machine }, stretch)
        });
        futures::future::ready(outcome).boxed_local()
    }

    #[cfg(target_arch = "wasm32")]
    pub fn hear<'a>(
        &'a mut self,
        call: usize,
        at: u64,
        result: Result<Value, String>,
    ) -> LocalBoxFuture<'a, Result<Stretch, String>> {
        let outcome = match self.machine.as_mut() {
            Some(machine) => {
                let stretch = machine.hear(call, at, result);
                if stretch.end.is_some() {
                    self.machine = None;
                }
                Ok(stretch)
            }
            None => Err("The program worker is no longer running.".into()),
        };
        futures::future::ready(outcome).boxed_local()
    }
}

impl Open {
    fn begin(&mut self, bytes: usize) -> Result<(), String> {
        if self.all + bytes > ARGUMENTS {
            return Err(format!(
                "The calls that have no result yet would hold more than {} MB of arguments. Wait \
                 for some of them before you make more.",
                ARGUMENTS >> 20
            ));
        }
        self.bytes.insert(self.made, bytes);
        self.made += 1;
        self.all += bytes;
        Ok(())
    }

    fn end(&mut self, call: usize) {
        self.all -= self.bytes.remove(&call).unwrap_or_default();
    }
}

fn set_up<'a>(
    cx: &mut HostCtx<'a>,
    prelude: &CompiledModule,
    program: &CompiledModule,
    tools: &[String],
    (told, open, store): (&Told, &Rc<RefCell<Open>>, &Rc<RefCell<StoreState>>),
    cancelled: &Arc<AtomicBool>,
) -> Result<(Root, Root), Val<'a>> {
    let names: Vec<Val> = tools.iter().map(|name| cx.string(name)).collect();
    let names = cx.array(&names);
    let (calls, open, ask_cancel) = (told.clone(), open.clone(), cancelled.clone());
    let ask = cx.local_fn("ask", move |cx, args| {
        if ask_cancel.load(Ordering::Acquire) {
            return Err(cx.error("cancelled"));
        }
        let tool = text(cx, args.get(0)).unwrap_or_default();
        let arguments = text(cx, args.get(1)).unwrap_or_default();
        let read = serde_json::from_str(&arguments);
        let read = read
            .map_err(|error| cx.error(&format!("{tool} cannot take these arguments: {error}")))?;
        if let Err(full) = open.borrow_mut().begin(arguments.len()) {
            return Ok(cx.string(&full));
        }
        calls.borrow_mut().calls.push((tool, read));
        Ok(Val::undefined())
    })?;
    let ends = told.clone();
    let end = cx.local_fn("end", move |cx, args| {
        let text = text(cx, args.get(1));
        ends.borrow_mut().end = Some(match args.get(0).as_bool() {
            Some(true) => Err(text.unwrap_or_default()),
            _ => Ok(text),
        });
        Ok(Val::undefined())
    })?;
    let (put_store, put_cancel) = (store.clone(), cancelled.clone());
    let put = cx.local_fn("put", move |cx, args| {
        if put_cancel.load(Ordering::Acquire) {
            return Err(cx.error("cancelled"));
        }
        let key = text(cx, args.get(0)).unwrap_or_default();
        match text(cx, args.get(1)) {
            None => {
                put_store.borrow_mut().delete(key);
                Ok(Val::undefined())
            }
            Some(raw) => {
                put_store
                    .borrow_mut()
                    .put(key, &raw)
                    .map_err(|why| cx.error(&why))?;
                Ok(Val::undefined())
            }
        }
    })?;
    let (get_store, get_cancel) = (store.clone(), cancelled.clone());
    let get = cx.local_fn("get", move |cx, args| {
        if get_cancel.load(Ordering::Acquire) {
            return Err(cx.error("cancelled"));
        }
        let key = text(cx, args.get(0)).unwrap_or_default();
        let state = get_store.borrow();
        match state.values.get(&key) {
            Some(value) => {
                let raw = serde_json::to_string(value).expect("stored value is valid JSON");
                Ok(cx.string(&raw))
            }
            None => Ok(Val::undefined()),
        }
    })?;
    let none = Val::undefined();
    let prelude = cx.eval_compiled(prelude)?;
    let program = cx.eval_compiled(program)?;
    let bridge = cx.call(prelude, none, &[names, ask, end, put, get, program])?;
    let start = cx.get(bridge, "start")?;
    let hear = cx.get(bridge, "hear")?;
    let roots = cx.root(start).zip(cx.root(hear));
    roots.ok_or(none)
}

fn text<'a>(cx: &HostCtx<'a>, value: Val<'a>) -> Option<String> {
    cx.text(value).map(|text| text.into_owned())
}

fn why(error: Diagnostic) -> String {
    match error.kind {
        DiagnosticKind::StepExceeded | DiagnosticKind::TimeoutExceeded => {
            "It computed for too long without a call, so it was stopped. Let it do less at once, or \
             let a command do the work."
                .into()
        }
        DiagnosticKind::MemoryLimitExceeded
        | DiagnosticKind::ObjectLimitExceeded
        | DiagnosticKind::StringLimitExceeded => format!(
            "It held more than {} MB in memory, so it was stopped. Let it work on one part after \
             the other, or let a command do the work.",
            MEMORY >> 20
        ),
        _ => error.message_lossy(),
    }
}
