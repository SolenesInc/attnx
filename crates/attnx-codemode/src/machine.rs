//! The engine that runs a program. Nothing outside this file knows which one it is.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

thread_local! {
    static ACTIVE_VMS: Cell<usize> = const { Cell::new(0) };
}

/// Number of live PsychoScript VM sessions currently resident on this thread.
/// Drops to 0 when every waiting program has parked or finished.
pub fn active_vms() -> usize {
    ACTIVE_VMS.with(Cell::get)
}

use attnx_agent::{MAX_STORE_BYTES, MAX_STORE_VALUE_BYTES};
use psychoscript::{
    Clock, ClockProvider, CompileOptions, CompiledModule, Diagnostic, DiagnosticKind, HostCtx,
    Limits, LiveSession, ProgramOptions, Root, Runtime, SeededRandom, Val,
};
use serde_json::{Map, Value};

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
pub(crate) struct Machine {
    engine: LiveSession,
    /// The functions of the prelude.
    start: Root,
    hear: Root,
    time: Arc<AtomicU64>,
    told: Told,
    open: Rc<RefCell<Open>>,
    store: Rc<RefCell<StoreState>>,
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
    pub fn new(
        code: &str,
        tools: &[&str],
        start_values: &BTreeMap<String, Value>,
        now: u64,
        seed: u64,
    ) -> Result<Self, String> {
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
            let roots = set_up(cx, &prelude, &program, tools, (&told, &open, &store));
            roots.map_err(|error| cx.format_val(error))
        });
        let (start, hear) = roots.map_err(why)??;
        ACTIVE_VMS.with(|count| count.set(count.get() + 1));
        Ok(Machine {
            engine,
            start,
            hear,
            time,
            told,
            open,
            store,
        })
    }

    /// Per-key store mutations made by this program.
    pub fn take_store_updates(&mut self) -> BTreeMap<String, Option<Value>> {
        self.store.borrow_mut().take_updates()
    }

    /// Runs the program until it waits or ends.
    pub fn start(&mut self) -> Stretch {
        self.run(self.start, |_| Vec::new())
    }

    /// Gives the program the result of its call, and runs it until it waits again or ends.
    pub fn hear(&mut self, call: usize, at: u64, result: Result<Value, String>) -> Stretch {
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
        stretch
    }
}

impl Drop for Machine {
    fn drop(&mut self) {
        ACTIVE_VMS.with(|count| count.set(count.get().saturating_sub(1)));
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
    tools: &[&str],
    (told, open, store): (&Told, &Rc<RefCell<Open>>, &Rc<RefCell<StoreState>>),
) -> Result<(Root, Root), Val<'a>> {
    let names: Vec<Val> = tools.iter().map(|name| cx.string(name)).collect();
    let names = cx.array(&names);
    let (calls, open) = (told.clone(), open.clone());
    let ask = cx.local_fn("ask", move |cx, args| {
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
    let put_store = store.clone();
    let put = cx.local_fn("put", move |cx, args| {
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
    let get_store = store.clone();
    let get = cx.local_fn("get", move |cx, args| {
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
