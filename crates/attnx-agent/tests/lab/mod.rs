//! An agent whose disk, clock and model a test controls.

#![allow(dead_code)]

#[path = "../../../attnx-sqlite/tests/host/mod.rs"]
mod machine;

use std::cell::RefCell;
use std::rc::Rc;

use attnx_agent::*;
use attnx_kernel::{
    Clock, Delivery, EntryId, EntryRecord, InputProgress, SessionError, SubmissionId,
    SubmissionProgress, Unanswered,
};
use attnx_models::*;
use attnx_telemetry::{Event, Telemetry};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
#[allow(unused_imports)]
pub use machine::{Host as Machine, set_work_drain};
use serde::Deserialize;
use serde_json::{Value, json};

/// An agent on a machine whose disk and clock the test controls, with a scripted model.
pub struct Lab {
    pub machine: Machine,
    pub agent: Agent,
    pub model: Rc<Scripted>,
    pub record: Record,
    /// Gives the host what one test needs beside the usual.
    more: fn(Host) -> Host,
}

/// What the tools and the telemetry of all processes saw.
#[derive(Clone, Default)]
pub struct Record {
    pub tools: Rc<RefCell<Vec<String>>>,
    pub events: Rc<RefCell<Vec<Event>>>,
}

impl Lab {
    pub fn new(turns: impl IntoIterator<Item = Turn>) -> Self {
        Lab::with(|host| host, turns)
    }

    pub fn with(more: fn(Host) -> Host, turns: impl IntoIterator<Item = Turn>) -> Self {
        let lab = Lab::open(Machine::new(), Record::default(), more, turns);
        lab.configure(|settings| settings.model = Some("scripted/one".parse().unwrap()));
        lab
    }

    fn open(
        machine: Machine,
        record: Record,
        more: fn(Host) -> Host,
        turns: impl IntoIterator<Item = Turn>,
    ) -> Self {
        let model = Rc::new(Scripted::new(turns));
        let host = Host::default()
            .provider(model.clone())
            .section(Section::new("style", |_| "Be brief.".into()))
            .telemetry(Telemetry::to({
                let events = record.events.clone();
                move |event| events.borrow_mut().push(event)
            }));
        let host = ["echo", "nap", "look"]
            .into_iter()
            .fold(host, |host, name| {
                host.tool(Bench {
                    name,
                    clock: Rc::new(machine.clock()),
                    log: record.tools.clone(),
                })
            });
        let agent = Agent::open(machine.storage(), machine.clock(), more(host));
        let agent = machine.run(agent).unwrap();
        machine.spawn({
            let runner = agent.runner().clone();
            async move { drop(runner.serve().await) }
        });
        Lab {
            machine,
            agent,
            model,
            record,
            more,
        }
    }

    /// The process is killed, and a new one starts with the rest of the script.
    pub fn crash(self, turns: impl IntoIterator<Item = Turn>) -> Self {
        let more = self.more;
        self.upgrade(more, turns)
    }

    /// The process is killed, and one with another host starts.
    pub fn upgrade(self, more: fn(Host) -> Host, turns: impl IntoIterator<Item = Turn>) -> Self {
        let Lab {
            machine, record, ..
        } = self;
        let said = record.tools.borrow().len();
        machine.crash();
        // What a future does when it is dropped, a killed process does not do.
        record.tools.borrow_mut().truncate(said);
        Lab::open(machine, record, more, turns)
    }

    pub fn chat(&self) -> Conversation {
        self.agent.root()
    }

    pub fn configure(&self, change: impl FnOnce(&mut Settings)) {
        self.machine.run(self.chat().configure(change)).unwrap();
    }

    pub fn send(&self, input: Input) -> SubmissionId {
        let id = self.machine.run(self.chat().submit(input)).unwrap();
        self.machine.work();
        id
    }

    pub fn say(&self, text: &str) -> SubmissionId {
        self.send(Input::text(text))
    }

    pub fn pass(&self, milliseconds: u64) {
        self.machine.pass(milliseconds);
    }

    pub fn live(&self) -> Live {
        let live = self.machine.run(self.chat().watch().next()).unwrap();
        live.unwrap_or_default()
    }

    pub fn entries(&self) -> Vec<EntryRecord> {
        self.machine.run(self.chat().entries(None)).unwrap()
    }

    pub fn fork(&self, at: EntryId) -> Conversation {
        let parent = self.chat().id();
        let session = self.agent.session();
        let fork = session.commit(async |tx| tx.fork_conversation(parent, at, None).await);
        let fork: Result<_, SessionError> = self.machine.run(fork);
        self.agent.conversation(fork.unwrap())
    }

    /// The conversation as a person would read it.
    pub fn transcript(&self) -> Vec<String> {
        let entries = self.entries().into_iter();
        let messages = entries.flat_map(|entry| entry.model.unwrap_or_default());
        messages
            .map(|message| line(&serde_json::from_value(message).unwrap()))
            .collect()
    }

    /// What the model saw in its last request.
    pub fn seen(&self) -> Vec<String> {
        let requests = self.model.requests();
        requests.last().unwrap().messages.iter().map(line).collect()
    }

    /// Why the submission has no answer.
    pub fn why(&self, id: SubmissionId) -> (String, Option<String>) {
        let waiting = self.chat().wait_for(id).now_or_never();
        match waiting
            .expect("the submission has settled")
            .unwrap()
            .progress
        {
            SubmissionProgress::Input(InputProgress::Unanswered {
                why: Unanswered { reason, detail },
                ..
            }) => (reason, detail.map(|detail| detail.as_str().unwrap().into())),
            other => panic!("{other:?}"),
        }
    }

    pub fn answer(&self, id: SubmissionId) -> String {
        let waiting = self.chat().wait_for(id).now_or_never();
        let SubmissionProgress::Input(InputProgress::Done { answer, .. }) = waiting
            .expect("the submission has settled")
            .unwrap()
            .progress
        else {
            panic!("the submission has no answer");
        };
        let entry = self.entries().into_iter().find(|entry| entry.id == answer);
        line(&serde_json::from_value(entry.unwrap().model.unwrap()[0].clone()).unwrap())
    }

    pub fn events(&self) -> Vec<Event> {
        let events = self.record.events.take().into_iter();
        events
            .filter(|event| !matches!(event, Event::Stored { .. }))
            .collect()
    }
}

pub fn line(message: &Message) -> String {
    let parts = |parts: &[Part]| {
        let texts = parts.iter().map(|part| match part {
            Part::Text { text } => text.as_str(),
            Part::Image { .. } => "<image>",
        });
        texts.collect::<Vec<_>>().join(" + ")
    };
    match message {
        Message::System(change) => {
            let sections = change.sections.iter();
            let sections = sections
                .map(|(name, text)| format!("{name}={}", text.as_deref().unwrap_or("gone")));
            let tools = change
                .tools_added
                .iter()
                .map(|tool| format!("+{}", tool.name));
            let gone = change
                .tools_removed
                .iter()
                .map(|tool| format!("-{}", tool.name));
            let all: Vec<String> = sections.chain(tools).chain(gone).collect();
            format!("system {}", all.join(" "))
        }
        Message::User(user) => format!("user {}", parts(&user.content)),
        Message::Assistant(answer) => {
            let blocks = answer.content.iter().map(|block| match block {
                Block::Text { text, .. } => text.clone(),
                Block::Thinking { thinking, .. } => format!("({thinking})"),
                Block::ToolCall(call) => format!("{}#{}", call.name, call.id),
            });
            let blocks = blocks.collect::<Vec<_>>().join(" ");
            match answer.stop_reason {
                StopReason::Stop | StopReason::ToolUse => format!("model {blocks}"),
                other => format!("model {blocks} [{other:?}]"),
            }
        }
        Message::ToolResult(result) => {
            let error = if result.is_error { " error" } else { "" };
            format!(
                "tool#{}{error} {}",
                result.tool_call_id,
                parts(&result.content)
            )
        }
    }
}

pub const SYSTEM: &str = "system style=Be brief. +echo +nap +look";

/// A tool whose arguments say what it does. `look` can run again after a crash.
pub struct Bench {
    pub name: &'static str,
    pub clock: Rc<dyn Clock>,
    pub log: Rc<RefCell<Vec<String>>>,
}

#[derive(Deserialize)]
pub struct Order {
    text: String,
    /// How long the tool takes.
    #[serde(default)]
    takes: u64,
    /// How long it then goes on in the background.
    goes_on: Option<u64>,
    /// A call in the background to stop.
    stops: Option<u64>,
}

pub struct Ending<'a>(&'a Bench, String);

impl Drop for Ending<'_> {
    fn drop(&mut self) {
        self.0.log.borrow_mut().push(format!("{} stopped", self.1));
    }
}

impl Tool for Bench {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: self.name.into(),
            description: "Says something, after some time.".into(),
            parameters: json!({"type": "object"}),
        }
    }

    fn can_repeat(&self) -> bool {
        self.name == "look"
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let Order {
                text,
                takes,
                goes_on,
                stops,
            } = call.arguments()?;
            if let Some(number) = stops {
                let stopped = call.stop(number).await?;
                return Ok(ToolOutput::text(format!("{text} {stopped}")));
            }
            let ending = Ending(self, text.clone());
            self.log.borrow_mut().push(format!("{text} began"));
            if takes > 0 {
                call.put_out(&format!("{text} so far\n"));
                self.clock.sleep_until(self.clock.now() + takes).await;
            }
            std::mem::forget(ending);
            match text.as_str() {
                "bad" => Err(ToolError::Failed("it broke".into())),
                _ => Ok(ToolOutput {
                    goes_on: goes_on.map(|takes| json!(takes)),
                    ..ToolOutput::text(text)
                }),
            }
        }
        .boxed_local()
    }

    fn go_on<'a>(
        &'a self,
        call: &'a Call<'a>,
        with: &'a Value,
    ) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let Order { text, .. } = call.arguments()?;
            let text = format!("later {text}");
            let ending = Ending(self, text.clone());
            self.log.borrow_mut().push(format!("{text} began"));
            let takes = with.as_u64().unwrap();
            self.clock.sleep_until(self.clock.now() + takes).await;
            std::mem::forget(ending);
            match text.as_str() {
                "later worse" => Err(ToolError::Failed("it broke".into())),
                _ => Ok(ToolOutput::text(text)),
            }
        }
        .boxed_local()
    }

    fn recall(&self, call: &ToolCall, with: &Value) -> String {
        format!("{} for {with}", call.arguments["text"])
    }
}

pub fn call(id: &str, text: &str) -> Turn {
    Turn::call(id, "echo", json!({"text": text}))
}

pub fn nap(id: &str, text: &str, takes: u64) -> Turn {
    Turn::call(id, "nap", json!({"text": text, "takes": takes}))
}

/// A call of `name` that is done at once, and goes on in the background.
pub fn later(id: &str, name: &str, text: &str, takes: u64) -> Turn {
    Turn::call(id, name, json!({"text": text, "goes_on": takes}))
}

pub fn decide(lab: &Lab, decision: Decision) -> Delivery {
    let tools = lab.live().tools;
    let asking = |slot: &&Slot| slot.status == SlotStatus::Asking;
    let call = tools.iter().find(asking).unwrap_or(&tools[0]).task;
    let delivery = lab.machine.run(lab.chat().decide(call, decision));
    lab.machine.work();
    delivery.unwrap()
}
