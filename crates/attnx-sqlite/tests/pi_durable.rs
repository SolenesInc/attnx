//! Runs the sessions in tests/pi-durable and compares what attnx stores with what pi-durable
//! stored for them. "record.mjs" there made those recordings.

mod host;

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::future::pending;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use attnx_kernel::*;
use host::Host;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

#[test]
fn a_session_stores_what_it_stores_in_pi_durable() {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/pi-durable/sessions");
    let files = std::fs::read_dir(folder).unwrap();
    let files = files.map(|file| file.unwrap().path());
    let scripts = files.filter(|file| !file.to_str().unwrap().ends_with(".stored.json"));
    let mut compared = 0;
    for script in scripts {
        let recorded = script.with_extension("stored.json");
        let (mut ours, mut theirs) = (run(json_file(&script)), json_file(&recorded));
        make_comparable(&mut ours);
        make_comparable(&mut theirs);
        compare(&script, &ours, &theirs);
        compared += 1;
    }
    assert_eq!(compared, 5);
}

fn json_file<T: serde::de::DeserializeOwned>(file: &PathBuf) -> T {
    let text = std::fs::read_to_string(file).unwrap();
    serde_json::from_str(&text).unwrap_or_else(|error| panic!("{}: {error}", file.display()))
}

fn compare(script: &Path, ours: &Value, theirs: &Value) {
    let script = script.file_stem().unwrap().display();
    for (part, theirs) in theirs.as_object().unwrap() {
        let ours = &ours[part];
        if let (Some(ours), Some(theirs)) = (ours.as_array(), theirs.as_array()) {
            for (ours, theirs) in ours.iter().zip(theirs) {
                assert_eq!(ours, theirs, "{script}: {part}");
            }
            assert_eq!(ours.len(), theirs.len(), "{script}: {part}");
        }
        assert_eq!(ours, theirs, "{script}: {part}");
    }
}

/// Takes out what differs by design. IDs become their rank among the records of the session,
/// because pi-durable also numbers documents of its own. Commit numbers go, because it writes what
/// follows from a change to a task in later commits. So do the words of errors that the engine
/// wrote, and the prefix of the memos that hold signals.
fn make_comparable(stored: &mut Value) {
    let mut ids = Vec::new();
    for (part, records) in stored.as_object().unwrap() {
        if part == "visible" || part == "answers" {
            continue;
        }
        let records = records.as_array().unwrap().iter();
        ids.extend(records.map(|record| match record.get("record") {
            Some(document) => document["id"].as_u64().unwrap(),
            None => record["id"].as_u64().unwrap(),
        }));
    }
    ids.sort_unstable();
    let ranks: HashMap<u64, usize> = ids.into_iter().zip(1..).collect();
    let visible = stored["visible"].as_object().unwrap();
    let visible: Map<String, Value> = visible
        .iter()
        .map(|(conversation, entries)| {
            let conversation: u64 = conversation.parse().unwrap();
            (ranks[&conversation].to_string(), entries.clone())
        })
        .collect();
    stored["visible"] = visible.into();
    simplify(stored, &ranks);
    for part in ["entries", "documents"] {
        let records = stored[part].as_array_mut().unwrap();
        records.sort_by_key(|record| {
            let id = record.get("record").unwrap_or(record)["id"].as_u64();
            id.unwrap()
        });
    }
}

fn simplify(value: &mut Value, ranks: &HashMap<u64, usize>) {
    let rank = |id: &mut Value| {
        if let Some(number) = id.as_u64() {
            *id = json!(ranks[&number]);
        }
    };
    match value {
        Value::Array(items) => items.iter_mut().for_each(|item| simplify(item, ranks)),
        Value::Object(fields) => {
            fields.retain(|name, _| !matches!(name.as_str(), "createdAt" | "retiredAt"));
            if fields.get("status") == Some(&json!("faulted")) {
                fields["error"]["message"] = json!("its words");
            }
            for (name, field) in fields {
                match name.as_str() {
                    "id" | "conversationId" | "taskId" | "byTaskId" | "at" | "head" | "target"
                    | "entry" | "answer" => rank(field),
                    "owner" if field.is_u64() => rank(field),
                    "on" | "ended" => field.as_array_mut().unwrap().iter_mut().for_each(rank),
                    "memos" => {
                        let memos = field.as_object_mut().unwrap();
                        let renamed = std::mem::take(memos).into_iter();
                        memos.extend(renamed.map(|(name, mut memo)| {
                            if name.ends_with("submission-settled/answered") {
                                simplify(&mut memo["value"], ranks);
                            }
                            (name.replace("pi.", ""), memo)
                        }));
                    }
                    "data" | "input" | "value" | "checkpoint" | "result" | "detail" => {}
                    _ if field
                        .as_array()
                        .is_some_and(|ids| ids.iter().all(Value::is_u64)) =>
                    {
                        field.as_array_mut().unwrap().iter_mut().for_each(rank);
                    }
                    _ => simplify(field, ranks),
                }
            }
        }
        _ => {}
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Move {
    commit: Option<Vec<Op>>,
    abort: Option<String>,
    abort_conversation: Option<String>,
    #[serde(default)]
    background: bool,
    pass: Option<u64>,
    #[serde(default)]
    crash: bool,
    #[serde(default)]
    reopen: bool,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", rename_all_fields = "camelCase")]
enum Op {
    Conversation {
        r#as: String,
        owner: Option<String>,
    },
    Fork {
        r#as: String,
        of: String,
        at: String,
        owner: Option<String>,
    },
    Entry {
        r#as: Option<String>,
        r#in: String,
        kind: String,
        model: Option<Vec<Value>>,
        #[serde(default, deserialize_with = "present")]
        data: Option<Value>,
        head: Option<String>,
        edits: Option<Vec<Edit>>,
    },
    Submission {
        r#as: String,
        r#in: String,
        request_id: Option<String>,
        notify: Option<Notify>,
        #[serde(flatten)]
        progress: SubmissionProgress,
    },
    Place {
        submission: String,
        entry: String,
    },
    Settle {
        submission: String,
        answer: Option<String>,
        reason: Option<String>,
        #[serde(default, deserialize_with = "present")]
        detail: Option<Value>,
    },
    Document {
        kind: String,
        of: Option<String>,
        key: Option<String>,
        set: Map<String, Value>,
    },
    Retire {
        kind: String,
        of: Option<String>,
        key: Option<String>,
    },
    Task {
        r#as: String,
        r#in: Option<String>,
        owner: Option<String>,
        #[serde(default)]
        background: bool,
        #[serde(default)]
        abandon_on_restart: bool,
        input: Value,
    },
    Signal {
        task: String,
        key: String,
        value: String,
    },
}

#[derive(Clone, Deserialize)]
struct Edit {
    target: String,
    #[serde(flatten)]
    action: ContextAction,
}

#[derive(Clone, Deserialize)]
struct Notify {
    task: String,
    key: String,
}

fn present<'de, D: serde::Deserializer<'de>>(value: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(value).map(Some)
}

/// What one phase of a scripted task does.
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct Phase {
    ops: Vec<Op>,
    memo: Option<Memo>,
    throws: Option<String>,
    hangs: bool,
    go: Option<String>,
    sleep: Option<Sleep>,
    wait: Option<Wait>,
    #[serde(deserialize_with = "present")]
    done: Option<Value>,
    fails: Option<String>,
    aborted: Option<String>,
}

#[derive(Deserialize)]
struct Memo {
    name: String,
    value: Value,
}

#[derive(Deserialize)]
struct Sleep {
    until: Option<u64>,
    #[serde(default)]
    signals: Vec<String>,
    then: String,
}

#[derive(Deserialize)]
struct Wait {
    on: Vec<String>,
    policy: JoinPolicy,
    then: String,
}

macro_rules! document {
    ($name:ident, $kind:literal, |$of:pat_param| -> $by:ty { $place:expr }) => {
        #[derive(Default, Serialize, Deserialize)]
        #[serde(transparent)]
        struct $name(Map<String, Value>);

        impl Document for $name {
            const KIND: &'static str = $kind;
            const VERSION: u32 = 1;
            type Of = $by;

            fn place($of: $by) -> Place {
                $place
            }

            fn checkpoint(&self, _: &[delta::Op], _: usize) -> bool {
                false
            }
        }
    };
}

const LATEST: History = History::Latest(LatestFork::Current);
const FRESH: History = History::Latest(LatestFork::Initial);
const AS_OF: History = History::Rewindable(RewindableFork::AsOf);
const KEPT: History = History::Rewindable(RewindableFork::Current);

document!(Notes, "notes", |of| -> ConversationId {
    Place::conversation(of, LATEST)
});
document!(Draft, "draft", |of| -> ConversationId {
    Place::conversation(of, FRESH)
});
document!(Plan, "plan", |of| -> ConversationId {
    Place::conversation(of, AS_OF)
});
document!(Todo, "todo", |(of, key)| -> (ConversationId, String) {
    Place::conversation(of, KEPT).member(key)
});
document!(Settings, "settings", |()| -> () { Place::session() });
document!(Progress, "progress", |of| -> TaskId { Place::task(of) });

#[derive(Serialize, Deserialize)]
struct Answer(String);

impl Signal for Answer {
    const NAME: &'static str = "answer";
    const VERSION: u32 = 1;
}

/// The IDs that the script gave names to, and what its signals were answered.
#[derive(Default)]
struct Names {
    ids: RefCell<HashMap<String, u64>>,
    answers: RefCell<Vec<Value>>,
}

impl Names {
    fn set(&self, name: impl Into<String>, id: u64) {
        self.ids.borrow_mut().insert(name.into(), id);
    }

    fn id(&self, name: &str, this: Option<TaskId>) -> u64 {
        match (name, this) {
            ("self", Some(task)) => task.0,
            _ => self.ids.borrow()[name],
        }
    }

    async fn apply(
        &self,
        tx: &mut Tx<'_>,
        ops: Vec<Op>,
        this: Option<TaskId>,
    ) -> Result<(), SessionError> {
        let id = |name: &str| self.id(name, this);
        let task = |name: Option<String>| name.map(|name| TaskId(id(&name)));
        for op in ops {
            match op {
                Op::Conversation { r#as, owner } => {
                    let conversation = tx.create_conversation(task(owner)).await?;
                    self.set(r#as, conversation.0);
                }
                Op::Fork {
                    r#as,
                    of,
                    at,
                    owner,
                } => {
                    let (of, at) = (ConversationId(id(&of)), EntryId(id(&at)));
                    let fork = tx.fork_conversation(of, at, task(owner)).await?;
                    self.set(r#as, fork.0);
                }
                Op::Entry {
                    r#as,
                    r#in,
                    kind,
                    model,
                    data,
                    head,
                    edits,
                } => {
                    let head = head.map(|head| match head.as_str() {
                        "self" => Head::Itself,
                        entry => Head::At(EntryId(id(entry))),
                    });
                    let edit = |edit: Edit| ContextEdit {
                        target: EntryId(id(&edit.target)),
                        action: edit.action,
                    };
                    let entry = NewEntry {
                        kind,
                        model,
                        data,
                        head,
                        edits: edits.map(|edits| edits.into_iter().map(edit).collect()),
                    };
                    let entry = tx.append_entry(ConversationId(id(&r#in)), entry).await?;
                    if let Some(name) = r#as {
                        self.set(name, entry.0);
                    }
                }
                Op::Submission {
                    r#as,
                    r#in,
                    request_id,
                    notify,
                    progress,
                } => {
                    let notify = notify.map(|notify| SubmissionNotify {
                        task_id: TaskId(id(&notify.task)),
                        key: notify.key,
                    });
                    let submission = NewSubmission {
                        conversation: ConversationId(id(&r#in)),
                        request_id,
                        notify,
                        progress,
                    };
                    let submission = tx.create_submission(submission).await?;
                    self.set(r#as, submission.0);
                }
                Op::Place { submission, entry } => {
                    let submission = SubmissionId(id(&submission));
                    tx.place_submission(submission, EntryId(id(&entry))).await?;
                }
                Op::Settle {
                    submission,
                    answer,
                    reason,
                    detail,
                } => {
                    let settlement = match answer {
                        Some(answer) => Settlement::Answered(EntryId(id(&answer))),
                        None => Settlement::Unanswered(Unanswered {
                            reason: reason.unwrap(),
                            detail,
                        }),
                    };
                    tx.settle_submission(SubmissionId(id(&submission)), settlement)
                        .await?;
                }
                Op::Document { kind, of, key, set } => {
                    let of = of.map(|of| id(&of)).unwrap_or_default();
                    let conversation = ConversationId(of);
                    let member = (conversation, key.unwrap_or_default());
                    let fields = match kind.as_str() {
                        "notes" => &mut tx.doc(conversation, Notes::default).await?.0,
                        "draft" => &mut tx.doc(conversation, Draft::default).await?.0,
                        "plan" => &mut tx.doc(conversation, Plan::default).await?.0,
                        "todo" => &mut tx.doc(member, Todo::default).await?.0,
                        "settings" => &mut tx.doc((), Settings::default).await?.0,
                        "progress" => &mut tx.doc(TaskId(of), Progress::default).await?.0,
                        other => panic!("no document {other}"),
                    };
                    fields.extend(set);
                }
                Op::Retire { kind, of, key } => {
                    assert_eq!(kind, "todo");
                    let conversation = ConversationId(id(&of.unwrap()));
                    tx.retire_doc::<Todo>((conversation, key.unwrap())).await?;
                }
                Op::Task {
                    r#as,
                    r#in,
                    owner,
                    background,
                    abandon_on_restart,
                    input,
                } => {
                    let owner = match (owner, r#in) {
                        (Some(owner), _) => TaskOwner::Task(TaskId(id(&owner))),
                        (None, Some(conversation)) => {
                            let conversation = ConversationId(id(&conversation));
                            match background {
                                true => TaskOwner::Background(conversation),
                                false => TaskOwner::Conversation(conversation),
                            }
                        }
                        (None, None) => panic!("{as} has no owner", r#as = r#as),
                    };
                    let task = match abandon_on_restart {
                        true => tx.create_task_for_now::<Scripted>(owner, input).await?,
                        false => tx.create_task::<Scripted>(owner, input).await?,
                    };
                    self.set(r#as, task.0);
                }
                Op::Signal { task, key, value } => {
                    let delivery = tx.signal(TaskId(id(&task)), &key, &Answer(value)).await?;
                    let answer = match delivery {
                        Delivery::Delivered => "delivered",
                        Delivery::Duplicate => "duplicate",
                        Delivery::Closed => "closed",
                        Delivery::NotFound => "not_found",
                    };
                    self.answers.borrow_mut().push(json!(answer));
                }
            }
        }
        Ok(())
    }
}

/// A task whose input says what each of its phases does.
struct Scripted(Rc<Names>);

#[derive(Serialize, Deserialize)]
struct At {
    phase: String,
}

impl Task for Scripted {
    const KIND: &'static str = "scripted";
    const VERSION: u32 = 1;
    type Input = Value;
    type Checkpoint = At;
    type Output = Value;

    fn start(_: &Value) -> At {
        At {
            phase: "start".into(),
        }
    }

    async fn run(&self, run: &Run<Self>, at: At) -> Result<(), TaskError> {
        self.phase(run, &at.phase).await
    }

    async fn abort(&self, run: &Run<Self>, _: At) -> Result<(), TaskError> {
        self.phase(run, "abort").await
    }
}

impl Scripted {
    async fn phase(&self, run: &Run<Self>, name: &str) -> Result<(), TaskError> {
        let asked_to = json!({"aborted": "asked to"});
        let script = run.input().get(name).unwrap_or(&asked_to);
        let script = Phase::deserialize(script)?;
        if let Some(memo) = script.memo {
            run.memo(&memo.name, memo.value).await?;
        }
        if let Some(why) = script.throws {
            return Err(TaskError::new(why));
        }
        if script.hangs {
            return pending().await;
        }
        run.commit(async |tx| {
            let this = Some(run.id());
            self.0.apply(tx, script.ops, this).await?;
            let at = |phase: String| At { phase };
            Ok::<_, SessionError>(if let Some(next) = script.go {
                Step::Go(at(next))
            } else if let Some(sleep) = script.sleep {
                Step::Sleep {
                    then: at(sleep.then),
                    until: sleep.until,
                    signals: sleep.signals.into_iter().map(Answer::key).collect(),
                }
            } else if let Some(wait) = script.wait {
                let on = wait.on.iter().map(|name| TaskId(self.0.id(name, this)));
                Step::Wait {
                    then: at(wait.then),
                    on: on.collect(),
                    policy: wait.policy,
                }
            } else if let Some(result) = script.done {
                Step::Done(result)
            } else if let Some(why) = script.fails {
                Step::Failed {
                    error: TaskError::new(why),
                    result: None,
                }
            } else if let Some(reason) = script.aborted {
                Step::Aborted {
                    reason: Some(reason),
                    result: None,
                }
            } else {
                Step::Stay
            })
        })
        .await?;
        Ok(())
    }
}

fn boot(host: &Host, names: &Rc<Names>) -> Session {
    let session = host.open();
    let tasks = Tasks::default().with(Scripted(names.clone()));
    let runner = Runner::new(session.clone(), tasks);
    host.spawn(async move {
        runner.serve().await;
    });
    session
}

fn run(script: Vec<Move>) -> Value {
    let host = Host::new();
    let names = Rc::new(Names::default());
    names.set("root", ROOT_CONVERSATION.0);
    let mut session = boot(&host, &names);
    for step in script {
        if let Some(ops) = step.commit {
            let commit = session.commit(async |tx| names.apply(tx, ops, None).await);
            host.run(commit).unwrap();
        }
        if let Some(task) = step.abort {
            let task = TaskId(names.id(&task, None));
            host.run(session.commit(async |tx| tx.abort_task(task).await))
                .unwrap();
        }
        if let Some(conversation) = step.abort_conversation {
            let conversation = ConversationId(names.id(&conversation, None));
            let abort = session.commit(async |tx| {
                tx.abort_conversation(conversation, step.background);
                Ok::<_, SessionError>(())
            });
            host.run(abort).unwrap();
        }
        host.pass(step.pass.unwrap_or(0));
        if step.crash {
            host.crash();
            session = boot(&host, &names);
        }
        if step.reopen {
            host.run(session.close()).unwrap();
            session = boot(&host, &names);
        }
        host.work();
    }
    let mut stored = host.run(stored(&session)).unwrap();
    stored["answers"] = names.answers.take().into();
    stored
}

async fn stored(session: &Session) -> Result<Value, SessionError> {
    const ALL: usize = 1000;
    let conversations = session
        .read(|records| records.scan_conversations(ConversationQuery::default(), ALL, None))
        .await?
        .items;
    let tasks = session
        .read(|records| records.scan_tasks(TaskQuery::default(), ALL, None))
        .await?
        .items;
    let submissions = session
        .read(|records| records.scan_submissions(SubmissionQuery::default(), ALL, None))
        .await?
        .items;
    let mut entries = BTreeMap::new();
    let mut visible = Map::new();
    for conversation in &conversations {
        let query = EntryQuery {
            conversation: conversation.id,
            oldest: None,
            newest: None,
            order: Some(ScanOrder::Ascending),
        };
        let page = session.read(|records| records.scan_entries(query, ALL, None));
        let seen = page.await?.items;
        let ids: Vec<EntryId> = seen.iter().map(|entry| entry.id).collect();
        visible.insert(conversation.id.to_string(), json!(ids));
        entries.extend(seen.into_iter().map(|entry| (entry.id, entry)));
    }
    let of_conversations = conversations.iter().map(|conversation| {
        let conversation_id = conversation.id;
        Scope::Conversation { conversation_id }
    });
    let of_tasks = tasks.iter().map(|task| Scope::Task { task_id: task.id });
    let mut documents = Vec::new();
    for scope in [Scope::Session]
        .into_iter()
        .chain(of_conversations)
        .chain(of_tasks)
    {
        let query = DocumentQuery {
            scope,
            at: Point::Current,
            kind: None,
        };
        let page = session.read(|records| records.scan_documents(query, ALL, None));
        for record in page.await?.items {
            let id = record.document.id;
            let content = session.read(|records| records.document(id, Point::Current));
            let content = content.await?.unwrap();
            documents.push(json!({
                "record": content.record,
                "version": content.version,
                "value": content.value,
                "deltasSinceBase": content.deltas_since_base,
            }));
        }
    }
    Ok(json!({
        "conversations": conversations,
        "visible": visible,
        "entries": entries.into_values().collect::<Vec<_>>(),
        "tasks": tasks,
        "submissions": submissions,
        "documents": documents,
    }))
}
