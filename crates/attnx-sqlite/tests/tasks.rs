//! What a task can rely on: through crashes, waits, signals and aborts.

mod host;

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::pending;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Wake, Waker};

use attnx_kernel::*;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::{LocalBoxFuture, select};
use host::Host;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const ROOT: ConversationId = ROOT_CONVERSATION;

type Phase = Box<dyn for<'a> Fn(&'a Run<Flow>, String) -> LocalBoxFuture<'a, Ended>>;
type Ended = Result<(), TaskError>;

/// A task whose input names what it does.
#[derive(Default)]
struct Flow {
    run: HashMap<&'static str, Phase>,
    abort: HashMap<&'static str, Phase>,
}

impl Flow {
    fn on(
        mut self,
        name: &'static str,
        phase: impl AsyncFn(&Run<Flow>, String) -> Ended + 'static,
    ) -> Self {
        self.run.insert(name, boxed(phase));
        self
    }

    fn on_abort(
        mut self,
        name: &'static str,
        phase: impl AsyncFn(&Run<Flow>, String) -> Ended + 'static,
    ) -> Self {
        self.abort.insert(name, boxed(phase));
        self
    }
}

fn boxed(phase: impl AsyncFn(&Run<Flow>, String) -> Ended + 'static) -> Phase {
    let phase = Rc::new(phase);
    Box::new(move |run, at| {
        let phase = phase.clone();
        async move { (*phase)(run, at).await }.boxed_local()
    })
}

impl Task for Flow {
    const KIND: &'static str = "flow";
    const VERSION: u32 = 1;
    type Input = String;
    type Checkpoint = String;
    type Output = String;

    fn start(_: &String) -> String {
        "start".into()
    }

    async fn run(&self, run: &Run<Self>, at: String) -> Ended {
        self.run[run.input().as_str()](run, at).await
    }

    /// Says that it was aborted, unless the test has a handler of its own.
    async fn abort(&self, run: &Run<Self>, at: String) -> Ended {
        if let Some(phase) = self.abort.get(run.input().as_str()) {
            return phase(run, at).await;
        }
        run.commit(async |tx| {
            say(tx, &format!("{} aborted", run.input())).await?;
            aborted()
        })
        .await?;
        Ok(())
    }
}

type Stepped = Result<Step<Flow>, SessionError>;

fn go(at: &str) -> Stepped {
    Ok(Step::Go(at.into()))
}

fn done(output: &str) -> Stepped {
    Ok(Step::Done(output.into()))
}

fn aborted() -> Stepped {
    Ok(Step::Aborted {
        reason: None,
        result: None,
    })
}

fn failed(why: &str) -> Stepped {
    Ok(Step::Failed {
        error: TaskError::new(why),
        result: None,
    })
}

fn wait(on: Vec<TaskId>, policy: JoinPolicy, then: &str) -> Stepped {
    Ok(Step::Wait {
        then: then.into(),
        on,
        policy,
    })
}

fn sleep(until: Option<u64>, keys: &[&str], then: &str) -> Stepped {
    Ok(Step::Sleep {
        then: then.into(),
        until,
        signals: keys.iter().map(|key| Answer::key(*key)).collect(),
    })
}

fn completed(output: &str) -> TaskOutcome {
    TaskOutcome::Completed {
        result: json!(output),
    }
}

const ABORTED: TaskOutcome = TaskOutcome::Aborted {
    reason: None,
    result: None,
};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Answer(String);

impl Signal for Answer {
    const NAME: &'static str = "answer";
    const VERSION: u32 = 2;

    fn migrate(stored: Value, version: u32) -> Result<Self, String> {
        Ok(Answer(format!("{} from {version}", stored["text"])))
    }
}

fn answer(text: &str) -> Answer {
    Answer(text.into())
}

async fn say(tx: &mut Tx<'_>, text: &str) -> Result<EntryId, SessionError> {
    let entry = NewEntry {
        kind: "message".into(),
        data: Some(json!(text)),
        ..NewEntry::default()
    };
    tx.append_entry(ROOT, entry).await
}

impl Host {
    /// Opens the session as a new process would, and runs its tasks.
    fn boot(&self, flow: Flow) -> Session {
        self.boot_with(Tasks::default().with(flow))
    }

    fn boot_with(&self, tasks: Tasks) -> Session {
        let session = self.open();
        self.serve(&session, tasks);
        session
    }

    fn serve(&self, session: &Session, tasks: Tasks) {
        let runner = Runner::new(session.clone(), tasks);
        self.spawn(async move {
            runner.serve().await;
        });
    }

    fn create(&self, session: &Session, owner: TaskOwner, name: &str) -> TaskId {
        let name = name.to_owned();
        let create = session.commit(async |tx| tx.create_task::<Flow>(owner, name).await);
        let id = self.run(create).unwrap();
        self.work();
        id
    }

    fn create_in_root(&self, session: &Session, name: &str) -> TaskId {
        self.create(session, TaskOwner::Conversation(ROOT), name)
    }

    fn record(&self, session: &Session, id: TaskId) -> TaskRecord {
        let record = self.run(session.read(|records| records.task(id)));
        record.unwrap().unwrap()
    }

    fn outcome(&self, session: &Session, id: TaskId) -> Option<TaskOutcome> {
        match self.record(session, id).state {
            TaskState::Terminal { outcome } => Some(outcome),
            _ => None,
        }
    }

    fn said(&self, session: &Session) -> Vec<String> {
        let page = session.read(|records| {
            let query = EntryQuery {
                conversation: ROOT,
                oldest: None,
                newest: None,
                order: Some(ScanOrder::Ascending),
            };
            records.scan_entries(query, 100, None)
        });
        let page = self.run(page).unwrap();
        let text = |entry: EntryRecord| entry.data.unwrap().as_str().unwrap().to_owned();
        page.items.into_iter().map(text).collect()
    }

    /// The tasks that the task owns, oldest first.
    fn below(&self, session: &Session, id: TaskId) -> Vec<TaskId> {
        let all = session.read(|records| records.scan_tasks(TaskQuery::default(), 100, None));
        let tasks = self.run(all).unwrap().items;
        let owned = tasks.iter().filter(|task| task.owner == Some(id));
        let mut owned: Vec<TaskId> = owned.map(|task| task.id).collect();
        owned.sort();
        owned
    }

    /// The conversation that the task owns.
    fn conversation_of_its_own(&self, session: &Session, id: TaskId) -> ConversationId {
        let query = ConversationQuery {
            owner_task: Some(id),
            ..ConversationQuery::default()
        };
        let owned = session.read(|records| records.scan_conversations(query, 1, None));
        self.run(owned).unwrap().items[0].id
    }

    fn abort(&self, session: &Session, id: TaskId) {
        self.run(session.commit(async |tx| tx.abort_task(id).await))
            .unwrap();
        self.work();
    }

    fn signal(&self, session: &Session, id: TaskId, key: &str, text: &str) -> Delivery {
        let delivery = session.commit(async |tx| tx.signal(id, key, &answer(text)).await);
        let delivery = self.run(delivery).unwrap();
        self.work();
        delivery
    }
}

/// Says each phase and goes on to the next, up to "c".
fn letters() -> Flow {
    Flow::default().on("letters", async |run, at| {
        run.commit(async |tx| {
            say(tx, &at).await?;
            match at.as_str() {
                "start" => go("a"),
                "a" => go("b"),
                "b" => go("c"),
                _ => done("z"),
            }
        })
        .await?;
        Ok(())
    })
}

#[test]
fn a_task_goes_through_its_phases_and_ends_with_a_result() {
    let host = Host::new();
    let session = host.boot(letters());
    let id = host.create_in_root(&session, "letters");
    assert_eq!(host.run(session.wait_for_task(id)), Ok(completed("z")));
    assert_eq!(host.said(&session), ["start", "a", "b", "c"]);
}

#[test]
fn a_phase_that_leaves_the_task_nowhere_to_go_faults_it() {
    let flow = Flow::default()
        .on("fails", async |_, _| Err(TaskError::new("no luck")))
        .on("returns", async |_, _| Ok(()))
        .on("repeats", async |run, at| {
            run.commit(async |_| go(&at)).await?;
            Ok(())
        });
    let host = Host::new();
    let session = host.boot(flow);
    for (name, why) in [
        ("fails", "no luck"),
        ("returns", "returned"),
        ("repeats", "returned"),
    ] {
        let id = host.create_in_root(&session, name);
        let outcome = host.run(session.wait_for_task(id)).unwrap();
        let TaskOutcome::Faulted { error } = outcome else {
            panic!("{name}: {outcome:?}");
        };
        assert!(error.message.contains(why), "{name}: {error:?}");
    }
}

#[test]
fn an_outcome_that_is_stored_stays_when_its_phase_fails_afterwards() {
    let flow = Flow::default().on("late", async |run, _| {
        run.commit(async |_| done("won")).await?;
        let again = run.commit(async |_| done("again")).await;
        assert!(matches!(again, Err(SessionError::Rejected(_))));
        Err(TaskError::new("too late"))
    });
    let host = Host::new();
    let session = host.boot(flow);
    let id = host.create_in_root(&session, "late");
    assert_eq!(host.run(session.wait_for_task(id)), Ok(completed("won")));
}

#[test]
fn a_crash_repeats_the_phase_it_cut_off_and_nothing_before_it() {
    let attempts = Rc::new(Cell::new(0));
    let flow = || {
        let attempts = attempts.clone();
        Flow::default().on("tool", async move |run, at| {
            if at == "start" {
                run.commit(async |tx| {
                    say(tx, "asked").await?;
                    go("call")
                })
                .await?;
                return Ok(());
            }
            attempts.set(attempts.get() + 1);
            let key = run.memo("key", format!("key {}", attempts.get())).await?;
            if attempts.get() == 1 {
                pending::<()>().await;
            }
            run.commit(async |tx| {
                say(tx, &format!("called with {key}")).await?;
                done("ok")
            })
            .await?;
            Ok(())
        })
    };
    let host = Host::new();
    let session = host.boot(flow());
    let id = host.create_in_root(&session, "tool");
    host.crash();

    let session = host.boot(flow());
    assert_eq!(host.run(session.wait_for_task(id)), Ok(completed("ok")));
    assert_eq!(host.said(&session), ["asked", "called with key 1"]);
    assert_eq!(attempts.get(), 2);
}

fn hangs() -> Flow {
    Flow::default().on("hangs", async |run, at| {
        run.commit(async |_| go(&at)).await?;
        pending().await
    })
}

#[test]
fn a_task_that_is_cut_off_again_and_again_faults() {
    let host = Host::new();
    let session = host.boot(hangs());
    let id = host.create_in_root(&session, "hangs");
    for _ in 0..4 {
        host.crash();
        let session = host.boot(hangs());
        host.work();
        assert_eq!(host.outcome(&session, id), None);
    }
    host.crash();
    let session = host.boot(hangs());
    let outcome = host.run(session.wait_for_task(id)).unwrap();
    assert!(matches!(outcome, TaskOutcome::Faulted { error } if error.message.contains("5 times")));
}

#[test]
fn a_task_that_gets_further_may_be_cut_off_as_often_again() {
    let lucky = Rc::new(Cell::new(false));
    let flow = || {
        let lucky = lucky.clone();
        Flow::default().on("tries", async move |run, at| {
            if lucky.take() {
                run.commit(async |_| go(&format!("{at} further"))).await?;
            }
            pending().await
        })
    };
    let host = Host::new();
    let id = host.create_in_root(&host.boot(flow()), "tries");
    for crash in 1..=8 {
        host.crash();
        lucky.set(crash == 4);
        let session = host.boot(flow());
        host.work();
        assert_eq!(host.outcome(&session, id), None, "crash {crash}");
    }
    host.crash();
    let session = host.boot(flow());
    let outcome = host.run(session.wait_for_task(id));
    assert!(matches!(outcome, Ok(TaskOutcome::Faulted { .. })));
}

#[test]
fn an_abort_gives_a_task_that_was_cut_off_too_often_its_handler() {
    let host = Host::new();
    let id = host.create_in_root(&host.boot(hangs()), "hangs");
    for _ in 0..4 {
        host.crash();
        host.boot(hangs());
        host.work();
    }
    host.crash();
    let session = host.open();
    assert_eq!(host.record(&session, id).restarts, Some(4));
    host.abort(&session, id);
    host.serve(&session, Tasks::default().with(hangs()));
    assert_eq!(host.run(session.wait_for_task(id)), Ok(ABORTED));
}

#[test]
fn a_task_that_is_stopped_in_order_was_not_cut_off() {
    let host = Host::new();
    let id = host.create_in_root(&host.open(), "hangs");
    for _ in 0..8 {
        let session = host.boot(hangs());
        let running = host.record(&session, id).state;
        assert!(matches!(running, TaskState::Running { .. }));
        host.run(session.close()).unwrap();
        let task = host.record(&host.open(), id);
        assert!(matches!(task.state, TaskState::Pending { .. }));
        assert_eq!(task.restarts, None);
    }
}

#[test]
fn a_task_that_finishes_too_late_for_a_close_was_not_cut_off() {
    let (flow, [gate]) = gates(["ends"]);
    let host = Host::new();
    let session = host.boot(flow);
    let id = host.create_in_root(&session, "ends");
    let (release, held) = oneshot::channel::<()>();
    let (holder, closer) = (session.clone(), session.clone());
    host.spawn(async move {
        let hold = holder.commit(async |_| {
            held.await.unwrap();
            Ok::<_, SessionError>(())
        });
        hold.await.unwrap();
    });
    let mut closed = host.start(async move { closer.close().await });
    gate.send(()).unwrap();
    host.work();
    release.send(()).unwrap();
    host.work();
    assert_eq!(closed.answer(), Some(Ok(())));
    let task = host.record(&host.open(), id);
    assert!(matches!(task.state, TaskState::Pending { .. }), "{task:?}");
    assert_eq!(task.restarts, None);
}

/// Waits for the answer "go", then ends as it says.
fn gated(flow: Flow) -> Flow {
    flow.on("gated", async |run, at| {
        if at == "start" {
            run.commit(async |_| sleep(None, &["go"], "woken")).await?;
            return Ok(());
        }
        let Some(Signalled::Value(Answer(text))) = run.signal("go").await? else {
            return Err(TaskError::new("woken without an answer"));
        };
        run.commit(async |tx| {
            say(tx, &text).await?;
            match text.as_str() {
                "fail" => failed("told to"),
                _ => done(&text),
            }
        })
        .await?;
        Ok(())
    })
}

/// Starts two gated tasks and waits for them.
fn joins(policy: JoinPolicy) -> impl AsyncFn(&Run<Flow>, String) -> Ended {
    async move |run, at| {
        if at == "start" {
            run.commit(async |tx| {
                let owner = TaskOwner::Task(run.id());
                let first = tx.create_task::<Flow>(owner, "gated".into()).await?;
                let second = tx.create_task::<Flow>(owner, "gated".into()).await?;
                wait(vec![first, second], policy, "joined")
            })
            .await?;
            return Ok(());
        }
        let Some(WakeReason::Tasks { ended }) = run.wake() else {
            return Err(TaskError::new("woken by something else"));
        };
        run.commit(async |_| done(&format!("{} ended", ended.len())))
            .await?;
        Ok(())
    }
}

fn family() -> Flow {
    gated(Flow::default())
        .on("all", joins(JoinPolicy::AllSettled))
        .on("any", joins(JoinPolicy::Any))
        .on("fail fast", joins(JoinPolicy::FailFast))
}

#[test]
fn a_wait_for_all_ends_when_the_last_task_has_ended_however_it_did() {
    let host = Host::new();
    let session = host.boot(family());
    let id = host.create_in_root(&session, "all");
    let [first, second] = host.below(&session, id)[..] else {
        panic!("two tasks");
    };
    host.signal(&session, first, "go", "fail");
    assert_eq!(host.outcome(&session, id), None);
    host.signal(&session, second, "go", "fine");
    assert_eq!(host.outcome(&session, id), Some(completed("2 ended")));
    assert_eq!(host.said(&session), ["fail", "fine"]);
}

#[test]
fn a_wait_that_fails_fast_aborts_the_rest() {
    let host = Host::new();
    let session = host.boot(family());
    let id = host.create_in_root(&session, "fail fast");
    let second = host.below(&session, id)[1];
    host.signal(&session, second, "go", "fail");
    assert_eq!(host.said(&session), ["fail", "gated aborted"]);
    assert_eq!(host.outcome(&session, id), Some(completed("2 ended")));
}

#[test]
fn a_task_that_failed_a_wait_is_not_aborted_itself() {
    let flow = gated(Flow::default())
        .on_abort("gated", async |_, _| pending().await)
        .on("fails", async |run, at| {
            run.commit(async |tx| {
                if at != "start" {
                    return failed("no money");
                }
                let owner = TaskOwner::Task(run.id());
                tx.create_task::<Flow>(owner, "gated".into()).await?;
                go("end")
            })
            .await?;
            Ok(())
        })
        .on("waits", async |run, _| {
            run.commit(async |tx| {
                let owner = TaskOwner::Task(run.id());
                let first = tx.create_task::<Flow>(owner, "fails".into()).await?;
                let second = tx.create_task::<Flow>(owner, "gated".into()).await?;
                wait(vec![first, second], JoinPolicy::FailFast, "joined")
            })
            .await?;
            Ok(())
        });
    let host = Host::new();
    let session = host.boot(flow);
    let id = host.create_in_root(&session, "waits");
    let below = host.below(&session, id);
    let aborted = |id: &TaskId| host.record(&session, *id).abort_requested;
    assert_eq!(below.iter().map(aborted).collect::<Vec<_>>(), [false, true]);
}

#[test]
fn an_owner_ends_after_everything_it_owns() {
    let host = Host::new();
    let session = host.boot(family());
    let id = host.create_in_root(&session, "any");
    let [first, second] = host.below(&session, id)[..] else {
        panic!("two tasks");
    };
    host.signal(&session, first, "go", "fine");
    let state = host.record(&session, id).state;
    let outcome = completed("1 ended");
    assert_eq!(state, TaskState::Completing { outcome });

    let waits = |session: &Session| {
        let (task, idle) = (session.clone(), session.clone());
        let task = host.start(async move { task.wait_for_task(id).await });
        let idle = host.start(async move { idle.wait_until_idle(None).await });
        (task, idle)
    };
    let (mut ended, mut idle) = waits(&session);
    assert!(ended.answer().is_none() && idle.answer().is_none());

    host.crash();
    let session = host.boot(family());
    let (mut ended, mut idle) = waits(&session);
    assert!(ended.answer().is_none() && idle.answer().is_none());
    host.signal(&session, second, "go", "late");
    assert_eq!(ended.answer(), Some(Ok(completed("1 ended"))));
    assert_eq!(idle.answer(), Some(Ok(())));
}

#[test]
fn a_task_that_fails_takes_the_work_it_owns_along() {
    let ends = |step: fn() -> Stepped| {
        async move |run: &Run<Flow>, at: String| {
            if at == "start" {
                run.commit(async |tx| {
                    let owner = TaskOwner::Task(run.id());
                    tx.create_task::<Flow>(owner, "gated".into()).await?;
                    go("end")
                })
                .await?;
                return Ok(());
            }
            run.commit(async |_| step()).await?;
            Ok(())
        }
    };
    let flow = gated(Flow::default())
        .on("fails", ends(|| failed("gave up")))
        .on("completes", ends(|| done("enough")));
    let host = Host::new();
    let session = host.boot(flow);
    let failing = host.create_in_root(&session, "fails");
    let failure = host.outcome(&session, failing);
    assert!(matches!(failure, Some(TaskOutcome::Failed { .. })));
    assert_eq!(host.said(&session), ["gated aborted"]);

    let completing = host.create_in_root(&session, "completes");
    let below = host.below(&session, completing)[0];
    assert_eq!(host.outcome(&session, below), None);
    host.signal(&session, below, "go", "fine");
    assert_eq!(
        host.outcome(&session, completing),
        Some(completed("enough"))
    );
}

#[test]
fn a_wait_that_could_never_end_is_refused() {
    let waits_for = |choose: fn(&Run<Flow>) -> TaskId, policy| {
        async move |run: &Run<Flow>, at: String| {
            let step = match at.as_str() {
                "start" => wait(vec![choose(run)], policy, "waited"),
                _ => done("waited"),
            };
            run.commit(async |_| step).await?;
            Ok(())
        }
    };
    let all = JoinPolicy::AllSettled;
    let flow = Flow::default()
        .on("itself", waits_for(|run| run.id(), all))
        .on("nothing", waits_for(|_| TaskId(999), all))
        .on("owner", waits_for(|run| run.record().owner.unwrap(), all))
        .on(
            "the one before",
            waits_for(|run| TaskId(run.id().0 - 1), all),
        )
        .on("the next one", waits_for(|run| TaskId(run.id().0 + 1), all))
        .on(
            "a stranger",
            waits_for(|run| TaskId(run.id().0 - 1), JoinPolicy::FailFast),
        )
        .on("owns one", async |run, at| {
            if at == "start" {
                run.commit(async |tx| {
                    let owner = TaskOwner::Task(run.id());
                    tx.create_task::<Flow>(owner, "owner".into()).await?;
                    go("hang")
                })
                .await?;
                return Ok(());
            }
            pending().await
        });
    let host = Host::new();
    let session = host.boot(flow);
    let faulted = |id| {
        matches!(
            host.outcome(&session, id),
            Some(TaskOutcome::Faulted { .. })
        )
    };
    let owner = host.create_in_root(&session, "owns one");
    assert!(faulted(host.below(&session, owner)[0]));
    for name in ["a stranger", "itself", "nothing"] {
        assert!(faulted(host.create_in_root(&session, name)), "{name}");
    }

    let both = session.commit(async |tx| {
        let owner = TaskOwner::Conversation(ROOT);
        let first = tx.create_task::<Flow>(owner, "the next one".into()).await?;
        let second = tx.create_task::<Flow>(owner, "the one before".into());
        Ok::<_, SessionError>([first, second.await?])
    });
    let both = host.run(both).unwrap();
    host.work();
    let refused = both.iter().filter(|id| faulted(**id)).count();
    assert_eq!(refused, 1);
    let waited = both.map(|id| host.outcome(&session, id) == Some(completed("waited")));
    assert!(waited.contains(&true));
}

/// Each starts the next one and then hangs.
fn chain() -> Flow {
    let starts = |next: Option<&'static str>| {
        async move |run: &Run<Flow>, at: String| {
            if at == "hang" {
                return pending().await;
            }
            run.commit(async |tx| {
                if let Some(next) = next {
                    let owner = TaskOwner::Task(run.id());
                    tx.create_task::<Flow>(owner, next.into()).await?;
                }
                go("hang")
            })
            .await?;
            Ok(())
        }
    };
    Flow::default()
        .on("top", starts(Some("middle")))
        .on("middle", starts(Some("bottom")))
        .on("bottom", starts(None))
}

#[test]
fn an_abort_ends_the_work_below_first() {
    let host = Host::new();
    let session = host.boot(chain());
    let id = host.create_in_root(&session, "top");
    host.abort(&session, id);
    assert_eq!(host.outcome(&session, id), Some(ABORTED));
    let order = ["bottom aborted", "middle aborted", "top aborted"];
    assert_eq!(host.said(&session), order);
}

#[test]
fn an_abort_goes_on_after_a_crash() {
    let host = Host::new();
    let session = host.boot(chain());
    let id = host.create_in_root(&session, "top");
    host.crash();
    let session = host.open();
    host.abort(&session, id);
    host.crash();
    let session = host.boot(chain());
    assert_eq!(host.run(session.wait_for_task(id)), Ok(ABORTED));
    let order = ["bottom aborted", "middle aborted", "top aborted"];
    assert_eq!(host.said(&session), order);
}

#[test]
fn a_task_that_aborts_itself_cleans_up_after_the_work_below() {
    let flow = Flow::default()
        .on("hangs", async |_, _| pending().await)
        .on_abort("hangs", async |run, _| {
            for step in ["a", "b", "c"] {
                run.memo(step, ()).await?;
            }
            run.commit(async |tx| {
                say(tx, "hangs aborted").await?;
                aborted()
            })
            .await?;
            Ok(())
        })
        .on("gives up", async |run, at| {
            run.commit(async |tx| {
                if at == "start" {
                    let owner = TaskOwner::Task(run.id());
                    tx.create_task::<Flow>(owner, "hangs".into()).await?;
                    return go("give up");
                }
                tx.abort_task(run.id()).await?;
                go("never")
            })
            .await?;
            Ok(())
        });
    let host = Host::new();
    let session = host.boot(flow);
    let id = host.create_in_root(&session, "gives up");
    assert_eq!(host.said(&session), ["hangs aborted", "gives up aborted"]);
    assert_eq!(host.outcome(&session, id), Some(ABORTED));
}

struct Underway(Rc<Cell<usize>>);

impl Drop for Underway {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

#[test]
fn an_abort_stops_the_phase_before_its_handler_runs() {
    let underway = Rc::new(Cell::new(0));
    let (runs, sees) = (underway.clone(), underway.clone());
    let flow = Flow::default()
        .on("tool", async move |_, _| {
            runs.set(runs.get() + 1);
            let _underway = Underway(runs.clone());
            pending().await
        })
        .on_abort("tool", async move |run, _| {
            let left = format!("{} underway", sees.get());
            run.commit(async |tx| {
                say(tx, &left).await?;
                aborted()
            })
            .await?;
            Ok(())
        });
    let host = Host::new();
    let session = host.boot(flow);
    let id = host.create_in_root(&session, "tool");
    assert_eq!(underway.get(), 1);
    host.abort(&session, id);
    assert_eq!(host.said(&session), ["0 underway"]);
}

#[test]
fn a_task_that_is_aborted_while_its_start_is_stored_does_not_begin() {
    let flow = Flow::default().on("pays", async |_, _| panic!("it paid"));
    let host = Host::new();
    let session = host.boot(flow);
    host.hold_disk();
    let (creator, aborter) = (session.clone(), session.clone());
    let create = async |tx: &mut Tx<'_>| {
        let owner = TaskOwner::Conversation(ROOT);
        tx.create_task::<Flow>(owner, "pays".into()).await
    };
    let mut created = host.start(async move { creator.commit(create).await });
    host.finish_one_sync();
    let id = created.answer().unwrap().unwrap();
    let abort = async move |tx: &mut Tx<'_>| tx.abort_task(id).await;
    let mut aborted = host.start(async move { aborter.commit(abort).await });
    host.release_disk();
    assert_eq!(aborted.answer(), Some(Ok(true)));
    assert_eq!(host.outcome(&session, id), Some(ABORTED));
}

#[test]
fn a_task_that_is_aborted_between_two_phases_does_not_begin_the_next() {
    let (go_on, wait) = oneshot::channel::<()>();
    let wait = Rc::new(RefCell::new(Some(wait)));
    let flow = Flow::default().on("pays", async move |run, at| {
        if at != "start" {
            panic!("it paid");
        }
        run.commit(async |_| go("pay")).await?;
        let wait = wait.take().unwrap();
        wait.await.unwrap();
        Ok(())
    });
    let host = Host::new();
    let session = host.boot(flow);
    let id = host.create_in_root(&session, "pays");
    host.hold_disk();
    let (sender, aborter) = (session.clone(), session.clone());
    let signal = async move |tx: &mut Tx<'_>| tx.signal(id, "a", &answer("x")).await;
    let _signalled = host.start(async move { sender.commit(signal).await });
    go_on.send(()).unwrap();
    host.work();
    let abort = async move |tx: &mut Tx<'_>| tx.abort_task(id).await;
    let mut aborted = host.start(async move { aborter.commit(abort).await });
    host.release_disk();
    assert_eq!(aborted.answer(), Some(Ok(true)));
    assert_eq!(host.outcome(&session, id), Some(ABORTED));
}

#[test]
fn a_commit_that_a_phase_asks_for_after_an_abort_is_refused() {
    let (go_on, wait) = oneshot::channel::<()>();
    let wait = Rc::new(RefCell::new(Some(wait)));
    let flow = Flow::default().on("racer", async move |run, _| {
        let wait = wait.take().unwrap();
        wait.await.unwrap();
        run.commit(async |tx| {
            say(tx, "too late").await?;
            done("won")
        })
        .await?;
        Ok(())
    });
    let host = Host::new();
    let session = host.boot(flow);
    let id = host.create_in_root(&session, "racer");
    let (release, held) = oneshot::channel::<()>();
    let (holder, aborter) = (session.clone(), session.clone());
    host.spawn(async move {
        let hold = holder.commit(async |_| {
            held.await.unwrap();
            Ok::<_, SessionError>(())
        });
        hold.await.unwrap();
    });
    host.spawn(async move {
        let abort = aborter.commit(async |tx| tx.abort_task(id).await);
        abort.await.unwrap();
    });
    go_on.send(()).unwrap();
    host.work();
    release.send(()).unwrap();
    host.work();
    assert_eq!(host.outcome(&session, id), Some(ABORTED));
    assert_eq!(host.said(&session), ["racer aborted"]);
}

#[test]
fn an_abort_handler_that_does_not_end_its_task_faults_it() {
    let flow = Flow::default()
        .on("returns", async |_, _| pending().await)
        .on_abort("returns", async |_, _| Ok(()))
        .on("sleeps", async |_, _| pending().await)
        .on_abort("sleeps", async |run, _| {
            run.commit(async |_| sleep(Some(10), &[], "later")).await?;
            Ok(())
        });
    let host = Host::new();
    let session = host.boot(flow);
    for name in ["returns", "sleeps"] {
        let id = host.create_in_root(&session, name);
        host.abort(&session, id);
        let outcome = host.outcome(&session, id);
        assert!(
            matches!(outcome, Some(TaskOutcome::Faulted { .. })),
            "{name}: {outcome:?}"
        );
    }
}

#[test]
fn a_task_that_fails_right_after_its_abort_still_gets_its_handler() {
    let (fail, fails) = oneshot::channel::<()>();
    let fails = Rc::new(RefCell::new(Some(fails)));
    let flow = Flow::default().on("fails", async move |_, _| {
        let fails = fails.take().unwrap();
        fails.await.unwrap();
        Err(TaskError::new("no luck"))
    });
    let host = Host::new();
    let session = host.boot(flow);
    let id = host.create_in_root(&session, "fails");
    let (go_on, held) = oneshot::channel::<()>();
    let (first, second) = (session.clone(), session.clone());
    let _first = host.start(async move {
        let hold = async |_: &mut Tx<'_>| {
            held.await.unwrap();
            Ok::<_, SessionError>(())
        };
        first.commit(hold).await
    });
    let abort = async move { second.commit(async |tx| tx.abort_task(id).await).await };
    let _second = host.start(abort);
    fail.send(()).unwrap();
    host.work();
    go_on.send(()).unwrap();
    host.work();
    assert_eq!(host.outcome(&session, id), Some(ABORTED));
}

/// Starts a task in a conversation of its own, and then hangs or ends.
fn delegates() -> Flow {
    let delegate = |ends: bool| {
        async move |run: &Run<Flow>, at: String| match at.as_str() {
            "start" => {
                run.commit(async |tx| {
                    let inner = tx.create_conversation(Some(run.id())).await?;
                    if !ends {
                        let owner = TaskOwner::Conversation(inner);
                        tx.create_task::<Flow>(owner, "gated".into()).await?;
                    }
                    go("end")
                })
                .await?;
                Ok(())
            }
            _ if ends => {
                run.commit(async |_| done("ended")).await?;
                Ok(())
            }
            _ => pending().await,
        }
    };
    gated(chain())
        .on("delegates", delegate(false))
        .on("leaves a conversation", delegate(true))
        .on("holds", async |run, at| {
            if at == "hang" {
                return pending().await;
            }
            run.commit(async |tx| {
                let owner = TaskOwner::Task(run.id());
                tx.create_task::<Flow>(owner, "leaves a conversation".into())
                    .await?;
                go("hang")
            })
            .await?;
            Ok(())
        })
}

#[test]
fn aborting_a_conversation_spares_background_work_unless_it_is_asked_for() {
    let host = Host::new();
    let session = host.boot(delegates());
    let front = host.create_in_root(&session, "delegates");
    let back = host.create(&session, TaskOwner::Background(ROOT), "top");
    let idle = session.clone();
    let mut idle = host.start(async move { idle.wait_until_idle(Some(ROOT)).await });
    assert!(idle.answer().is_none());

    let abort = |background| {
        host.run(
            session
                .commit(async |tx| Ok::<_, SessionError>(tx.abort_conversation(ROOT, background))),
        )
        .unwrap();
        host.work();
    };
    abort(false);
    assert_eq!(host.outcome(&session, front), Some(ABORTED));
    assert_eq!(host.said(&session), ["gated aborted", "delegates aborted"]);
    assert_eq!(host.outcome(&session, back), None);
    assert_eq!(idle.answer(), Some(Ok(())));

    abort(true);
    assert_eq!(host.outcome(&session, back), Some(ABORTED));
}

#[test]
fn a_task_ends_after_the_work_that_its_last_commit_left_in_its_conversation() {
    let flow = gated(Flow::default()).on("leaves", async |run, at| {
        run.commit(async |tx| {
            if at == "start" {
                return go(&tx.create_conversation(Some(run.id())).await?.0.to_string());
            }
            let owner = TaskOwner::Conversation(ConversationId(at.parse().unwrap()));
            tx.create_task::<Flow>(owner, "gated".into()).await?;
            done("left")
        })
        .await?;
        Ok(())
    });
    let host = Host::new();
    let session = host.boot(flow);
    let id = host.create_in_root(&session, "leaves");
    assert_eq!(host.outcome(&session, id), None);
    let own = host.conversation_of_its_own(&session, id);
    let all = session.read(|records| records.scan_tasks(TaskQuery::default(), 100, None));
    let tasks = host.run(all).unwrap().items;
    let left = tasks.iter().find(|task| task.conversation_id == own);
    host.signal(&session, left.unwrap().id, "go", "fine");
    assert_eq!(host.outcome(&session, id), Some(completed("left")));
}

#[test]
fn work_in_the_conversation_of_an_ended_task_belongs_to_the_owner_above() {
    for crash in [false, true] {
        let host = Host::new();
        let mut session = host.boot(delegates());
        let holder = host.create_in_root(&session, "holds");
        let ended = host.below(&session, holder)[0];
        assert_eq!(host.outcome(&session, ended), Some(completed("ended")));
        let inner = (1..20).map(ConversationId).find(|id| {
            let conversation = host.run(session.read(|records| records.conversation(*id)));
            let owner = conversation.unwrap().and_then(|found| found.owner);
            owner.is_some_and(|owner| owner.task_id == ended)
        });
        let late = host.create(&session, TaskOwner::Conversation(inner.unwrap()), "gated");
        if crash {
            host.crash();
            session = host.boot(delegates());
        }
        host.abort(&session, holder);
        assert_eq!(host.outcome(&session, late), Some(ABORTED));
        assert_eq!(host.said(&session), ["gated aborted", "holds aborted"]);
    }
}

#[test]
fn new_work_in_a_conversation_whose_owner_is_ending_is_aborted_too() {
    let opens = |fails: bool| {
        async move |run: &Run<Flow>, at: String| {
            if at == "start" {
                run.commit(async |tx| {
                    let inner = tx.create_conversation(Some(run.id())).await?;
                    let owner = TaskOwner::Conversation(inner);
                    tx.create_task::<Flow>(owner, "slow".into()).await?;
                    go("end")
                })
                .await?;
                return Ok(());
            }
            if !fails {
                return pending().await;
            }
            run.commit(async |_| failed("gave up")).await?;
            Ok(())
        }
    };
    for name in ["is aborted", "fails"] {
        let (finish, wait) = oneshot::channel::<()>();
        let wait = Rc::new(RefCell::new(Some(wait)));
        let flow = Flow::default()
            .on("is aborted", opens(false))
            .on("fails", opens(true))
            .on("slow", async |_, _| pending().await)
            .on_abort("slow", async move |run, _| {
                let wait = wait.take().unwrap();
                wait.await.unwrap();
                run.commit(async |_| aborted()).await?;
                Ok(())
            })
            .on("late", async |_, _| panic!("it began"));
        let host = Host::new();
        let session = host.boot(flow);
        let owner = host.create_in_root(&session, name);
        host.abort(&session, owner);
        let slow = host.conversation_of_its_own(&session, owner);
        let late = host.create(&session, TaskOwner::Conversation(slow), "late");
        assert_eq!(host.outcome(&session, late), Some(ABORTED));
        finish.send(()).unwrap();
        host.work();
        assert!(host.outcome(&session, owner).is_some());
    }
}

#[test]
fn new_work_below_a_failed_owner_is_aborted_as_by_a_request_also_after_a_restart() {
    let flow = || {
        Flow::default()
            .on("fails", async |run, at| {
                run.commit(async |tx| {
                    if at == "end" {
                        return failed("gave up");
                    }
                    let inner = tx.create_conversation(Some(run.id())).await?;
                    let owner = TaskOwner::Conversation(inner);
                    tx.create_task::<Flow>(owner, "slow".into()).await?;
                    go("end")
                })
                .await?;
                Ok(())
            })
            .on("slow", async |_, _| pending().await)
            .on_abort("slow", async |_, _| pending().await)
    };
    let host = Host::new();
    let session = host.boot(flow());
    let create = session.commit(async |tx| {
        tx.create_task_for_now::<Flow>(TaskOwner::Conversation(ROOT), "fails".into())
            .await
    });
    let owner = host.run(create).unwrap();
    host.work();
    host.crash();
    let session = host.boot(flow());
    let inner = host.conversation_of_its_own(&session, owner);
    let late = host.create(&session, TaskOwner::Conversation(inner), "slow");
    let late = host.record(&session, late);
    assert_eq!((late.abort_requested, late.abort_reason), (true, None));
}

#[test]
fn only_a_task_that_goes_on_can_own_new_work() {
    let flow = gated(hangs()).on_abort("hangs", async |_, _| pending().await);
    let host = Host::new();
    let session = host.boot(flow);
    let ended = host.create_in_root(&session, "gated");
    host.signal(&session, ended, "go", "fine");
    let aborted = host.create_in_root(&session, "hangs");
    host.abort(&session, aborted);
    for owner in [ended, aborted, TaskId(999)] {
        let task = host.run(session.commit(async |tx| {
            tx.create_task::<Flow>(TaskOwner::Task(owner), "gated".into())
                .await
        }));
        assert!(matches!(task, Err(SessionError::Rejected(_))));
        let conversation =
            host.run(session.commit(async |tx| tx.create_conversation(Some(owner)).await));
        assert!(matches!(conversation, Err(SessionError::Rejected(_))));
    }
}

#[test]
fn a_task_for_this_process_outlives_a_runner() {
    let host = Host::new();
    let session = host.open();
    let create = session.commit(async |tx| {
        let owner = TaskOwner::Conversation(ROOT);
        tx.create_task_for_now::<Flow>(owner, "gated".into()).await
    });
    let id = host.run(create).unwrap();
    for _ in 0..2 {
        let runner = Runner::new(session.clone(), Tasks::default().with(gated(hangs())));
        assert_eq!(host.run(runner.drive()), Ok(Next::Idle));
    }
    assert!(!host.record(&session, id).abort_requested);
}

#[test]
fn a_task_for_this_process_is_aborted_by_the_next_one() {
    let host = Host::new();
    let session = host.boot(hangs());
    let create = session.commit(async |tx| {
        let owner = TaskOwner::Conversation(ROOT);
        tx.create_task_for_now::<Flow>(owner, "hangs".into()).await
    });
    let id = host.run(create).unwrap();
    host.work();
    assert_eq!(host.outcome(&session, id), None);
    host.crash();
    let session = host.boot(hangs());
    assert_eq!(host.run(session.wait_for_task(id)), Ok(ABORTED));
    let reason = host.record(&session, id).abort_reason;
    assert_eq!(reason, Some(AbortReason::Restart));
}

/// Sleeps until 100 or an answer, and says what woke it.
fn asks() -> Flow {
    Flow::default().on("asks", async |run, at| {
        if at == "start" {
            run.commit(async |_| sleep(Some(100), &["a", "b"], "woken"))
                .await?;
            return Ok(());
        }
        let woken = match run.wake() {
            Some(WakeReason::Signal(key)) => match run.signal(&key.key).await? {
                Some(Signalled::Value(Answer(text))) => format!("{} {text}", key.key),
                other => format!("{other:?}"),
            },
            Some(WakeReason::Expired) => match run.signal::<Answer>("a").await? {
                Some(Signalled::Expired) => "expired".into(),
                other => format!("{other:?}"),
            },
            other => format!("{other:?}"),
        };
        if at == "woken" {
            run.commit(async |tx| {
                say(tx, &woken).await?;
                go("hang")
            })
            .await?;
        }
        pending().await
    })
}

#[test]
fn a_sleep_ends_on_time_also_in_the_next_process() {
    let naps = || {
        Flow::default().on("naps", async |run, at| {
            let step = match at.as_str() {
                "start" => sleep(Some(100), &[], "rested"),
                _ => done(&format!("{:?}", run.wake().unwrap())),
            };
            run.commit(async |_| step).await?;
            Ok(())
        })
    };
    let host = Host::new();
    let session = host.open();
    let tasks = Tasks::default().with(naps());
    let runner = Runner::new(session.clone(), tasks);
    assert_eq!(host.run(runner.drive()), Ok(Next::Idle));
    let id = host.create_in_root(&session, "naps");
    assert_eq!(host.run(runner.drive()), Ok(Next::WakeAt(100)));
    host.run(session.close()).unwrap();

    let session = host.boot(naps());
    host.pass(99);
    assert_eq!(host.outcome(&session, id), None);
    host.pass(1);
    assert_eq!(host.outcome(&session, id), Some(completed("Time")));
}

#[test]
fn a_task_wakes_on_the_first_value_that_reaches_it() {
    let host = Host::new();
    let session = host.boot(asks());
    let id = host.create_in_root(&session, "asks");
    assert_eq!(
        host.signal(&session, id, "elsewhere", "no"),
        Delivery::Delivered
    );
    assert_eq!(host.said(&session), [""; 0]);
    host.crash();
    let session = host.boot(asks());
    assert_eq!(host.signal(&session, id, "b", "yes"), Delivery::Delivered);
    assert_eq!(host.said(&session), ["b yes"]);
    assert_eq!(host.signal(&session, id, "b", "again"), Delivery::Duplicate);
    assert_eq!(
        host.signal(&session, TaskId(999), "b", "x"),
        Delivery::NotFound
    );
    host.abort(&session, id);
    assert_eq!(host.signal(&session, id, "a", "x"), Delivery::Closed);
}

#[test]
fn a_value_that_comes_before_the_sleep_wakes_it_at_once() {
    let host = Host::new();
    let session = host.boot(asks());
    let create = session.commit(async |tx| {
        let owner = TaskOwner::Conversation(ROOT);
        let id = tx.create_task::<Flow>(owner, "asks".into()).await?;
        let first = tx.signal(id, "b", &answer("second key")).await?;
        let second = tx.signal(id, "a", &answer("first key")).await?;
        let again = tx.signal(id, "a", &answer("again")).await?;
        Ok::<_, SessionError>([first, second, again])
    });
    let answers = [
        Delivery::Delivered,
        Delivery::Delivered,
        Delivery::Duplicate,
    ];
    assert_eq!(host.run(create), Ok(answers));
    host.work();
    assert_eq!(host.said(&session), ["a first key"]);
}

#[test]
fn a_value_that_comes_after_the_deadline_is_refused() {
    let host = Host::new();
    let session = host.boot(asks());
    let served = host.create_in_root(&session, "asks");
    host.pass(100);
    assert_eq!(host.said(&session), ["expired"]);
    assert_eq!(host.signal(&session, served, "a", "late"), Delivery::Closed);

    let host = Host::new();
    let id = host.create_in_root(&host.boot(asks()), "asks");
    host.crash();
    host.pass(100);
    let session = host.open();
    assert_eq!(host.signal(&session, id, "a", "late"), Delivery::Closed);
    host.serve(&session, Tasks::default().with(asks()));
    host.work();
    assert_eq!(host.said(&session), ["expired"]);
}

#[test]
fn a_key_serves_one_wait() {
    let flow = Flow::default().on("asks twice", async |run, _| {
        run.commit(async |_| sleep(None, &["a"], "again")).await?;
        Ok(())
    });
    let host = Host::new();
    let session = host.boot(flow);
    let id = host.create_in_root(&session, "asks twice");
    host.signal(&session, id, "a", "yes");
    let outcome = host.outcome(&session, id);
    assert!(
        matches!(outcome, Some(TaskOutcome::Faulted { .. })),
        "{outcome:?}"
    );
}

/// The answer as version 1 stored it.
#[derive(Serialize, Deserialize)]
struct OldAnswer {
    text: String,
}

impl Signal for OldAnswer {
    const NAME: &'static str = Answer::NAME;
    const VERSION: u32 = 1;
}

#[test]
fn a_value_of_an_older_version_is_migrated_when_it_is_read() {
    let host = Host::new();
    let session = host.boot(asks());
    let id = host.create_in_root(&session, "asks");
    let old = OldAnswer { text: "hi".into() };
    host.run(session.commit(async |tx| tx.signal(id, "a", &old).await))
        .unwrap();
    host.work();
    assert_eq!(host.said(&session), ["a \"hi\" from 1"]);
}

#[test]
fn a_submission_tells_the_task_that_asked_how_it_settled() {
    let flow = Flow::default().on("supervises", async |run, at| {
        if at == "start" {
            run.commit(async |tx| {
                let key = "answered".to_owned();
                tx.create_submission(NewSubmission {
                    conversation: ROOT,
                    request_id: Some("r1".into()),
                    notify: Some(SubmissionNotify {
                        task_id: run.id(),
                        key: key.clone(),
                    }),
                    progress: SubmissionProgress::Input(InputProgress::Queued),
                })
                .await?;
                Ok::<_, SessionError>(Step::Sleep {
                    then: "settled".into(),
                    until: None,
                    signals: vec![SubmissionSettled::key(key)],
                })
            })
            .await?;
            return Ok(());
        }
        let settled = run.signal::<SubmissionSettled>("answered").await?;
        let Some(Signalled::Value(SubmissionSettled(submission))) = settled else {
            return Err(TaskError::new("nothing settled"));
        };
        run.commit(async |_| done(&format!("{:?}", submission.status())))
            .await?;
        Ok(())
    });
    let host = Host::new();
    let session = host.boot(flow);
    let id = host.create_in_root(&session, "supervises");
    assert_eq!(host.outcome(&session, id), None);
    let settle = session.commit(async |tx| {
        let submission = tx.submission_by_request(ROOT, "r1").await?.unwrap().id;
        let entry = say(tx, "the question").await?;
        tx.place_submission(submission, entry).await?;
        let answer = say(tx, "the answer").await?;
        tx.settle_submission(submission, Settlement::Answered(answer))
            .await
    });
    host.run(settle).unwrap();
    host.work();
    assert_eq!(host.outcome(&session, id), Some(completed("Done")));
}

/// What "flow" became in a later version of the program.
struct Newer;

impl Task for Newer {
    const KIND: &'static str = Flow::KIND;
    const VERSION: u32 = 2;
    type Input = Vec<String>;
    type Checkpoint = Vec<String>;
    type Output = String;

    fn start(_: &Vec<String>) -> Vec<String> {
        Vec::new()
    }

    async fn run(&self, run: &Run<Self>, at: Vec<String>) -> Ended {
        run.commit(async |_| {
            let output = format!("{} at {}", run.input().join(","), at.join(","));
            Ok::<_, SessionError>(Step::Done(output))
        })
        .await?;
        Ok(())
    }

    async fn abort(&self, _: &Run<Self>, _: Vec<String>) -> Ended {
        Ok(())
    }

    fn migrate(input: Value, at: Value, _: u32) -> Result<(Vec<String>, Vec<String>), String> {
        match (input.as_str(), at.as_str()) {
            (Some("letters"), _) => Err("letters are gone".into()),
            (Some(input), Some(at)) => Ok((vec![input.into()], vec![at.into()])),
            _ => Err("not a flow".into()),
        }
    }
}

/// "flow" with another checkpoint, whose author forgot to say so.
struct Reshaped;

impl Task for Reshaped {
    const KIND: &'static str = Flow::KIND;
    const VERSION: u32 = Flow::VERSION;
    type Input = String;
    type Checkpoint = u32;
    type Output = String;

    fn start(_: &String) -> u32 {
        0
    }

    async fn run(&self, _: &Run<Self>, _: u32) -> Ended {
        Ok(())
    }

    async fn abort(&self, _: &Run<Self>, _: u32) -> Ended {
        Ok(())
    }
}

#[test]
fn a_task_that_its_definition_cannot_read_waits_for_one_that_can() {
    let host = Host::new();
    let session = host.open();
    let id = host.create_in_root(&session, "letters");
    let runner = Runner::new(session.clone(), Tasks::default().with(Reshaped));
    let served = runner.clone();
    host.spawn(async move {
        served.serve().await;
    });
    let blocked = runner.blocked();
    assert!(matches!(&blocked[..], [(of, Blocked::Unreadable(_))] if *of == id));
    let waits = host.record(&session, id);
    assert!(matches!(waits.state, TaskState::Pending { .. }));
    host.run(session.close()).unwrap();
    let session = host.boot(letters());
    assert_eq!(host.outcome(&session, id), Some(completed("z")));
}

/// A later "flow" that never ends by itself.
struct Lingers;

impl Task for Lingers {
    const KIND: &'static str = Flow::KIND;
    const VERSION: u32 = 2;
    type Input = String;
    type Checkpoint = String;
    type Output = String;

    fn start(_: &String) -> String {
        String::new()
    }

    async fn run(&self, _: &Run<Self>, _: String) -> Ended {
        pending().await
    }

    async fn abort(&self, run: &Run<Self>, _: String) -> Ended {
        run.commit(async |tx| {
            say(tx, &format!("{} aborted", run.input())).await?;
            Ok::<_, SessionError>(Step::Done(String::new()))
        })
        .await?;
        Ok(())
    }

    fn migrate(input: Value, _: Value, _: u32) -> Result<(String, String), String> {
        Ok((input.as_str().unwrap().into(), String::new()))
    }
}

#[test]
fn a_task_that_is_aborted_while_it_is_migrated_still_ends_after_the_work_below() {
    let host = Host::new();
    let id = host.create_in_root(&host.boot(chain()), "top");
    host.crash();
    let session = host.open();
    host.hold_disk();
    host.serve(&session, Tasks::default().with(Lingers));
    host.finish_one_sync();
    let aborter = session.clone();
    let abort = async move |tx: &mut Tx<'_>| tx.abort_task(id).await;
    let mut aborted = host.start(async move { aborter.commit(abort).await });
    host.release_disk();
    assert_eq!(aborted.answer(), Some(Ok(true)));
    let order = ["bottom aborted", "middle aborted", "top aborted"];
    assert_eq!(host.said(&session), order);
}

/// A later "flow" that expects another input than it finds.
struct Careless;

impl Task for Careless {
    const KIND: &'static str = Flow::KIND;
    const VERSION: u32 = 2;
    type Input = String;
    type Checkpoint = String;
    type Output = String;

    fn start(_: &String) -> String {
        String::new()
    }

    async fn run(&self, _: &Run<Self>, _: String) -> Ended {
        Ok(())
    }

    async fn abort(&self, _: &Run<Self>, _: String) -> Ended {
        Ok(())
    }

    fn migrate(input: Value, _: Value, _: u32) -> Result<(String, String), String> {
        Ok((input["name"].as_str().unwrap().into(), String::new()))
    }
}

#[test]
fn a_migration_that_panics_faults_only_that_task_without_crashing() {
    let host = Host::new();
    let id = host.create_in_root(&host.open(), "hangs");
    let session = host.boot_with(Tasks::default().with(Careless));
    let outcome = host.outcome(&session, id);
    assert!(
        matches!(
            &outcome,
            Some(TaskOutcome::Faulted { error }) if error.message.contains("task panicked:")
        ),
        "{outcome:?}"
    );
}

#[test]
fn a_task_waits_for_a_program_that_can_run_it() {
    let host = Host::new();
    let session = host.open();
    let hangs_id = host.create_in_root(&session, "hangs");
    let letters_id = host.create_in_root(&session, "letters");
    let start = |tasks| {
        let session = host.open();
        let runner = Runner::new(session.clone(), tasks);
        assert_eq!(host.run(runner.drive()), Ok(Next::Idle));
        let mut blocked = runner.blocked();
        blocked.sort_by_key(|(id, _)| *id);
        (session, blocked)
    };
    let (session, blocked) = start(Tasks::default());
    let missing = Blocked::MissingTask;
    assert_eq!(
        blocked,
        [(hangs_id, missing.clone()), (letters_id, missing)]
    );
    host.run(session.close()).unwrap();

    let (session, blocked) = start(Tasks::default().with(Newer));
    let gone = Blocked::MigrationFailed("letters are gone".into());
    assert_eq!(blocked, [(letters_id, gone)]);
    let migrated = completed("hangs at start");
    assert_eq!(host.outcome(&session, hangs_id), Some(migrated));
    let newer = session.commit(async |tx| {
        let owner = TaskOwner::Conversation(ROOT);
        tx.create_task::<Newer>(owner, vec!["new".into()]).await
    });
    let newer = host.run(newer).unwrap();
    host.run(session.close()).unwrap();

    let (session, blocked) = start(Tasks::default().with(letters()));
    assert_eq!(blocked, [(newer, Blocked::TaskTooOld)]);
    assert_eq!(host.outcome(&session, letters_id), Some(completed("z")));
}

/// A task with a number, which JSON cannot always hold.
struct Divides;

impl Task for Divides {
    const KIND: &'static str = "divides";
    const VERSION: u32 = 1;
    type Input = f64;
    type Checkpoint = f64;
    type Output = f64;

    fn start(by: &f64) -> f64 {
        *by
    }

    async fn run(&self, run: &Run<Self>, by: f64) -> Ended {
        let sleep = Step::Sleep {
            then: 0.0 / by,
            until: None,
            signals: vec![Quotient::key("k")],
        };
        run.commit(async |_| Ok::<_, SessionError>(sleep)).await?;
        Ok(())
    }

    async fn abort(&self, _: &Run<Self>, _: f64) -> Ended {
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Quotient(f64);

impl Signal for Quotient {
    const NAME: &'static str = "quotient";
    const VERSION: u32 = 1;
}

#[test]
fn a_value_that_could_not_be_read_again_is_refused() {
    let host = Host::new();
    let session = host.boot_with(Tasks::default().with(Divides));
    let create = |by: f64| {
        let owner = TaskOwner::Conversation(ROOT);
        let created =
            host.run(session.commit(async |tx| tx.create_task::<Divides>(owner, by).await));
        host.work();
        created
    };
    assert!(matches!(create(f64::NAN), Err(SessionError::Rejected(_))));
    let outcome = host.outcome(&session, create(0.0).unwrap());
    assert!(matches!(outcome, Some(TaskOutcome::Faulted { .. })));
    let sleeps = create(1.0).unwrap();
    let nan = Quotient(f64::NAN);
    let signal = session.commit(async |tx| tx.signal(sleeps, "k", &nan).await);
    assert!(matches!(host.run(signal), Err(SessionError::Rejected(_))));
}

#[test]
fn a_task_that_another_runner_has_run_is_not_blocked() {
    let host = Host::new();
    let session = host.open();
    let id = host.create_in_root(&session, "letters");
    let knows_nothing = Runner::new(session.clone(), Tasks::default());
    host.run(knows_nothing.drive()).unwrap();
    assert_eq!(knows_nothing.blocked(), [(id, Blocked::MissingTask)]);
    host.serve(&session, Tasks::default().with(letters()));
    host.run(session.wait_for_task(id)).unwrap();
    assert_eq!(knows_nothing.blocked(), []);
}

#[test]
fn an_abort_ends_a_task_that_nothing_can_run() {
    let host = Host::new();
    let session = host.boot(gated(chain()));
    let id = host.create_in_root(&session, "top");
    host.crash();
    let session = host.open();
    let runner = Runner::new(session.clone(), Tasks::default());
    assert_eq!(host.run(runner.drive()), Ok(Next::Idle));
    host.abort(&session, id);
    assert_eq!(host.run(runner.drive()), Ok(Next::Idle));
    assert_eq!(runner.blocked(), []);
    let reason = "missing_task".to_owned();
    assert_eq!(
        host.outcome(&session, id),
        Some(TaskOutcome::Orphaned { reason })
    );
}

#[test]
fn a_dropped_drive_holds_nobody_up_and_the_next_one_runs_its_tasks_again() {
    let (go_on, wait) = oneshot::channel::<()>();
    let wait = Rc::new(RefCell::new(Some(wait)));
    let flow = Flow::default().on("scans", async move |run, _| {
        let first = wait.take();
        if let Some(wait) = first {
            wait.await.unwrap();
        }
        run.commit(async |tx| {
            tx.read(|records| records.task(run.id())).await?;
            done("ok")
        })
        .await?;
        Ok(())
    });
    let host = Host::new();
    let session = host.open();
    let runner = Runner::new(session.clone(), Tasks::default().with(flow));
    let id = host.create_in_root(&session, "scans");
    let mut drive = Box::pin(runner.drive());
    assert!(host.run(async { (&mut drive).now_or_never() }).is_none());
    let speak = |text: &'static str| {
        let session = session.clone();
        host.start(async move { session.commit(async |tx| say(tx, text).await).await })
    };
    host.hold_disk();
    let _first = speak("first");
    go_on.send(()).unwrap();
    assert!(host.run(async { (&mut drive).now_or_never() }).is_none());
    drop(drive);
    let mut second = speak("second");
    host.release_disk();
    assert!(second.answer().is_some());
    assert_eq!(host.run(runner.drive()), Ok(Next::Idle));
    assert_eq!(host.outcome(&session, id), Some(completed("ok")));
}

/// Tasks that end when the test says so, by name.
fn gates<const N: usize>(names: [&'static str; N]) -> (Flow, [oneshot::Sender<()>; N]) {
    let mut flow = Flow::default();
    let gates = names.map(|name| {
        let (open, gate) = oneshot::channel::<()>();
        let gate = Rc::new(RefCell::new(Some(gate)));
        flow = std::mem::take(&mut flow).on(name, async move |run, _| {
            let gate = gate.take().expect("the phase ran twice");
            gate.await.unwrap();
            run.commit(async |_| done("ok")).await?;
            Ok(())
        });
        open
    });
    (flow, gates)
}

#[test]
fn a_drive_answers_when_the_last_outcomes_are_stored() {
    let (flow, gates) = gates(["first", "second"]);
    let host = Host::new();
    let session = host.open();
    let ids = ["first", "second"].map(|name| host.create_in_root(&session, name));
    let runner = Runner::new(session.clone(), Tasks::default().with(flow));
    let mut drive = host.start(async move { runner.drive().await });
    host.hold_disk();
    for gate in gates {
        gate.send(()).unwrap();
        host.work();
    }
    assert_eq!(drive.answer(), None);
    host.release_disk();
    assert_eq!(drive.answer(), Some(Ok(Next::Idle)));
    host.crash();
    let session = host.open();
    let outcomes = ids.map(|id| host.outcome(&session, id));
    assert_eq!(outcomes, [Some(completed("ok")), Some(completed("ok"))]);
}

#[test]
fn a_drive_says_that_the_last_outcome_could_not_be_stored() {
    let (flow, [gate]) = gates(["ends"]);
    let host = Host::new();
    let session = host.open();
    host.create_in_root(&session, "ends");
    let runner = Runner::new(session.clone(), Tasks::default().with(flow));
    let mut drive = host.start(async move { runner.drive().await });
    host.hold_disk();
    gate.send(()).unwrap();
    host.work();
    host.break_disk();
    let answer = drive.answer().unwrap();
    assert!(matches!(answer, Err(SessionError::Failed(_))), "{answer:?}");
}

#[test]
fn a_drive_waits_for_an_outcome_whose_phase_did_not() {
    let (leave, left) = oneshot::channel::<()>();
    let left = Rc::new(RefCell::new(Some(left)));
    let flow = Flow::default().on("leaves", async move |run, _| {
        let end = run.commit(async |_| done("ok"));
        let left = left.take().unwrap();
        select(Box::pin(end), left).await;
        Ok(())
    });
    let host = Host::new();
    let session = host.open();
    host.create_in_root(&session, "leaves");
    let runner = Runner::new(session.clone(), Tasks::default().with(flow));
    host.hold_disk();
    let mut drive = host.start(async move { runner.drive().await });
    host.finish_one_sync();
    leave.send(()).unwrap();
    host.work();
    assert_eq!(drive.answer(), None);
    host.release_disk();
    assert_eq!(drive.answer(), Some(Ok(Next::Idle)));
}

#[test]
fn a_phase_goes_on_after_the_commit_that_ended_its_task() {
    let heard = Rc::new(Cell::new(false));
    let tell = heard.clone();
    let flow = Flow::default().on("tells", async move |run, _| {
        run.commit(async |_| done("ok")).await?;
        tell.set(true);
        Ok(())
    });
    let host = Host::new();
    let session = host.boot(flow);
    host.hold_disk();
    let create = async move {
        let owner = TaskOwner::Conversation(ROOT);
        let create = async |tx: &mut Tx<'_>| tx.create_task::<Flow>(owner, "tells".into()).await;
        session.commit(create).await
    };
    let _created = host.start(create);
    for _ in 0..3 {
        assert!(!heard.get());
        host.finish_one_sync();
    }
    assert!(heard.get());
}

#[test]
fn a_busy_task_leaves_time_for_others() {
    let flow = Flow::default().on("busy", async |run, at| {
        let stopped = run.signal::<Answer>("stop").await?.is_some();
        let steps: u32 = at.parse().unwrap_or(0);
        run.commit(async |_| match (stopped, steps) {
            (true, _) => done("stopped"),
            (false, 1_000) => failed("nobody else had a turn"),
            (false, steps) => go(&(steps + 1).to_string()),
        })
        .await?;
        Ok(())
    });
    let host = Host::new();
    let session = host.open();
    let id = host.create_in_root(&session, "busy");
    let runner = Runner::new(session.clone(), Tasks::default().with(flow));
    let stop = session.commit(async |tx| tx.signal(id, "stop", &answer("now")).await);
    let (drive, _) = host.run(futures::future::join(runner.drive(), stop));
    assert_eq!(drive, Ok(Next::Idle));
    assert_eq!(host.outcome(&session, id), Some(completed("stopped")));
}

#[test]
fn a_second_drive_waits_for_the_first() {
    let (go_on, wait) = oneshot::channel::<()>();
    let wait = Rc::new(RefCell::new(Some(wait)));
    let flow = Flow::default().on("once", async move |run, _| {
        let wait = wait.take().expect("the phase ran twice");
        wait.await.unwrap();
        run.commit(async |_| done("ok")).await?;
        Ok(())
    });
    let host = Host::new();
    let session = host.open();
    let runner = Runner::new(session.clone(), Tasks::default().with(flow));
    let id = host.create_in_root(&session, "once");
    let [mut first, mut second] =
        [runner.clone(), runner].map(|runner| host.start(async move { runner.drive().await }));
    assert_eq!((first.answer(), second.answer()), (None, None));
    go_on.send(()).unwrap();
    host.work();
    assert_eq!(first.answer(), Some(Ok(Next::Idle)));
    assert_eq!(second.answer(), Some(Ok(Next::Idle)));
    assert_eq!(host.outcome(&session, id), Some(completed("ok")));
}

#[test]
fn a_task_whose_drives_are_dropped_again_and_again_faults() {
    let host = Host::new();
    let session = host.open();
    let id = host.create_in_root(&session, "hangs");
    for _ in 0..5 {
        let runner = Runner::new(session.clone(), Tasks::default().with(hangs()));
        assert!(host.run(async { runner.drive().now_or_never() }).is_none());
    }
    let runner = Runner::new(session.clone(), Tasks::default().with(hangs()));
    assert_eq!(host.run(runner.drive()), Ok(Next::Idle));
    let outcome = host.outcome(&session, id);
    assert!(
        matches!(outcome, Some(TaskOutcome::Faulted { .. })),
        "{outcome:?}"
    );
}

#[test]
fn a_session_closes_beside_a_runner_that_has_work() {
    let host = Host::new();
    let session = host.boot(gated(hangs()));
    let id = host.create_in_root(&session, "gated");
    host.hold_disk();
    let (sender, closer) = (session.clone(), session.clone());
    let signal = async move {
        let signal = async |tx: &mut Tx<'_>| tx.signal(id, "go", &answer("fine")).await;
        sender.commit(signal).await
    };
    let mut signalled = host.start(signal);
    let mut closed = host.start(async move { closer.close().await });
    host.release_disk();
    assert_eq!(signalled.answer(), Some(Ok(Delivery::Delivered)));
    assert_eq!(closed.answer(), Some(Ok(())));
    let session = host.boot(gated(hangs()));
    assert_eq!(host.outcome(&session, id), Some(completed("fine")));
}

#[test]
fn a_session_that_is_only_read_stays_as_the_last_process_left_it() {
    let host = Host::new();
    let id = host.create_in_root(&host.boot(hangs()), "hangs");
    host.crash();
    host.break_disk();
    let session = host.open();
    let running = host.record(&session, id);
    assert!(matches!(running.state, TaskState::Running { .. }));
    host.run(session.close()).unwrap();
}

#[test]
fn a_disk_that_fails_ends_the_session_and_the_next_one_runs_the_task() {
    let host = Host::new();
    let session = host.boot(asks());
    let id = host.create_in_root(&session, "asks");
    let waiter = session.clone();
    let mut waits = host.start(async move { waiter.wait_for_task(id).await });
    host.break_disk();
    host.pass(100);
    assert!(matches!(waits.answer(), Some(Err(SessionError::Failed(_)))));
    host.repair_disk();
    host.crash();
    let session = host.boot(asks());
    host.work();
    assert_eq!(host.said(&session), ["expired"]);
}

#[test]
fn those_who_wait_hear_that_the_session_closed() {
    let host = Host::new();
    let session = host.boot(hangs());
    let id = host.create_in_root(&session, "hangs");
    let waiter = session.clone();
    let mut waits = host.start(async move { waiter.wait_for_task(id).await });
    let missing = host.run(session.wait_for_task(TaskId(999)));
    assert!(matches!(missing, Err(SessionError::Rejected(_))));
    host.run(session.close()).unwrap();
    host.work();
    assert_eq!(waits.answer(), Some(Err(SessionError::Closed)));
}

#[derive(Default, Serialize, Deserialize)]
struct Progress {
    count: u32,
}

impl Document for Progress {
    const KIND: &'static str = "progress";
    const VERSION: u32 = 1;
    type Of = TaskId;

    fn place(of: TaskId) -> Place {
        Place::task(of)
    }

    fn checkpoint(&self, _: &[delta::Op], _: usize) -> bool {
        false
    }
}

struct Nobody;

#[expect(clippy::manual_noop_waker, reason = "the test counts who holds it")]
impl Wake for Nobody {
    fn wake(self: Arc<Self>) {}
}

#[test]
fn those_who_stop_waiting_are_forgotten() {
    let host = Host::new();
    let session = host.boot(hangs());
    let id = host.create_in_root(&session, "hangs");
    let executor = Arc::new(Nobody);
    let waker = Waker::from(executor.clone());
    let mut context = Context::from_waker(&waker);
    for _ in 0..10_000 {
        let mut task = Box::pin(session.wait_for_task(id));
        assert!(task.poll_unpin(&mut context).is_pending());
        let mut idle = Box::pin(session.wait_until_idle(None));
        assert!(idle.poll_unpin(&mut context).is_pending());
    }
    assert!(Arc::strong_count(&executor) < 100);
}

#[test]
fn the_documents_of_a_task_end_with_it() {
    let flow = || {
        gated(Flow::default()).on("counts", async |run, at| {
            run.commit(async |tx| {
                tx.doc(run.id(), Progress::default).await?.count += 1;
                match at.as_str() {
                    "start" => sleep(None, &["go"], "end"),
                    _ => done("counted"),
                }
            })
            .await?;
            Ok(())
        })
    };
    let host = Host::new();
    let session = host.boot(flow());
    let id = host.create_in_root(&session, "counts");
    let count = |session: &Session| {
        let progress = host.run(session.snapshot::<Progress>(id)).unwrap();
        progress.map(|progress| progress.count)
    };
    assert_eq!(count(&session), Some(1));
    host.crash();
    let session = host.boot(flow());
    host.signal(&session, id, "go", "on");
    assert_eq!(host.outcome(&session, id), Some(completed("counted")));
    assert_eq!(count(&session), None);
    assert_eq!(count(&host.open()), None);
}

/// Fails in the way that its input says, and tells of it when it can.
struct Fragile;

impl Task for Fragile {
    const KIND: &'static str = "fragile";
    const VERSION: u32 = 1;
    type Input = String;
    type Checkpoint = ();
    type Output = ();

    fn start(_: &String) {}

    async fn run(&self, run: &Run<Self>, (): ()) -> Ended {
        match run.input().as_str() {
            "hangs" => pending().await,
            _ => Err(TaskError::new("it broke")),
        }
    }

    async fn abort(&self, _: &Run<Self>, (): ()) -> Ended {
        Ok(())
    }

    async fn faulted(
        &self,
        tx: &mut Tx<'_>,
        task: &TaskRecord,
        error: &TaskError,
    ) -> Result<(), SessionError> {
        say(tx, &error.message).await?;
        match task.input == json!("cannot tell") {
            true => Err(SessionError::Rejected("no".into())),
            false => Ok(()),
        }
    }
}

#[test]
fn a_task_settles_what_it_leaves_in_the_commit_that_faults_it() {
    let host = Host::new();
    let fragile = || Tasks::default().with(Fragile);
    let mut session = host.boot_with(fragile());
    let create = session.commit(async |tx| {
        let root = TaskOwner::Conversation(ROOT);
        let broken = tx.create_task::<Fragile>(root, "breaks".into()).await?;
        let silent = tx
            .create_task::<Fragile>(root, "cannot tell".into())
            .await?;
        let hangs = tx.create_task::<Fragile>(root, "hangs".into()).await?;
        Ok::<_, SessionError>([broken, silent, hangs])
    });
    let ids = host.run(create).unwrap();
    host.work();
    assert_eq!(host.said(&session), ["it broke"]);
    for _ in 0..5 {
        host.crash();
        session = host.boot_with(fragile());
    }
    assert_eq!(
        host.said(&session),
        ["it broke", "it was cut off 5 times in a row"]
    );
    for id in ids {
        let outcome = host.outcome(&session, id);
        assert!(
            matches!(outcome, Some(TaskOutcome::Faulted { .. })),
            "{outcome:?}"
        );
    }
}

#[derive(Default, Serialize, Deserialize, PartialEq, Eq, Debug)]
struct SharedCounter {
    count: u64,
}

impl Document for SharedCounter {
    const KIND: &'static str = "panic.counter";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[attnx_kernel::delta::Op], _: usize) -> bool {
        false
    }
}

struct Panicking;

impl Task for Panicking {
    const KIND: &'static str = "panicking";
    const VERSION: u32 = 1;
    type Input = String;
    type Checkpoint = ();
    type Output = ();

    fn start(_: &String) {}

    async fn run(&self, run: &Run<Self>, (): ()) -> Ended {
        match run.input().as_str() {
            "mid-commit" => {
                run.commit::<SessionError>(async |tx| {
                    tx.doc(ROOT, SharedCounter::default).await?.count += 100;
                    say(tx, "uncommitted-from-panic").await?;
                    panic!("mid-commit boom");
                })
                .await?;
            }
            "mid-show" => {
                run.session()
                    .show::<SharedCounter>(ROOT, |doc| {
                        doc.count += 500;
                        panic!("mid-show boom");
                    })
                    .await?;
            }
            "faulted-panics" => {
                panic!("phase boom before faulted panic");
            }
            "healthy" => {
                run.commit(async |tx| {
                    tx.doc(ROOT, SharedCounter::default).await?.count += 1;
                    say(tx, "healthy-ran").await?;
                    Ok::<_, SessionError>(Step::Done(()))
                })
                .await?;
            }
            other => panic!("unexpected mode: {other}"),
        }
        Ok(())
    }

    async fn abort(&self, _: &Run<Self>, (): ()) -> Ended {
        Ok(())
    }

    async fn faulted(
        &self,
        tx: &mut Tx<'_>,
        task: &TaskRecord,
        error: &TaskError,
    ) -> Result<(), SessionError> {
        if task.input == json!("faulted-panics") {
            tx.doc(ROOT, SharedCounter::default).await?.count += 999;
            panic!("faulted handler boom");
        }
        say(tx, &format!("settled: {}", error.message)).await?;
        Ok(())
    }
}

#[test]
fn a_panicking_task_faults_itself_keeps_shared_state_consistent_and_lets_sibling_tasks_finish() {
    let host = Host::new();
    let tasks = Tasks::default().with(Panicking);
    let session = host.boot_with(tasks);

    // Seed SharedCounter so `Session::show` has an existing document.
    host.run(session.commit(async |tx| {
        tx.doc(ROOT, SharedCounter::default).await?.count = 1;
        Ok::<_, SessionError>(())
    }))
    .unwrap();

    let ids = host
        .run(session.commit(async |tx| {
            let root = TaskOwner::Conversation(ROOT);
            let mid_commit = tx
                .create_task::<Panicking>(root, "mid-commit".into())
                .await?;
            let mid_show = tx.create_task::<Panicking>(root, "mid-show".into()).await?;
            let faulted_panics = tx
                .create_task::<Panicking>(root, "faulted-panics".into())
                .await?;
            let healthy = tx.create_task::<Panicking>(root, "healthy".into()).await?;
            Ok::<_, SessionError>((mid_commit, mid_show, faulted_panics, healthy))
        }))
        .unwrap();
    host.work();

    // Every panicking task faulted without killing the Runner or stalling `session.line`.
    for (id, expected_msg) in [
        (ids.0, "mid-commit boom"),
        (ids.1, "mid-show boom"),
        (ids.2, "phase boom before faulted panic"),
    ] {
        let outcome = host.outcome(&session, id);
        assert!(
            matches!(
                &outcome,
                Some(TaskOutcome::Faulted { error }) if error.message.contains(expected_msg)
            ),
            "expected fault containing {expected_msg:?}, got {outcome:?}"
        );
    }

    // Sibling healthy task completed cleanly.
    assert!(matches!(
        host.outcome(&session, ids.3),
        Some(TaskOutcome::Completed { .. })
    ));

    // Shared document state stayed completely consistent: initial 1 + healthy 1 = 2.
    // None of the panicked mid-commit (+100), mid-show (+500), or panicked faulted (+999) writes
    // leaked into memory or storage.
    let counter = host.run(session.snapshot::<SharedCounter>(ROOT)).unwrap();
    assert_eq!(counter, Some(SharedCounter { count: 2 }));

    // Uncommitted entry from the mid-commit panic was discarded; healthy and non-panicking
    // faulted settlements committed cleanly.
    let said = host.said(&session);
    assert!(
        !said.iter().any(|s| s == "uncommitted-from-panic"),
        "{said:?}"
    );
    assert!(said.iter().any(|s| s == "healthy-ran"), "{said:?}");
    assert!(
        said.iter()
            .any(|s| s.contains("settled: task panicked: mid-commit boom")),
        "{said:?}"
    );
    assert!(
        said.iter()
            .any(|s| s.contains("settled: task panicked: mid-show boom")),
        "{said:?}"
    );
}
