//! A summary that is written while the run goes on, and waits until the conversation needs it.

use std::rc::Rc;

use attnx_kernel::delta::Op;
use attnx_kernel::{
    ConversationId, Document, EntryId, History, LatestFork, NewEntry, Place, Run, Session,
    SessionError, Signal, Step, Task, TaskError, TaskId, TaskOwner, TaskRecord, TaskState, Tx,
};
use attnx_models::Part;
use attnx_telemetry::{Event, Resumed};
use serde::{Deserialize, Serialize};

use crate::beside::{self, Said};
use crate::compaction;
use crate::context::Context;
use crate::documents::{CompactionEnd, CompactionReason, Live, Settings, UsageKind};
use crate::generation;
use crate::host::Host;
use crate::runs::{self, Spent};

/// How many tokens before the limit the summary starts. In a chat of five hours, 99% of all stretches
/// of 60 seconds of work added less than 59,898.
const LEAD: u64 = 60_000;
/// After so many failures beside the run, the run has a summary written once it needs one, and says why
/// there is none. Without an end to it, each round of tools would send the whole conversation again. One
/// failure can be an accident, and each one already had all the attempts of a model call.
const FAILURES: u32 = 2;
/// How long the run sleeps before it looks again whether the summary is there. The end of the writing
/// wakes it earlier. A release that does not know the task never ends the writing, so this has it go on.
const LOOK_AGAIN: u64 = 60_000;

/// From how many tokens on the summary is written, for a conversation that may have `most`.
fn starts_at(most: u64) -> u64 {
    most.saturating_sub(LEAD).max(most / 4 * 3)
}

/// How many tokens can be newer than a summary that is put in place late. Twice what fits between its
/// start and the limit is more than a run adds, unless the model has changed since. After more than that
/// the conversation would stay long, so the run has a new summary written if that leaves less.
pub(crate) fn most_after(most: u64) -> u64 {
    2 * (most - starts_at(most))
}

/// What there is of the next summary of a conversation.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Ahead {
    /// The summary that the conversation starts with. Once it starts with another one, also one from
    /// a release that does not know this document, the rest says nothing any more.
    after: Option<EntryId>,
    pub draft: Draft,
    failures: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "state",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub(crate) enum Draft {
    #[default]
    None,
    Writing {
        task: TaskId,
        /// The run that has nothing else to do.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        waits: Option<Waits>,
    },
    Written {
        text: String,
        /// The newest entry that the summary is made from. All that is newer stays.
        last: EntryId,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Waits {
    task: TaskId,
    key: String,
}

impl Document for Ahead {
    const KIND: &'static str = "ahead";
    const VERSION: u32 = 1;
    type Of = ConversationId;

    fn place(of: ConversationId) -> Place {
        Place::conversation(of, History::Latest(LatestFork::Initial))
    }

    fn checkpoint(&self, _: &[Op], _: usize) -> bool {
        true
    }
}

/// The writing has ended, however it did.
#[derive(Serialize, Deserialize)]
struct Settled {}

impl Signal for Settled {
    const NAME: &'static str = "summary-settled";
    const VERSION: u32 = 1;
}

impl Ahead {
    pub async fn of(
        session: &Session,
        conversation: ConversationId,
        context: &Context,
    ) -> Result<Self, SessionError> {
        let ahead = session.snapshot::<Ahead>(conversation).await?;
        let mut ahead = ahead.unwrap_or_default();
        if ahead.after != context.summary {
            ahead = Ahead {
                after: context.summary,
                ..Ahead::default()
            };
        }
        if let Draft::Writing { task, .. } = ahead.draft {
            let task = session.read(move |records| records.task(task)).await?;
            let state = task.map(|task| task.state);
            // An abort ends the task without a word here, also one by a release that does not know it.
            if matches!(state, None | Some(TaskState::Terminal { .. })) {
                ahead.draft = Draft::None;
            }
        }
        Ok(ahead)
    }

    fn is_written_by(&self, id: TaskId) -> bool {
        matches!(self.draft, Draft::Writing { task, .. } if task == id)
    }

    /// Whether it is time to write the summary, for a conversation that has `tokens` of `most`.
    pub fn is_due(&self, tokens: u64, most: u64) -> bool {
        self.draft == Draft::None && self.failures < FAILURES && tokens > starts_at(most)
    }

    /// Has the summary of all up to `last` written beside the run.
    pub async fn start(
        self,
        tx: &mut Tx<'_>,
        conversation: ConversationId,
        last: EntryId,
    ) -> Result<(), SessionError> {
        let owner = TaskOwner::Background(conversation);
        let task = tx.create_task::<Summary>(owner, SummaryInput { last });
        let task = task.await?;
        let draft = Draft::Writing { task, waits: None };
        *tx.doc(conversation, Ahead::default).await? = Ahead { draft, ..self };
        Ok(())
    }
}

/// Has the run sleep until the summary is written, or say at once that it is.
pub(crate) async fn wait<T: Task>(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    run: TaskId,
    then: T::Checkpoint,
) -> Result<Step<T>, SessionError> {
    let now = tx.now();
    let ahead = tx.doc(conversation, Ahead::default).await?;
    let Draft::Writing { waits, .. } = &mut ahead.draft else {
        // `Step::Go` refuses a checkpoint that is the same as before.
        return Ok(Step::Sleep {
            then,
            until: Some(now),
            signals: Vec::new(),
        });
    };
    // Each sleep needs a key of its own.
    let key = now.to_string();
    *waits = Some(Waits {
        task: run,
        key: key.clone(),
    });
    // The step of the run that waits puts the summary in place too, so both are one compaction.
    runs::show_compaction(tx, conversation, run, CompactionReason::Threshold).await?;
    Ok(Step::Sleep {
        then,
        until: Some(now + LOOK_AGAIN),
        signals: vec![Settled::key(key)],
    })
}

/// Forgets the summary, because the conversation starts with another one from now on.
pub(crate) async fn forget(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
) -> Result<(), SessionError> {
    let Some(ahead) = tx.existing_doc::<Ahead>(conversation).await? else {
        return Ok(());
    };
    if let Draft::Writing { task, .. } = std::mem::take(ahead).draft {
        tx.abort_task(task).await?;
    }
    Ok(())
}

/// Writes the summary. It works beside the run, so the conversation grows meanwhile.
pub(crate) struct Summary(pub Rc<Host>);

#[derive(Serialize, Deserialize)]
pub(crate) struct SummaryInput {
    /// The newest entry that the summary is made from. A later attempt does not take more, so it stays
    /// below the limit, and all that is newer stays as it is.
    last: EntryId,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct At {
    /// Counts from 1.
    attempt: u32,
}

type Ran = Result<(), TaskError>;

impl Task for Summary {
    const KIND: &'static str = "summary";
    const VERSION: u32 = 1;
    type Input = SummaryInput;
    type Checkpoint = At;
    type Output = ();

    fn start(_: &SummaryInput) -> At {
        At { attempt: 1 }
    }

    async fn run(&self, run: &Run<Self>, At { attempt }: At) -> Ran {
        let (session, conversation) = (run.session(), run.conversation());
        if run.record().restarts.is_some() {
            self.0.telemetry.emit(|| Event::Resumed {
                conversation,
                what: Resumed::ModelCall,
            });
        }
        let settings = session.snapshot::<Settings>(conversation).await?;
        let settings = settings.unwrap_or_default();
        let model = match self.0.model(&settings) {
            Ok(found) => found,
            Err(why) => return self.fail(run, why, None).await,
        };
        let context = Context::of(session, conversation).await?;
        let ahead = Ahead::of(session, conversation, &context).await?;
        if !ahead.is_written_by(run.id()) {
            // A release that does not know this task has put another summary in place meanwhile.
            run.commit(async |_| Ok::<_, SessionError>(Step::Done(())))
                .await?;
            return Ok(());
        }
        let last = run.input().last;
        let context = context.until(last);
        let question = [compaction::task(&context), beside::NO_TOOLS];
        let question = question.map(Part::text).into();
        let messages = context.messages();
        let mut request = beside::request(
            &self.0,
            session,
            conversation,
            &settings,
            model.1,
            messages,
            question,
        )
        .await?;
        let said = beside::answer(
            &self.0,
            session,
            conversation,
            model,
            &mut request,
            attempt,
            Some(UsageKind::Summary),
        );
        let Said { answer, spent } = said.await;
        let error = match answer {
            Ok(text) => {
                let task = run.id();
                let draft = Draft::Written { text, last };
                run.commit(async |tx| {
                    runs::count(tx, conversation, &spent).await?;
                    settle(tx, conversation, task, Ok(draft)).await?;
                    Ok::<_, SessionError>(Step::Done(()))
                })
                .await?;
                return Ok(());
            }
            Err(error) => error,
        };
        let Some(wait) = generation::wait(attempt, error.remedy) else {
            return self.fail(run, error.message, Some(spent)).await;
        };
        run.commit(async |tx| {
            runs::count(tx, conversation, &spent).await?;
            Ok::<_, SessionError>(Step::Sleep {
                then: At {
                    attempt: attempt + 1,
                },
                until: Some(tx.now() + wait),
                signals: Vec::new(),
            })
        })
        .await?;
        Ok(())
    }

    async fn abort(&self, run: &Run<Self>, _: At) -> Ran {
        // Whoever aborts it has forgotten the summary, or aborts the run too.
        run.commit(async |_| {
            Ok::<_, SessionError>(Step::Aborted {
                reason: None,
                result: None,
            })
        })
        .await?;
        Ok(())
    }

    async fn faulted(
        &self,
        tx: &mut Tx<'_>,
        task: &TaskRecord,
        error: &TaskError,
    ) -> Result<(), SessionError> {
        let why = error.message.clone();
        settle(tx, task.conversation_id, task.id, Err(why)).await
    }
}

impl Summary {
    async fn fail(&self, run: &Run<Self>, why: String, spent: Option<Spent>) -> Ran {
        let conversation = run.conversation();
        run.commit(async |tx| {
            if let Some(spent) = &spent {
                runs::count(tx, conversation, spent).await?;
            }
            settle(tx, conversation, run.id(), Err(why.clone())).await?;
            Ok::<_, SessionError>(Step::Failed {
                error: TaskError::new(why),
                result: None,
            })
        })
        .await?;
        Ok(())
    }
}

/// Says what became of the writing, and wakes the run that waits for it.
async fn settle(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    id: TaskId,
    became: Result<Draft, String>,
) -> Result<(), SessionError> {
    let ahead = tx.doc(conversation, Ahead::default).await?;
    let waits = match &mut ahead.draft {
        Draft::Writing { task, waits } if *task == id => waits.take(),
        _ => return Ok(()),
    };
    let failed = match became {
        Ok(draft) => {
            ahead.draft = draft;
            None
        }
        Err(why) => {
            ahead.draft = Draft::None;
            ahead.failures += 1;
            Some(CompactionEnd::Failed { why })
        }
    };
    let Some(Waits { task, key }) = waits else {
        return Ok(());
    };
    let live = tx.doc(conversation, Live::default).await?;
    let is_shown = live.compaction.is_some_and(|shown| shown.task == task);
    if let Some(end) = failed.filter(|_| is_shown) {
        let (reason, entry) = (CompactionReason::Threshold, NewEntry::default());
        compaction::leave(tx, conversation, task, reason, entry, end).await?;
    }
    tx.signal(task, &key, &Settled {}).await?;
    Ok(())
}
