use std::cell::OnceCell;
use std::collections::HashSet;
use std::rc::Rc;

use attnx_kernel::{
    ConversationId, EntryId, JoinPolicy, Run, SessionError, Step, Task, TaskError, TaskId,
    TaskOutcome, TaskOwner, TaskRecord, Tx,
};
use attnx_models::{
    Answer, AssistantMessage, CallError, Message, Remedy, Request, Reset, Setup, StopReason,
};
use attnx_telemetry::{Event, ModelCallEnd, Resumed, RunEnd};
use serde::{Deserialize, Serialize};
use serde_json::from_value;

use crate::ahead::{self, Ahead, Draft};
use crate::compaction::{self, Compaction, CompactionInput, Written};
use crate::context::{self, Context};
use crate::documents::{
    Attempt, AttemptUsage, CompactionReason, Live, ModelFailure, ModelRef, Retry, Slot, UsageKind,
};
use crate::host::{Host, ModelCall};
use crate::progress::show_while;
use crate::reply::{self, ReplyDoc};
use crate::runs::{self, Cause, Outcome};
use crate::tool::{ToolInput, ToolTask};

/// How often a failed answer is tried again, and how long the first wait is. Each wait doubles.
/// pi has the same defaults.
const RETRIES: u32 = 3;
const FIRST_WAIT: u64 = 2000;
/// A provider that asks for a longer wait fails the run, so that a person can decide. pi draws the
/// line there too.
const LONGEST_WAIT: u64 = 60_000;

/// Asks the model once, with retries, and runs the tools that it calls. The next generation then
/// carries the run on.
pub(crate) struct Generation(pub Rc<Host>);

#[derive(Serialize, Deserialize)]
pub(crate) struct GenerationInput {}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub(crate) enum At {
    Prepare(Try),
    /// The conversation gives way to a summary before the model is asked.
    Compact {
        task: TaskId,
        #[serde(flatten)]
        next: Try,
    },
    /// The model answers. A task that starts here was cut off.
    Request(Try),
    /// The model waits for its tools.
    Tools {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        answer: Option<EntryId>,
    },
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Try {
    /// Counts from 1.
    attempt: u32,
    /// The conversation was compacted for this answer. Doing so again would not help.
    #[serde(default)]
    compacted: bool,
}

type Ran = Result<(), TaskError>;

impl Task for Generation {
    const KIND: &'static str = "generation";
    const VERSION: u32 = 1;
    type Input = GenerationInput;
    type Checkpoint = At;
    type Output = ();

    fn start(_: &GenerationInput) -> At {
        At::Prepare(Try {
            attempt: 1,
            compacted: false,
        })
    }

    async fn run(&self, run: &Run<Self>, at: At) -> Ran {
        match at {
            At::Prepare(this) => self.ask(run, this).await,
            At::Compact { task, next } => self.compacted(run, task, next).await,
            At::Request(this) => self.resume(run, this).await,
            At::Tools { answer } => self.go_on(run, answer).await,
        }
    }

    async fn abort(&self, run: &Run<Self>, _: At) -> Ran {
        let conversation = run.conversation();
        let (mut ended, mut started) = (None, false);
        run.commit(async |tx| {
            runs::keep_partial(tx, conversation).await?;
            let outcome = Outcome::Failed(Cause::Run(RunEnd::Aborted), None);
            ended = runs::end(tx, conversation, outcome).await?;
            // The abort took back what waited then, so these messages were sent after it.
            started = runs::start_next(tx, conversation).await?;
            Ok::<_, SessionError>(Step::Aborted {
                reason: None,
                result: None,
            })
        })
        .await?;
        self.0.report_run(conversation, ended, started);
        Ok(())
    }

    async fn faulted(
        &self,
        tx: &mut Tx<'_>,
        task: &TaskRecord,
        error: &TaskError,
    ) -> Result<(), SessionError> {
        let conversation = task.conversation_id;
        runs::keep_partial(tx, conversation).await?;
        let outcome = Outcome::Failed(Cause::Run(RunEnd::Faulted), Some(error.message.clone()));
        let ended = runs::end(tx, conversation, outcome).await?;
        self.0.report_run(conversation, ended, false);
        Ok(())
    }
}

impl Generation {
    async fn ask(&self, run: &Run<Self>, this: Try) -> Ran {
        let Try { attempt, compacted } = this;
        let (session, conversation) = (run.session(), run.conversation());
        let settings = runs::settings_for_turn(session, conversation).await?;
        let (service, ModelRef { provider, model }) = match self.0.model(&settings) {
            Ok(found) => found,
            Err(why) => {
                return self
                    .fail(run, Cause::Run(RunEnd::NoModel), why, None, None)
                    .await;
            }
        };
        let context = Context::of(session, conversation).await?;
        let mut messages = context.messages();
        let said = |message: &&Message| !matches!(message, Message::System(_));
        let last = messages.iter().rfind(said);
        if !matches!(last, Some(Message::User(_) | Message::ToolResult(_))) {
            let why = "The conversation has nothing to answer.";
            return self
                .fail(
                    run,
                    Cause::Run(RunEnd::NothingToAnswer),
                    why.into(),
                    None,
                    None,
                )
                .await;
        }
        let began = session.now();
        let wanted = self.0.setup_for(session, conversation, &settings).await?;
        let change = Setup::of(&messages).change_to(&wanted, began);
        let change = change.map(Message::System);
        let can_shrink = || !compacted && context.cut().is_some();
        let most = service.compact_at(model);
        let tokens = context.tokens() + context::tokens(&change);
        let ahead = Ahead::of(session, conversation, &context).await?;
        if let Some(most) = most.filter(|most| tokens > *most)
            && can_shrink()
        {
            return match &ahead.draft {
                Draft::Written { text, last }
                    if let Some(kept) = context.kept_after(*last, ahead::most_after(most)) =>
                {
                    let summary = Written {
                        context: &context,
                        text,
                        kept,
                    };
                    self.place(run, this, summary, &wanted).await
                }
                Draft::Writing { .. } => {
                    let then = At::Prepare(this);
                    run.commit(async |tx| ahead::wait(tx, conversation, run.id(), then).await)
                        .await?;
                    Ok(())
                }
                _ => {
                    self.compact(run, this, CompactionReason::Threshold, None, None)
                        .await
                }
            };
        }
        let is_due = most.is_some_and(|most| ahead.is_due(tokens, most));
        let summed_up = context
            .newest()
            .filter(|last| is_due && context.first_after(*last).is_some());
        run.commit(async |tx| {
            // The run can have waited for a summary, and then got a model that has more room.
            compaction::end_shown(tx, conversation).await?;
            let mut last = summed_up;
            if let Some(change) = &change {
                let change = runs::append(tx, conversation, "system", change, None).await?;
                last = last.map(|_| change);
            }
            if let Some(last) = last {
                ahead.start(tx, conversation, last).await?;
            }
            tx.doc(conversation, Live::default).await?.attempt = Some(Attempt::number(attempt));
            Ok::<_, SessionError>(Step::Go(At::Request(this)))
        })
        .await?;
        messages.extend(change);

        let answer = Answer::new(AssistantMessage::pending(provider, model, began));
        let first_piece = OnceCell::new();
        let request = Request {
            model: model.clone(),
            effort: settings.effort.clone(),
            messages,
            session: settings.cache_key,
            cache: true,
        };
        let changed = async || {
            answer.message.changed().await;
            first_piece.get_or_init(|| session.now());
        };
        let show = |live: &mut Live| {
            if let Some(attempt) = &mut live.attempt {
                attempt.message = Some(answer.message.now().clone());
            }
        };
        let called = show_while(run, service.answer(request, &answer), changed, show).await?;
        let now = session.now();
        let mut message = answer.message.into_inner();
        if !message.content.is_empty() {
            first_piece.get_or_init(|| now);
        }
        let remedy = match called.and_then(|()| check_ids(&message)) {
            Ok(()) => Remedy::None,
            Err(error) => {
                message.stop_reason = StopReason::Error;
                message.error_message = Some(error.message);
                error.remedy
            }
        };
        let billing = answer.billing.get();
        let call = ModelCall {
            attempt,
            answer: &message,
            billing,
            first_piece: first_piece.get().copied(),
            now,
        };
        self.0.report_call(conversation, call);
        let attempt_usage = AttemptUsage {
            provider: message.provider.clone(),
            model: message.model.clone(),
            kind: UsageKind::Generation,
            attempt,
            end: match message.stop_reason {
                StopReason::Error => ModelCallEnd::Failed,
                _ => ModelCallEnd::Answered,
            },
            milliseconds: now.saturating_sub(message.timestamp),
            usage: message.usage,
            billing,
        };
        match message.stop_reason {
            StopReason::Error if remedy == Remedy::Shorten && can_shrink() => {
                self.compact(
                    run,
                    this,
                    CompactionReason::Overflow,
                    Some(message),
                    Some(attempt_usage),
                )
                .await
            }
            StopReason::Error => {
                self.failed(run, this, message, remedy, attempt_usage).await
            }
            StopReason::ToolUse => self.call_tools(run, message, attempt_usage).await,
            _ => self.answered(run, message, attempt_usage).await,
        }
    }

    /// Puts the summary that is there already in place, and goes on.
    async fn place(&self, run: &Run<Self>, this: Try, summary: Written<'_>, setup: &Setup) -> Ran {
        let (conversation, reason) = (run.conversation(), CompactionReason::Threshold);
        run.commit(async |tx| {
            compaction::place(tx, &self.0, conversation, run.id(), reason, summary, setup).await?;
            let next = Try {
                compacted: true,
                ..this
            };
            Ok::<_, SessionError>(Step::Go(At::Prepare(next)))
        })
        .await?;
        Ok(())
    }

    /// Has a summary written, and then goes on.
    async fn compact(
        &self,
        run: &Run<Self>,
        this: Try,
        reason: CompactionReason,
        message: Option<AssistantMessage>,
        attempt_usage: Option<AttemptUsage>,
    ) -> Ran {
        let conversation = run.conversation();
        run.commit(async |tx| {
            keep(tx, conversation, message).await?;
            if let Some(usage) = attempt_usage {
                runs::append_usage(tx, conversation, usage).await?;
            }
            let input = CompactionInput {
                reason,
                instructions: None,
            };
            let owner = TaskOwner::Task(run.id());
            let task = tx.create_task::<Compaction>(owner, input).await?;
            runs::show_compaction(tx, conversation, task, reason).await?;
            let next = Try {
                compacted: true,
                ..this
            };
            Ok::<_, SessionError>(Step::Wait {
                then: At::Compact { task, next },
                on: vec![task],
                policy: JoinPolicy::AllSettled,
            })
        })
        .await?;
        Ok(())
    }

    async fn compacted(&self, run: &Run<Self>, task: TaskId, next: Try) -> Ran {
        let mut end = Cause::Run(RunEnd::ModelError);
        let why = match run.session().wait_for_task(task).await? {
            TaskOutcome::Completed { .. } => {
                run.commit(async |_| Ok::<_, SessionError>(Step::Go(At::Prepare(next))))
                    .await?;
                return Ok(());
            }
            TaskOutcome::Failed { error, .. } | TaskOutcome::Faulted { error } => {
                end = error
                    .detail
                    .and_then(|end| from_value(end).ok())
                    .unwrap_or(end);
                error.message
            }
            TaskOutcome::Orphaned { reason } => reason,
            TaskOutcome::Aborted { .. } => "It was stopped.".into(),
        };
        let why = format!("The conversation is too long, and it has no summary. {why}");
        self.fail(run, end, why, None, None).await
    }

    /// Asks again after the last process ended while the model answered.
    async fn resume(&self, run: &Run<Self>, this: Try) -> Ran {
        let conversation = run.conversation();
        self.0.telemetry.emit(|| Event::Resumed {
            conversation,
            what: Resumed::ModelCall,
        });
        let why = "The process ended while the model answered.";
        if run.record().restarts.is_none() {
            // It was closed in order, so nothing speaks against asking again at once.
            run.commit(async |tx| {
                runs::keep_partial(tx, conversation).await?;
                Ok::<_, SessionError>(Step::Go(At::Prepare(this)))
            })
            .await?;
            return Ok(());
        }
        match wait(this.attempt, Remedy::Wait(0)) {
            Some(wait) => self.retry(run, this, wait, why.into(), None, None).await,
            None => {
                self.fail(run, Cause::Run(RunEnd::Interrupted), why.into(), None, None)
                    .await
            }
        }
    }

    async fn failed(
        &self,
        run: &Run<Self>,
        this: Try,
        message: AssistantMessage,
        remedy: Remedy,
        attempt_usage: AttemptUsage,
    ) -> Ran {
        let why = message.error_message.clone().unwrap_or_default();
        match wait(this.attempt, remedy) {
            Some(wait) => {
                self.retry(run, this, wait, why, Some(message), Some(attempt_usage))
                    .await
            }
            None => {
                self.fail(
                    run,
                    end(remedy, run.session().now()),
                    why,
                    Some(message),
                    Some(attempt_usage),
                )
                .await
            }
        }
    }

    /// Sleeps, and then makes the next attempt.
    async fn retry(
        &self,
        run: &Run<Self>,
        this: Try,
        wait: u64,
        error: String,
        message: Option<AssistantMessage>,
        attempt_usage: Option<AttemptUsage>,
    ) -> Ran {
        let conversation = run.conversation();
        run.commit(async |tx| {
            keep(tx, conversation, message).await?;
            if let Some(usage) = attempt_usage {
                runs::append_usage(tx, conversation, usage).await?;
            }
            let from = tx.now();
            let at = from + wait;
            tx.doc(conversation, Live::default).await?.attempt = Some(Attempt {
                retry: Some(Retry { from, at, error }),
                ..Attempt::number(this.attempt)
            });
            Ok::<_, SessionError>(Step::Sleep {
                then: At::Prepare(Try {
                    attempt: this.attempt + 1,
                    ..this
                }),
                until: Some(at),
                signals: Vec::new(),
            })
        })
        .await?;
        Ok(())
    }

    /// Ends the run without an answer. Messages that wait stay where they are.
    async fn fail(
        &self,
        run: &Run<Self>,
        end: Cause,
        why: String,
        message: Option<AssistantMessage>,
        attempt_usage: Option<AttemptUsage>,
    ) -> Ran {
        let conversation = run.conversation();
        let mut ended = None;
        run.commit(async |tx| {
            keep(tx, conversation, message).await?;
            if let Some(usage) = attempt_usage {
                runs::append_usage(tx, conversation, usage).await?;
            }
            let outcome = Outcome::Failed(end, Some(why.clone()));
            ended = runs::end(tx, conversation, outcome).await?;
            Ok::<_, SessionError>(Step::Failed {
                error: TaskError::new(why),
                result: None,
            })
        })
        .await?;
        self.0.report_run(conversation, ended, false);
        Ok(())
    }

    async fn call_tools(
        &self,
        run: &Run<Self>,
        message: AssistantMessage,
        attempt_usage: AttemptUsage,
    ) -> Ran {
        let conversation = run.conversation();
        run.commit(async |tx| {
            let calls = message
                .tool_calls()
                .map(|call| (call.id.clone(), call.name.clone()));
            let calls: Vec<(String, String)> = calls.collect();
            let answer = runs::append_answer(tx, conversation, message).await?;
            runs::append_usage(tx, conversation, attempt_usage).await?;
            let mut slots = Vec::new();
            for (call, name) in calls {
                let input = ToolInput::Answered {
                    answer,
                    call: call.clone(),
                    structured: true,
                };
                let owner = TaskOwner::Task(run.id());
                let task = tx.create_task::<ToolTask>(owner, input).await?;
                slots.push(Slot::pending(task, call, name, None));
            }
            let tools: Vec<TaskId> = slots.iter().map(|slot| slot.task).collect();
            let live = tx.doc(conversation, Live::default).await?;
            live.attempt = None;
            live.tools = slots;
            if let Some(run) = &mut live.run {
                run.first.get_or_insert(answer);
                run.rounds += 1;
            }
            Ok::<_, SessionError>(Step::Wait {
                then: At::Tools {
                    answer: Some(answer),
                },
                on: tools,
                policy: JoinPolicy::AllSettled,
            })
        })
        .await?;
        Ok(())
    }

    /// Hands the run to the next generation, which sees what the tools found, or ends the run
    /// immediately when a valid `reply` call completed in this round (`ReplyGiven`).
    async fn go_on(&self, run: &Run<Self>, answer: Option<EntryId>) -> Ran {
        let conversation = run.conversation();
        let (mut ended, mut started) = (None, false);
        run.commit(async |tx| {
            let has_reply_schema = tx.existing_doc::<ReplyDoc>(conversation).await?.is_some();
            if has_reply_schema && let Some(answer_id) = answer {
                let slots = tx
                    .existing_doc::<Live>(conversation)
                    .await?
                    .map(|live| live.tools.clone())
                    .unwrap_or_default();
                if reply::round_has_valid_reply(tx, &slots).await? {
                    ended = runs::end(tx, conversation, Outcome::Answered(answer_id)).await?;
                    started = runs::start_next(tx, conversation).await?;
                    return Ok::<_, SessionError>(Step::Done(()));
                }
            }
            let placed = runs::place_steers(tx, conversation).await?;
            let owner = TaskOwner::Conversation(conversation);
            let next = tx
                .create_task::<Generation>(owner, GenerationInput {})
                .await?;
            let live = tx.doc(conversation, Live::default).await?;
            live.tools.clear();
            if let Some(run) = &mut live.run {
                run.task = next;
                run.inputs.extend(placed.into_iter().map(|(id, _)| id));
            }
            Ok::<_, SessionError>(Step::Done(()))
        })
        .await?;
        self.0.report_run(conversation, ended, started);
        Ok(())
    }

    async fn answered(
        &self,
        run: &Run<Self>,
        message: AssistantMessage,
        attempt_usage: AttemptUsage,
    ) -> Ran {
        let conversation = run.conversation();
        let (mut ended, mut started) = (None, false);
        run.commit(async |tx| {
            let answer = runs::append_answer(tx, conversation, message).await?;
            runs::append_usage(tx, conversation, attempt_usage).await?;
            ended = runs::end(tx, conversation, Outcome::Answered(answer)).await?;
            started = runs::start_next(tx, conversation).await?;
            Ok::<_, SessionError>(Step::Done(()))
        })
        .await?;
        self.0.report_run(conversation, ended, started);
        Ok(())
    }
}

/// How a run ends whose call failed for good.
pub(crate) fn end(remedy: Remedy, now: u64) -> Cause {
    match remedy {
        Remedy::SignIn => Cause::Run(RunEnd::SignedOut),
        Remedy::KeyRefused => Cause::Model(ModelFailure::KeyRefused),
        Remedy::NoCredit => Cause::Model(ModelFailure::NoCredit),
        Remedy::NotOffered => Cause::Model(ModelFailure::NotOffered),
        Remedy::RateLimit(wait) => {
            let resets_at = (wait > 0).then(|| now.checked_add(wait)).flatten();
            Cause::Model(ModelFailure::Limit { resets_at })
        }
        Remedy::Limit(reset) => {
            let resets_at = reset.and_then(|reset| match reset {
                Reset::At(at) => Some(at),
                Reset::After(wait) => now.checked_add(wait),
            });
            Cause::Model(ModelFailure::Limit { resets_at })
        }
        Remedy::Wait(_) => Cause::Model(ModelFailure::Unavailable),
        Remedy::None | Remedy::Shorten => Cause::Run(RunEnd::ModelError),
    }
}

/// How long to wait before a failed call is made again. None when it is not.
pub(crate) fn wait(attempt: u32, remedy: Remedy) -> Option<u64> {
    match remedy {
        Remedy::Wait(least) | Remedy::RateLimit(least)
            if attempt <= RETRIES && least <= LONGEST_WAIT =>
        {
            Some((FIRST_WAIT << (attempt - 1)).max(least))
        }
        _ => None,
    }
}

/// Adds the answer that failed, or else what the last process had stored of one.
async fn keep(
    tx: &mut Tx<'_>,
    conversation: ConversationId,
    message: Option<AssistantMessage>,
) -> Result<(), SessionError> {
    match message {
        Some(message) => runs::append_answer(tx, conversation, message)
            .await
            .map(drop),
        None => runs::keep_partial(tx, conversation).await,
    }
}

/// A person who allows a call must be able to tell it from the others, and so must the model that
/// reads its result.
fn check_ids(answer: &AssistantMessage) -> Result<(), CallError> {
    let mut ids = HashSet::new();
    let again = answer.tool_calls().find(|call| !ids.insert(&call.id));
    again.map_or(Ok(()), |call| {
        let why = format!("the model gave two calls the ID {}", call.id);
        Err(CallError::passing(why))
    })
}
