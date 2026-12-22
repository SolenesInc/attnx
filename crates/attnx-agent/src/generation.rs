use std::cell::OnceCell;
use std::collections::HashSet;
use std::rc::Rc;

use attnx_kernel::{
    ConversationId, JoinPolicy, Run, SessionError, Step, Task, TaskError, TaskId, TaskOwner,
    TaskRecord, Tx,
};
use attnx_models::{Answer, AssistantMessage, CallError, Message, Request, Setup, StopReason};
use attnx_telemetry::{Event, ModelCallEnd, Resumed, RunEnd};
use serde::{Deserialize, Serialize};

use crate::context;
use crate::documents::{Attempt, Live, ModelRef, Retry, RunReport, Settings, Slot, SlotStatus};
use crate::host::Host;
use crate::progress::show_while;
use crate::runs::{self, Boundary, Outcome};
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
    Prepare {
        attempt: u32,
    },
    /// The model answers. A task that starts here was cut off.
    Request {
        attempt: u32,
    },
    /// The model waits for its tools.
    Tools,
}

type Ran = Result<(), TaskError>;

impl Task for Generation {
    const KIND: &'static str = "generation";
    const VERSION: u32 = 1;
    type Input = GenerationInput;
    type Checkpoint = At;
    type Output = ();

    fn start(_: &GenerationInput) -> At {
        At::Prepare { attempt: 1 }
    }

    async fn run(&self, run: &Run<Self>, at: At) -> Ran {
        match at {
            At::Prepare { attempt } => self.ask(run, attempt).await,
            At::Request { attempt } => self.resume(run, attempt).await,
            At::Tools => self.go_on(run).await,
        }
    }

    async fn abort(&self, run: &Run<Self>, _: At) -> Ran {
        let conversation = run.conversation();
        let (mut ended, mut started) = (None, false);
        run.commit(async |tx| {
            runs::keep_partial(tx, conversation).await?;
            let outcome = Outcome::Failed(RunEnd::Aborted, None);
            ended = runs::end(tx, conversation, outcome).await?;
            // The abort took back what waited then, so these messages were sent after it.
            started = runs::start_next(tx, conversation).await?;
            Ok::<_, SessionError>(Step::Aborted {
                reason: None,
                result: None,
            })
        })
        .await?;
        self.report(conversation, ended, started);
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
        let outcome = Outcome::Failed(RunEnd::Faulted, Some(error.message.clone()));
        let ended = runs::end(tx, conversation, outcome).await?;
        self.report(conversation, ended, false);
        Ok(())
    }
}

impl Generation {
    async fn ask(&self, run: &Run<Self>, attempt: u32) -> Ran {
        let (session, conversation) = (run.session(), run.conversation());
        let settings = session.snapshot::<Settings>(conversation).await?;
        let settings = settings.unwrap_or_default();
        let Some(ModelRef { provider, model }) = &settings.model else {
            let why = "The conversation has no model.";
            return self.fail(run, RunEnd::NoModel, why.into(), None).await;
        };
        let Some(service) = self.0.provider_named(provider) else {
            let why = format!("There is no provider {provider} for the model {model}.");
            return self.fail(run, RunEnd::NoModel, why, None).await;
        };
        let mut messages = context::messages(session, conversation).await?;
        let said = |message: &&Message| !matches!(message, Message::System(_));
        let last = messages.iter().rfind(said);
        if !matches!(last, Some(Message::User(_) | Message::ToolResult(_))) {
            let why = "The conversation has nothing to answer.";
            return self
                .fail(run, RunEnd::NothingToAnswer, why.into(), None)
                .await;
        }
        let began = session.now();
        let change = Setup::of(&messages).change_to(&self.0.setup(&settings), began);
        let change = change.map(Message::System);
        run.commit(async |tx| {
            if let Some(change) = &change {
                runs::append(tx, conversation, "system", change, None).await?;
            }
            tx.doc(conversation, Live::default).await?.attempt = Some(Attempt {
                number: attempt,
                message: None,
                retry: None,
            });
            Ok::<_, SessionError>(Step::Go(At::Request { attempt }))
        })
        .await?;
        messages.extend(change);

        let answer = Answer::new(AssistantMessage::pending(provider, model, began));
        let first_piece = OnceCell::new();
        let request = Request {
            model: model.clone(),
            effort: settings.effort.clone(),
            messages,
            cache_key: settings.cache_key.clone(),
        };
        let changed = async || {
            answer.changed().await;
            first_piece.get_or_init(|| session.now());
        };
        let show = |live: &mut Live| {
            if let Some(attempt) = &mut live.attempt {
                attempt.message = Some(answer.now().clone());
            }
        };
        let called = show_while(run, service.answer(request, &answer), changed, show).await?;
        let now = session.now();
        let mut message = answer.into_inner();
        if !message.content.is_empty() {
            first_piece.get_or_init(|| now);
        }
        let retry_after = match called.and_then(|()| check_ids(&message)) {
            Ok(()) => None,
            Err(error) => {
                message.stop_reason = StopReason::Error;
                message.error_message = Some(error.message);
                error.retry_after
            }
        };
        self.0.telemetry.emit(|| Event::ModelCalled {
            conversation,
            provider: provider.clone(),
            model: model.clone(),
            attempt,
            end: match message.stop_reason {
                StopReason::Error => ModelCallEnd::Failed,
                _ => ModelCallEnd::Answered,
            },
            milliseconds: now.saturating_sub(began),
            first_piece_milliseconds: first_piece.get().map(|at| at.saturating_sub(began)),
            usage: message.usage,
        });
        match message.stop_reason {
            StopReason::Error => self.failed(run, attempt, message, retry_after).await,
            StopReason::ToolUse => self.call_tools(run, message).await,
            _ => self.answered(run, message).await,
        }
    }

    /// Asks again after the last process ended while the model answered.
    async fn resume(&self, run: &Run<Self>, attempt: u32) -> Ran {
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
                Ok::<_, SessionError>(Step::Go(At::Prepare { attempt }))
            })
            .await?;
            return Ok(());
        }
        if attempt > RETRIES {
            return self.fail(run, RunEnd::Interrupted, why.into(), None).await;
        }
        self.retry(run, attempt, 0, why.into(), None).await
    }

    async fn failed(
        &self,
        run: &Run<Self>,
        attempt: u32,
        message: AssistantMessage,
        retry_after: Option<u64>,
    ) -> Ran {
        let why = message.error_message.clone().unwrap_or_default();
        match retry_after {
            Some(wait) if attempt <= RETRIES && wait <= LONGEST_WAIT => {
                self.retry(run, attempt, wait, why, Some(message)).await
            }
            _ => self.fail(run, RunEnd::ModelError, why, Some(message)).await,
        }
    }

    /// Sleeps, and then makes the next attempt.
    async fn retry(
        &self,
        run: &Run<Self>,
        attempt: u32,
        at_least: u64,
        error: String,
        message: Option<AssistantMessage>,
    ) -> Ran {
        let conversation = run.conversation();
        let wait = (FIRST_WAIT << (attempt - 1)).max(at_least);
        run.commit(async |tx| {
            keep(tx, conversation, message).await?;
            let from = tx.now();
            let at = from + wait;
            tx.doc(conversation, Live::default).await?.attempt = Some(Attempt {
                number: attempt,
                message: None,
                retry: Some(Retry { from, at, error }),
            });
            Ok::<_, SessionError>(Step::Sleep {
                then: At::Prepare {
                    attempt: attempt + 1,
                },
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
        end: RunEnd,
        why: String,
        message: Option<AssistantMessage>,
    ) -> Ran {
        let conversation = run.conversation();
        let mut ended = None;
        run.commit(async |tx| {
            keep(tx, conversation, message).await?;
            let outcome = Outcome::Failed(end, Some(why.clone()));
            ended = runs::end(tx, conversation, outcome).await?;
            Ok::<_, SessionError>(Step::Failed {
                error: TaskError::new(why),
                result: None,
            })
        })
        .await?;
        self.report(conversation, ended, false);
        Ok(())
    }

    async fn call_tools(&self, run: &Run<Self>, message: AssistantMessage) -> Ran {
        let conversation = run.conversation();
        run.commit(async |tx| {
            let calls = message
                .tool_calls()
                .map(|call| (call.id.clone(), call.name.clone()));
            let calls: Vec<(String, String)> = calls.collect();
            let answer = runs::append_answer(tx, conversation, message).await?;
            let mut slots = Vec::new();
            for (call, name) in calls {
                let input = ToolInput {
                    answer,
                    call: call.clone(),
                };
                let owner = TaskOwner::Task(run.id());
                slots.push(Slot {
                    task: tx.create_task::<ToolTask>(owner, input).await?,
                    call,
                    name,
                    status: SlotStatus::Pending,
                    output: None,
                    entry: None,
                });
            }
            let tools: Vec<TaskId> = slots.iter().map(|slot| slot.task).collect();
            let live = tx.doc(conversation, Live::default).await?;
            live.attempt = None;
            live.tools = slots;
            if let Some(run) = &mut live.run {
                run.rounds += 1;
            }
            Ok::<_, SessionError>(Step::Wait {
                then: At::Tools,
                on: tools,
                policy: JoinPolicy::AllSettled,
            })
        })
        .await?;
        Ok(())
    }

    /// Hands the run to the next generation, which sees what the tools found.
    async fn go_on(&self, run: &Run<Self>) -> Ran {
        let conversation = run.conversation();
        run.commit(async |tx| {
            let placed = runs::place(tx, conversation, Boundary::AfterTools).await?;
            let owner = TaskOwner::Conversation(conversation);
            let next = tx
                .create_task::<Generation>(owner, GenerationInput {})
                .await?;
            let live = tx.doc(conversation, Live::default).await?;
            live.tools.clear();
            if let Some(run) = &mut live.run {
                run.task = next;
                run.inputs.extend(placed);
            }
            Ok::<_, SessionError>(Step::Done(()))
        })
        .await?;
        Ok(())
    }

    async fn answered(&self, run: &Run<Self>, message: AssistantMessage) -> Ran {
        let conversation = run.conversation();
        let (mut ended, mut started) = (None, false);
        run.commit(async |tx| {
            let answer = runs::append_answer(tx, conversation, message).await?;
            ended = runs::end(tx, conversation, Outcome::Answered(answer)).await?;
            started = runs::start_next(tx, conversation).await?;
            Ok::<_, SessionError>(Step::Done(()))
        })
        .await?;
        self.report(conversation, ended, started);
        Ok(())
    }

    fn report(&self, conversation: ConversationId, ended: Option<RunReport>, started: bool) {
        let telemetry = &self.0.telemetry;
        if let Some(ended) = ended {
            telemetry.emit(|| Event::RunEnded {
                conversation,
                end: ended.end,
                rounds: ended.rounds,
                milliseconds: ended.milliseconds,
            });
        }
        if started {
            telemetry.emit(|| Event::RunStarted { conversation });
        }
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
