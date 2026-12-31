use std::rc::Rc;

use attnx_kernel::{ConversationId, Session, SessionError};
use attnx_models::{
    Answer, AssistantMessage, CallError, Message, Part, Provider, Remedy, Request, Setup,
    StopReason, ToolCall, ToolResultMessage, Usage, UserMessage,
};

use attnx_telemetry::ModelCallEnd;

use crate::context::Context;
use crate::documents::{AttemptUsage, ModelRef, Settings, UsageKind};
use crate::generation;
use crate::host::{Host, ModelCall};
use crate::runs::Spent;

/// The tools stay in the request, because without them the provider would find nothing in its cache.
pub(crate) const NO_TOOLS: &str = "Answer this in words. No tool runs for it.";
/// How many answers in a row may call tools. A model that has heard it so often does not listen.
const DEAF_ANSWERS: usize = 3;

/// What became of a question beside the conversation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Beside {
    /// The error says why there is no answer.
    pub answer: Result<String, String>,
    /// What all calls of the model for it used, which no run counts.
    pub usage: Usage,
}

/// What the model said to a question beside the conversation, or why it gave no answer.
pub(crate) struct Said {
    pub answer: Result<String, CallError>,
    pub spent: Spent,
}

/// Asks the model something after all that the conversation holds, and stores nothing of it.
pub(crate) async fn ask(
    host: &Host,
    session: &Session,
    conversation: ConversationId,
    question: String,
) -> Result<Beside, SessionError> {
    let mut usage = Usage::default();
    let settings = session.snapshot::<Settings>(conversation).await?;
    let settings = settings.unwrap_or_default();
    let messages = Context::of(session, conversation).await?.messages();
    let model = match host.model(&settings) {
        Ok(_) if messages.is_empty() => Err("The conversation is empty.".into()),
        found => found,
    };
    let model = match model {
        Ok(model) => model,
        Err(why) => {
            let answer = Err(why);
            return Ok(Beside { answer, usage });
        }
    };
    let question = vec![Part::text(question), Part::text(NO_TOOLS)];
    let mut request = request(
        host,
        session,
        conversation,
        &settings,
        model.1,
        messages,
        question,
    )
    .await?;
    let mut attempt = 1;
    let answer = loop {
        let said = answer(
            host,
            session,
            conversation,
            model.clone(),
            &mut request,
            attempt,
            None,
        )
        .await;
        usage += said.spent.usage;
        match said.answer {
            Ok(text) => break Ok(text),
            Err(error) => match generation::wait(attempt, error.remedy) {
                Some(wait) => session.sleep_until(session.now() + wait).await,
                None => break Err(error.message),
            },
        }
        attempt += 1;
    };
    Ok(Beside { answer, usage })
}

/// The question after the messages of the conversation, with its tools. All before the question is as
/// the conversation sends it, so the provider reads it from its cache.
pub(crate) async fn request(
    host: &Host,
    session: &Session,
    conversation: ConversationId,
    settings: &Settings,
    model: &ModelRef,
    mut messages: Vec<Message>,
    question: Vec<Part>,
) -> Result<Request, SessionError> {
    messages.push(Message::User(UserMessage {
        content: question,
        timestamp: session.now(),
    }));
    // After a summary, the conversation holds the setup only once the next run has started.
    let wanted = host.setup_for(session, conversation, settings).await?;
    let change = Setup::of(&messages).change_to(&wanted, session.now());
    messages.extend(change.map(Message::System));
    Ok(Request {
        model: model.model.clone(),
        effort: settings.effort.clone(),
        messages,
        session: settings.cache_key.clone(),
        cache: true,
    })
}

/// Makes one attempt at an answer in words. No tool runs for it. The request then holds the calls that
/// the model made all the same, and that they were refused.
pub(crate) async fn answer(
    host: &Host,
    session: &Session,
    conversation: ConversationId,
    (service, named): (Rc<dyn Provider>, &ModelRef),
    request: &mut Request,
    attempt: u32,
    usage_kind: Option<UsageKind>,
) -> Said {
    let mut spent = Spent {
        model: named.clone(),
        usage: Usage::default(),
        calls: Vec::new(),
    };
    let mut deaf_answers = 0;
    let answer = loop {
        let ModelRef { provider, model } = named;
        let began = session.now();
        let answer = Answer::new(AssistantMessage::pending(provider, model, began));
        let called = service.answer(request.clone(), &answer).await;
        let mut message = answer.message.into_inner();
        if let Err(error) = &called {
            message.stop_reason = StopReason::Error;
            message.error_message = Some(error.message.clone());
        }
        let billing = answer.billing.get();
        let now = session.now();
        let call = ModelCall {
            attempt,
            answer: &message,
            billing,
            first_piece: None,
            now,
        };
        host.report_call(conversation, call);
        if let Some(kind) = usage_kind {
            spent.calls.push(AttemptUsage {
                provider: message.provider.clone(),
                model: message.model.clone(),
                kind,
                attempt,
                end: match message.stop_reason {
                    StopReason::Error => ModelCallEnd::Failed,
                    _ => ModelCallEnd::Answered,
                },
                milliseconds: now.saturating_sub(began),
                usage: message.usage,
                billing,
            });
        }
        spent.usage += message.usage;
        if let Err(error) = called {
            break Err(error);
        }
        let text = message.text().trim().to_owned();
        match message.stop_reason {
            StopReason::Stop if !text.is_empty() => break Ok(text),
            // The window can be full before the answer is whole.
            StopReason::Length => {
                break Err(CallError::new("The answer was cut short.", Remedy::Shorten));
            }
            StopReason::ToolUse if deaf_answers + 1 < DEAF_ANSWERS => {
                deaf_answers += 1;
                let refusals = refusals(&message, session.now());
                request.messages.push(Message::Assistant(message));
                request.messages.extend(refusals);
            }
            _ => break Err(CallError::lasting("The model gave no answer in words.")),
        }
    };
    Said { answer, spent }
}

fn refusals(answer: &AssistantMessage, timestamp: u64) -> Vec<Message> {
    let refuse = |call: &ToolCall| {
        Message::ToolResult(ToolResultMessage {
            tool_call_id: call.id.clone(),
            tool_name: call.name.clone(),
            content: vec![Part::text(NO_TOOLS)],
            details: None,
            is_error: true,
            timestamp,
        })
    };
    answer.tool_calls().map(refuse).collect()
}
