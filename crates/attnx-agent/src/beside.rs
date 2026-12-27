use attnx_kernel::{ConversationId, Session, SessionError};
use attnx_models::{
    Answer, AssistantMessage, Message, Part, Request, Setup, StopReason, ToolCall,
    ToolResultMessage, Usage, UserMessage,
};

use crate::context::Context;
use crate::documents::{ModelRef, Settings};
use crate::generation;
use crate::host::{Host, ModelCall};

/// The tools stay in the request, because without them the provider would find nothing in its cache.
const NO_TOOLS: &str = "Answer this in words. No tool runs for it.";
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

/// Asks the model something after all that the conversation holds, and stores nothing of it.
pub(crate) async fn ask(
    host: &Host,
    session: &Session,
    conversation: ConversationId,
    question: String,
) -> Result<Beside, SessionError> {
    let mut usage = Usage::default();
    let answer = answer(host, session, conversation, question, &mut usage).await?;
    Ok(Beside { answer, usage })
}

async fn answer(
    host: &Host,
    session: &Session,
    conversation: ConversationId,
    question: String,
    usage: &mut Usage,
) -> Result<Result<String, String>, SessionError> {
    let settings = session.snapshot::<Settings>(conversation).await?;
    let settings = settings.unwrap_or_default();
    let (service, ModelRef { provider, model }) = match host.model(&settings) {
        Ok(found) => found,
        Err(why) => return Ok(Err(why)),
    };
    let mut messages = Context::of(session, conversation).await?.messages();
    if messages.is_empty() {
        return Ok(Err("The conversation is empty.".into()));
    }
    messages.push(Message::User(UserMessage {
        content: vec![Part::text(question), Part::text(NO_TOOLS)],
        timestamp: session.now(),
    }));
    // After a summary, the conversation holds the setup only once the next run has started.
    let wanted = host.setup(&settings).await;
    let change = Setup::of(&messages).change_to(&wanted, session.now());
    messages.extend(change.map(Message::System));
    let (mut attempt, mut deaf_answers) = (1, 0);
    loop {
        let answer = Answer::new(AssistantMessage::pending(provider, model, session.now()));
        let request = Request {
            model: model.clone(),
            effort: settings.effort.clone(),
            messages: messages.clone(),
            session: settings.cache_key.clone(),
            cache: true,
        };
        let called = service.answer(request, &answer).await;
        let mut message = answer.message.into_inner();
        if let Err(error) = &called {
            message.stop_reason = StopReason::Error;
            message.error_message = Some(error.message.clone());
        }
        let call = ModelCall {
            attempt,
            answer: &message,
            billing: answer.billing.get(),
            first_piece: None,
            now: session.now(),
        };
        host.report_call(conversation, call);
        *usage += message.usage;
        if let Err(error) = called {
            let Some(wait) = generation::wait(attempt, error.remedy) else {
                return Ok(Err(error.message));
            };
            session.sleep_until(session.now() + wait).await;
            attempt += 1;
            continue;
        }
        let text = message.text().trim().to_owned();
        match message.stop_reason {
            StopReason::Stop if !text.is_empty() => return Ok(Ok(text)),
            StopReason::Length => return Ok(Err("The answer was cut short.".into())),
            StopReason::ToolUse if deaf_answers + 1 < DEAF_ANSWERS => {
                (attempt, deaf_answers) = (1, deaf_answers + 1);
                let refusals = refusals(&message, session.now());
                messages.push(Message::Assistant(message));
                messages.extend(refusals);
            }
            _ => return Ok(Err("The model gave no answer in words.".into())),
        }
    }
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
