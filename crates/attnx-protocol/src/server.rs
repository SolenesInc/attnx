use std::pin::pin;

use attnx_agent::{Agent, Compact, Conversation, Input, Settings, Skill};
use attnx_kernel::{Delivery, SessionError, SubmissionProgress};
use futures::future::{Either, pending, select};
use futures::stream::FuturesUnordered;
use futures::{Stream, StreamExt};

use crate::view::{View, asking};
use crate::wire::{BesideEnd, Command, Item, Message, Setup, VERSION};

const EVERY_TOOL: &str = "*";

/// Works for one client until its lines end. The tasks that then still run stop, and go on when the
/// session is opened again.
pub async fn serve(
    agent: &Agent,
    lines: impl Stream<Item = String>,
    send: impl Fn(Message),
) -> Result<(), SessionError> {
    let mut lines = pin!(lines);
    let Some(line) = lines.next().await else {
        return Ok(());
    };
    let refuse = |why: String| send(Message::Refused { why });
    let (chat, mut view) = match open(agent, &line, &send).await {
        Ok(opened) => opened,
        Err(error) => {
            if let SessionError::Rejected(why) = &error {
                refuse(why.clone());
            }
            return Err(error);
        }
    };
    send(Message::Opened {
        protocol: VERSION,
        conversation: chat.id(),
        models: agent.models(),
    });
    let mut last_skills = None;
    emit_skills(&chat, &mut last_skills, &send).await?;
    let talk = async {
        let mut questions = FuturesUnordered::new();
        loop {
            let mut asked = None;
            let mut refresh_skills = false;
            let news = {
                let answer = async {
                    match questions.next().await {
                        Some(answer) => answer,
                        None => pending().await,
                    }
                };
                let (seen, answer) = (pin!(view.next()), pin!(answer));
                match select(lines.next(), select(seen, answer)).await {
                    Either::Left((None, _)) => return Ok(()),
                    Either::Left((Some(line), _)) => match read(&line) {
                        Ok(Command::AskBeside { request, question }) => {
                            asked = Some(ask_beside(&chat, request, question));
                            Ok(Vec::new())
                        }
                        Ok(command) => {
                            refresh_skills = matches!(command, Command::Configure { .. });
                            obey(agent, &chat, command).await
                        }
                        Err(error) => Err(error),
                    },
                    Either::Right((Either::Left((news, _)) | Either::Right((news, _)), _)) => news,
                }
            };
            questions.extend(asked);
            match news {
                Ok(news) => {
                    refresh_skills |= news.iter().any(|message| {
                        matches!(
                            message,
                            Message::Item {
                                item: Item::End(_),
                                ..
                            }
                        )
                    });
                    news.into_iter().for_each(&send);
                    if refresh_skills {
                        emit_skills(&chat, &mut last_skills, &send).await?;
                    }
                }
                Err(SessionError::Rejected(why)) => refuse(why),
                Err(ended) => return Err(ended),
            }
        }
    };
    match select(pin!(talk), pin!(agent.runner().serve())).await {
        Either::Left((done, _)) => done,
        Either::Right((ended, _)) => Err(ended),
    }
}

async fn open(
    agent: &Agent,
    line: &str,
    send: impl Fn(Message),
) -> Result<(Conversation, View), SessionError> {
    let Command::Open {
        protocol,
        after,
        conversation,
        fork,
        setup,
    } = read(line)?
    else {
        return rejected("the first message must be open");
    };
    if protocol != VERSION {
        return rejected(format!("attnx speaks protocol {VERSION}, not {protocol}"));
    }
    let mut chat = conversation.map_or_else(|| agent.root(), |id| agent.conversation(id));
    let conversation = chat.id();
    let lost = |what: String| {
        send(Message::Lost {
            conversation,
            after,
        });
        rejected(format!("the session does not hold {what}"))
    };
    let known = agent
        .session()
        .read(|session| session.conversation(conversation));
    if known.await?.is_none() {
        return lost(format!("conversation {conversation}"));
    }
    let mut view = View::open(chat.clone(), after).await?;
    if let Some(after) = after
        && !view.is_after(after)
    {
        return lost(format!("position {after}"));
    }
    if fork {
        let Some(at) = after else {
            return rejected("a fork needs the position that it goes on from");
        };
        chat = chat.fork(at).await?;
        view = View::open(chat.clone(), after).await?;
    }
    configure(agent, &chat, setup).await?;
    chat.stop_others().await?;
    Ok((chat, view))
}

async fn ask_beside(
    chat: &Conversation,
    request: String,
    question: String,
) -> Result<Vec<Message>, SessionError> {
    let beside = chat.ask_beside(question).await?;
    let end = match beside.answer {
        Ok(text) => BesideEnd::Answered { text },
        Err(why) => BesideEnd::Failed { why },
    };
    let usage = beside.usage;
    Ok(vec![Message::Beside {
        request,
        end,
        usage,
    }])
}

fn read(line: &str) -> Result<Command, SessionError> {
    serde_json::from_str(line).or_else(|error| rejected(format!("this is no command: {error}")))
}

async fn obey(
    agent: &Agent,
    chat: &Conversation,
    command: Command,
) -> Result<Vec<Message>, SessionError> {
    match command {
        Command::Open { .. } => rejected("the conversation is open already"),
        Command::Configure { setup } => {
            configure(agent, chat, setup).await?;
            Ok(Vec::new())
        }
        Command::AskBeside { .. } => unreachable!("the loop takes it, to go on meanwhile"),
        Command::Submit {
            request,
            content,
            mode,
        } => {
            let request_id = Some(request.clone());
            let input = Input {
                content,
                mode,
                request_id,
            };
            chat.submit(input).await?;
            progress(chat, request).await
        }
        Command::Compact {
            request,
            instructions,
        } => {
            let request_id = Some(request.clone());
            let wanted = Compact {
                instructions,
                request_id,
            };
            chat.compact(wanted).await?;
            progress(chat, request).await
        }
        Command::Withdraw { request } => {
            let Some(submission) = chat.submission(&request).await? else {
                return rejected(format!("there is no message {request}"));
            };
            chat.withdraw(submission.id).await?;
            progress(chat, request).await
        }
        Command::Decide { call, decision } => {
            let live = chat.watch().next().await?.unwrap_or_default();
            let Some(task) = asking(&live, &call) else {
                return rejected(format!("the call {call} does not wait for a decision"));
            };
            match chat.decide(task, decision).await? {
                Delivery::Delivered => Ok(Vec::new()),
                _ => rejected(format!("the call {call} is decided already")),
            }
        }
        Command::Continue => {
            chat.go_on().await?;
            Ok(Vec::new())
        }
        Command::Stop => {
            let mut news = Vec::new();
            let taken_back = chat.abort().await?.into_iter();
            for request in taken_back.filter_map(|message| message.request_id) {
                news.extend(progress(chat, request).await?);
            }
            Ok(news)
        }
    }
}

fn rejected<T>(why: impl Into<String>) -> Result<T, SessionError> {
    Err(SessionError::Rejected(why.into()))
}

async fn emit_skills(
    chat: &Conversation,
    last_skills: &mut Option<Vec<Skill>>,
    send: &impl Fn(Message),
) -> Result<(), SessionError> {
    let skills = chat.skills().await?;
    if last_skills.as_ref() != Some(&skills) {
        send(Message::Skills {
            skills: skills.clone(),
        });
        *last_skills = Some(skills);
    }
    Ok(())
}

async fn configure(agent: &Agent, chat: &Conversation, setup: Setup) -> Result<(), SessionError> {
    chat.configure(|settings: &mut Settings| {
        let Setup {
            cwd,
            model,
            effort,
            instructions,
            free_tools,
        } = setup;
        settings.cwd = cwd;
        settings.model = model.or_else(|| agent.first_model());
        settings.effort = effort;
        settings.instructions = instructions;
        let is_every = free_tools.iter().any(|tool| tool == EVERY_TOOL);
        settings.free_tools = (!is_every).then_some(free_tools);
    })
    .await
}

async fn progress(chat: &Conversation, request: String) -> Result<Vec<Message>, SessionError> {
    let submission = chat.submission(&request).await?;
    let progress = submission.map(|submission| submission.progress);
    Ok(match progress {
        Some(SubmissionProgress::Input(progress)) => {
            vec![Message::Submission { request, progress }]
        }
        _ => Vec::new(),
    })
}
