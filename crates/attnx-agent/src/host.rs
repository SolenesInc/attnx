use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use attnx_kernel::{ConversationId, Session, SessionError};
use attnx_models::{AssistantMessage, Billing, Model, Provider, Setup, StopReason, ToolSpec};
use attnx_telemetry::{Event, ModelCallEnd, Telemetry};
use futures::FutureExt;
use futures::future::{LocalBoxFuture, join_all, ready};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::agents::{self, AgentBinding, AgentTool, MainActor};
use crate::documents::{ModelRef, RunReport, Settings};
use crate::tool::Tool;

/// What a host gives its agent.
#[derive(Default)]
pub struct Host {
    pub(crate) providers: Vec<Rc<dyn Provider>>,
    pub(crate) tools: IndexMap<String, (ToolSpec, Rc<dyn Tool>)>,
    pub(crate) sections: Vec<Section>,
    pub(crate) skills: Option<SkillFinder>,
    pub(crate) telemetry: Telemetry,
    pub(crate) agent_binding: AgentBinding,
    pub(crate) movable_programs: bool,
    pub(crate) main_actors: RefCell<BTreeMap<ConversationId, MainActor>>,
}

/// Validated model and effort resolved for a subagent.
pub(crate) struct ResolvedModel {
    pub model: ModelRef,
    pub effort: Option<String>,
}

type SkillFinder = Box<dyn Fn(&Settings) -> SkillList>;

/// A model, and who offers it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Offer {
    pub provider: String,
    #[serde(flatten)]
    pub model: Model,
}

/// A call of a model that is over.
pub(crate) struct ModelCall<'a> {
    pub attempt: u32,
    pub answer: &'a AssistantMessage,
    pub billing: Billing,
    pub first_piece: Option<u64>,
    pub now: u64,
}

/// A named part of what the model is told. It is written for each model call, and the model hears
/// of it when it has changed. An empty text is none.
pub struct Section {
    name: String,
    text: Box<dyn Fn(&Settings) -> SectionText>,
}

/// The text of a section, which may still have to be found.
pub type SectionText = LocalBoxFuture<'static, String>;

/// A skill that the user can name, as in `/name`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Skill {
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

/// The skills of a conversation, which may still have to be found.
pub type SkillList = LocalBoxFuture<'static, Vec<Skill>>;

impl Section {
    pub fn new(name: impl Into<String>, text: impl Fn(&Settings) -> String + 'static) -> Self {
        Self::found(name, move |settings| ready(text(settings)).boxed_local())
    }

    /// One whose text has to be looked for, such as in files.
    pub fn found(
        name: impl Into<String>,
        text: impl Fn(&Settings) -> SectionText + 'static,
    ) -> Self {
        Section {
            name: name.into(),
            text: Box::new(text),
        }
    }
}

impl Host {
    pub fn provider(mut self, provider: impl Provider + 'static) -> Self {
        self.providers.push(Rc::new(provider));
        self
    }

    /// Of two tools with one name, the later one counts.
    pub fn tool(mut self, tool: impl Tool + 'static) -> Self {
        let spec = tool.spec();
        let name = spec.name.clone();
        self.tools.insert(name, (spec, Rc::new(tool)));
        self
    }

    pub fn section(mut self, section: Section) -> Self {
        self.sections.push(section);
        self
    }

    /// Finds the skills that the user can name for the conversation's settings.
    pub fn skills(mut self, skills: impl Fn(&Settings) -> SkillList + 'static) -> Self {
        self.skills = Some(Box::new(skills));
        self
    }

    pub fn telemetry(self, telemetry: Telemetry) -> Self {
        Host { telemetry, ..self }
    }

    /// Exposes the `agent` tool on this host with the chosen binding mode.
    pub fn with_agents(mut self, binding: AgentBinding) -> Self {
        self.agent_binding = binding;
        self.tool(AgentTool)
    }

    /// Enables whole-program hosts (`ToolInput::Program`), background start, Move, and explicit
    /// program Stop on this host. Left off by default until protocol 2 wires it.
    pub fn with_movable_programs(mut self) -> Self {
        self.movable_programs = true;
        self
    }

    /// Effective tool spec for `name`, switching program tools to their extended spec when
    /// `with_movable_programs` is enabled.
    pub(crate) fn effective_spec(&self, name: &str) -> Option<ToolSpec> {
        let (spec, tool) = self.tools.get(name)?;
        if self.movable_programs
            && let Some(program_spec) = tool.program_spec()
        {
            return Some(program_spec);
        }
        Some(spec.clone())
    }

    /// The models that a person can choose from.
    pub fn models(&self) -> Vec<Offer> {
        let of = |provider: &Rc<dyn Provider>| {
            let name = provider.name().to_owned();
            let models = provider.models().into_iter();
            models.map(move |model| Offer {
                provider: name.clone(),
                model,
            })
        };
        self.providers.iter().flat_map(of).collect()
    }

    pub(crate) async fn find_skills(&self, settings: &Settings) -> Vec<Skill> {
        match &self.skills {
            Some(skills) => skills(settings).await,
            None => Vec::new(),
        }
    }

    pub(crate) async fn setup_for(
        &self,
        session: &Session,
        conversation: ConversationId,
        settings: &Settings,
    ) -> Result<Setup, SessionError> {
        let names = self.sections.iter().map(|section| section.name.clone());
        let texts = self.sections.iter().map(|section| (section.text)(settings));
        let sections = names.zip(join_all(texts).await);
        let instructions = settings.instructions.clone().unwrap_or_default();
        let sections = sections.chain([("instructions".into(), instructions)]);
        let sections = sections.filter(|(_, text)| !text.is_empty());
        let allowed = agents::effective_tools_for_session(session, self, conversation).await?;
        Ok(Setup {
            sections: sections.collect(),
            tools: allowed
                .into_iter()
                .map(|spec| (spec.name.clone(), spec))
                .collect(),
        })
    }

    /// Validates a requested or inherited model, provider credentials (`available()`), and effort
    /// against `Model::efforts`. Inherited effort that the chosen model does not support falls back
    /// to the chosen model's default (`None`); an explicit unsupported effort is rejected.
    pub(crate) fn validate_model_choice(
        &self,
        requested_model: Option<&ModelRef>,
        parent_model: Option<&ModelRef>,
        requested_effort: Option<&str>,
        parent_effort: Option<&str>,
    ) -> Result<ResolvedModel, String> {
        let model_ref = requested_model.or(parent_model).ok_or_else(|| {
            "No model is configured. Specify `model` as \"provider/model\".".to_owned()
        })?;
        let provider = self
            .providers
            .iter()
            .find(|service| service.name() == model_ref.provider)
            .ok_or_else(|| {
                format!(
                    "Provider {:?} is not configured for model {}. Choose a model from a configured provider.",
                    model_ref.provider, model_ref.model
                )
            })?;
        provider.available().map_err(|why| {
            format!(
                "Provider {:?} is unavailable ({why}). Check its credentials or choose another provider.",
                model_ref.provider
            )
        })?;
        let models = provider.models();
        let spec = models
            .iter()
            .find(|m| m.id == model_ref.model)
            .ok_or_else(|| {
                format!(
                    "Model {} is not offered by provider {:?}. Choose an available model from that provider.",
                    model_ref, model_ref.provider
                )
            })?;
        let effort = match requested_effort {
            Some(explicit) => {
                if !spec.efforts.iter().any(|e| e == explicit) {
                    if spec.efforts.is_empty() {
                        return Err(format!(
                            "Effort {explicit:?} is not supported by {model_ref}. Omit `effort` for this model."
                        ));
                    }
                    return Err(format!(
                        "Effort {explicit:?} is not supported by {model_ref}. Choose one of: {}.",
                        spec.efforts.join(", ")
                    ));
                }
                Some(explicit.to_owned())
            }
            None => parent_effort
                .filter(|inherited| spec.efforts.iter().any(|e| e == inherited))
                .map(str::to_owned),
        };
        Ok(ResolvedModel {
            model: model_ref.clone(),
            effort,
        })
    }

    /// Validates the frozen model, provider credentials, and effort stored in `settings` before
    /// dispatching a carrier request.
    pub(crate) fn validate_settings_model(&self, settings: &Settings) -> Result<(), String> {
        self.validate_model_choice(
            settings.model.as_ref(),
            None,
            settings.effort.as_deref(),
            None,
        )
        .map(drop)
    }

    /// The model that the conversation works with, and who offers it, or why there is none.
    pub(crate) fn model<'a>(
        &self,
        settings: &'a Settings,
    ) -> Result<(&Rc<dyn Provider>, &'a ModelRef), String> {
        let named = settings.model.as_ref();
        let named = named.ok_or("The conversation has no model.")?;
        let ModelRef { provider, model } = named;
        let mut providers = self.providers.iter();
        let service = providers.find(|service| service.name() == provider);
        let none = || format!("There is no provider {provider} for the model {model}.");
        Ok((service.ok_or_else(none)?, named))
    }

    /// Tells that a run has ended, and that the next one has started.
    pub(crate) fn report_run(
        &self,
        conversation: ConversationId,
        ended: Option<RunReport>,
        started: bool,
    ) {
        if let Some(ended) = ended {
            self.telemetry.emit(|| Event::RunEnded {
                conversation,
                end: ended.end,
                rounds: ended.rounds,
                milliseconds: ended.milliseconds,
            });
        }
        if started {
            self.telemetry.emit(|| Event::RunStarted { conversation });
        }
    }

    /// Tells how a call of a model went.
    pub(crate) fn report_call(&self, conversation: ConversationId, call: ModelCall) {
        let ModelCall {
            attempt,
            answer,
            billing,
            first_piece,
            now,
        } = call;
        let began = answer.timestamp;
        self.telemetry.emit(|| Event::ModelCalled {
            conversation,
            provider: answer.provider.clone(),
            model: answer.model.clone(),
            attempt,
            end: match answer.stop_reason {
                StopReason::Error => ModelCallEnd::Failed,
                _ => ModelCallEnd::Answered,
            },
            milliseconds: now.saturating_sub(began),
            first_piece_milliseconds: first_piece.map(|at| at.saturating_sub(began)),
            usage: answer.usage,
            billing,
        });
    }

    pub(crate) fn set_main_actor(&self, root: ConversationId, actor: Option<MainActor>) {
        let mut map = self.main_actors.borrow_mut();
        match actor {
            Some(actor) => {
                map.insert(root, actor);
            }
            None => {
                map.remove(&root);
            }
        }
    }

    pub(crate) fn main_actor(&self, root: ConversationId) -> Option<MainActor> {
        self.main_actors.borrow().get(&root).cloned()
    }

    pub(crate) fn tool_named(&self, name: &str) -> Option<&Rc<dyn Tool>> {
        self.tools.get(name).map(|(_, tool)| tool)
    }
}
