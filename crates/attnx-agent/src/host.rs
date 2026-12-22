use std::rc::Rc;

use attnx_models::{Model, Provider, Setup, ToolSpec};
use attnx_telemetry::Telemetry;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::documents::Settings;
use crate::tool::Tool;

/// What a host gives its agent.
#[derive(Default)]
pub struct Host {
    pub(crate) providers: Vec<Rc<dyn Provider>>,
    pub(crate) tools: IndexMap<String, (ToolSpec, Rc<dyn Tool>)>,
    pub(crate) sections: Vec<Section>,
    pub(crate) telemetry: Telemetry,
}

/// A model, and who offers it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Offer {
    pub provider: String,
    #[serde(flatten)]
    pub model: Model,
}

/// A named part of what the model is told. It is written for each model call, and the model hears
/// of it when it has changed. An empty text is none.
pub struct Section {
    name: String,
    text: Box<dyn Fn(&Settings) -> String>,
}

impl Section {
    pub fn new(name: impl Into<String>, text: impl Fn(&Settings) -> String + 'static) -> Self {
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

    pub fn telemetry(self, telemetry: Telemetry) -> Self {
        Host { telemetry, ..self }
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

    pub(crate) fn setup(&self, settings: &Settings) -> Setup {
        let sections = self.sections.iter();
        let sections = sections.map(|section| (section.name.clone(), (section.text)(settings)));
        let instructions = settings.instructions.clone().unwrap_or_default();
        let sections = sections.chain([("instructions".into(), instructions)]);
        let sections = sections.filter(|(_, text)| !text.is_empty());
        let tools = self.tools.iter();
        Setup {
            sections: sections.collect(),
            tools: tools
                .map(|(name, (spec, _))| (name.clone(), spec.clone()))
                .collect(),
        }
    }

    pub(crate) fn provider_named(&self, name: &str) -> Option<&Rc<dyn Provider>> {
        self.providers
            .iter()
            .find(|provider| provider.name() == name)
    }

    pub(crate) fn tool_named(&self, name: &str) -> Option<&Rc<dyn Tool>> {
        self.tools.get(name).map(|(_, tool)| tool)
    }
}
