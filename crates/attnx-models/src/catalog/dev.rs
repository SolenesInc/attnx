//! The parts of models.dev's experimental v2 format that attnx reads.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::Value;

use super::{Api, Facts, Price, Source};

#[derive(Deserialize)]
struct Provider {
    id: String,
    models: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Listed {
    Chat(Box<Chat>),
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct Chat {
    id: String,
    name: String,
    status: Option<String>,
    family: Option<String>,
    release_date: String,
    api: BTreeMap<String, Interface>,
    capabilities: Capabilities,
    limit: Limit,
    cost: Cost,
}

#[derive(Deserialize)]
struct Capabilities {
    tools: Tools,
    system_updates: bool,
    reasoning: Option<Reasoning>,
    #[serde(default)]
    cache: Value,
}

#[derive(Deserialize)]
struct Tools {
    supported: bool,
}

#[derive(Deserialize)]
struct Reasoning {
    #[serde(default)]
    effort: Vec<String>,
}

#[derive(Deserialize)]
struct Interface {
    #[serde(default)]
    capabilities: Overrides,
}

#[derive(Default, Deserialize)]
struct Overrides {
    system_updates: Option<bool>,
    tools: Option<Changes>,
}

#[derive(Deserialize)]
struct Changes {
    #[serde(default)]
    updates: Vec<String>,
}

#[derive(Deserialize)]
struct Limit {
    context: u64,
    input: Option<u64>,
    output: u64,
}

#[derive(Deserialize)]
struct Cost {
    text: Text,
}

#[derive(Deserialize)]
struct Text {
    input: Rate,
    output: Rate,
}

#[derive(Deserialize)]
struct Rate {
    price: f64,
    #[serde(default)]
    overrides: Vec<Value>,
}

pub(super) fn facts(source: Source, bytes: &[u8]) -> Result<BTreeMap<String, Facts>, String> {
    let provider: Provider = serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
    if provider.id != source.name() {
        return Err("models.dev returned another provider".into());
    }
    let mut models = BTreeMap::new();
    for (id, model) in provider.models {
        // A new or malformed model must not hold back the rest of the provider's page.
        if let Ok(Listed::Chat(chat)) = serde_json::from_value(model)
            && id == chat.id
            && let Some(facts) = chat.for_source(source)
        {
            models.insert(id, facts);
        }
    }
    Ok(models)
}

impl Chat {
    fn for_source(self, source: Source) -> Option<Facts> {
        let capabilities = self.capabilities;
        if !capabilities.tools.supported {
            return None;
        }
        let text = self.cost.text;
        let price = Price {
            input: text.input.price,
            output: text.output.price,
        };
        let (api, interface) = match source {
            Source::OpenAi => (Api::Responses, self.api.get("responses")?),
            Source::Anthropic => (Api::Messages, self.api.get("messages")?),
            Source::OpenCode | Source::OpenCodeGo => {
                // Free models answer only inside OpenCode. The gateway translates Responses for
                // models that speak neither of our APIs.
                if price.input == 0.0 && price.output == 0.0 {
                    return None;
                }
                if let Some(responses) = self.api.get("responses") {
                    (Api::Responses, responses)
                } else if let Some(messages) = self.api.get("messages") {
                    (Api::Messages, messages)
                } else {
                    let translated = self
                        .api
                        .get("chat-completions")
                        .or_else(|| self.api.get("generate-content"))?;
                    (Api::Responses, translated)
                }
            }
        };
        let efforts = capabilities
            .reasoning
            .map(|reasoning| reasoning.effort)
            .unwrap_or_default();
        let overrides = &interface.capabilities;
        let system_updates = overrides
            .system_updates
            .unwrap_or(capabilities.system_updates);
        let hidden = matches!(self.status.as_deref(), Some("deprecated" | "beta"))
            || (source == Source::Anthropic && (!system_updates || efforts.is_empty()));
        let tool_updates = source == Source::Anthropic
            && overrides.tools.as_ref().is_some_and(|tools| {
                ["add", "remove"]
                    .iter()
                    .all(|change| tools.updates.iter().any(|name| name == change))
            });
        let expensive_above = text
            .input
            .overrides
            .iter()
            .filter_map(|price| price["when"]["context"]["gt"].as_u64())
            .min();
        Some(Facts {
            hidden,
            name: self.name,
            family: self.family.unwrap_or(self.id),
            released: self.release_date,
            context: self.limit.context,
            input: self.limit.input,
            output: self.limit.output,
            price,
            expensive_above,
            efforts,
            api,
            system_updates,
            tool_updates,
            explicit_cache: capabilities.cache["explicit"].is_object(),
        })
    }
}
