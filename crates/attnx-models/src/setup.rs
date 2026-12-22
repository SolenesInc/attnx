use indexmap::IndexMap;

use crate::message::{Message, SystemMessage, ToolName, ToolSpec};

/// The instructions and the tools that a model has at one point of a conversation.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Setup {
    /// The parts of the instructions, in order.
    pub sections: IndexMap<String, String>,
    pub tools: IndexMap<String, ToolSpec>,
}

impl Setup {
    /// What the system messages add up to.
    pub fn of<'a>(messages: impl IntoIterator<Item = &'a Message>) -> Self {
        let mut setup = Setup::default();
        for message in messages {
            if let Message::System(change) = message {
                setup.apply(change);
            }
        }
        setup
    }

    pub fn instructions(&self) -> String {
        let sections: Vec<&str> = self.sections.values().map(String::as_str).collect();
        sections.join("\n\n")
    }

    /// The message that turns this setup into `wanted`, or none when both are the same.
    pub fn change_to(&self, wanted: &Setup, timestamp: u64) -> Option<SystemMessage> {
        let new = |(name, text): (&String, &String)| {
            let changed = self.sections.get(name) != Some(text);
            changed.then(|| (name.clone(), Some(text.clone())))
        };
        let gone = self.sections.keys();
        let gone = gone.filter(|name| !wanted.sections.contains_key(*name));
        let change = SystemMessage {
            sections: gone
                .map(|name| (name.clone(), None))
                .chain(wanted.sections.iter().filter_map(new))
                .collect(),
            tools_added: wanted
                .tools
                .iter()
                .filter(|(name, tool)| self.tools.get(*name) != Some(tool))
                .map(|(_, tool)| tool.clone())
                .collect(),
            tools_removed: self
                .tools
                .keys()
                .filter(|name| !wanted.tools.contains_key(*name))
                .map(|name| ToolName { name: name.clone() })
                .collect(),
            timestamp,
        };
        let empty = change.sections.is_empty()
            && change.tools_added.is_empty()
            && change.tools_removed.is_empty();
        (!empty).then_some(change)
    }

    fn apply(&mut self, change: &SystemMessage) {
        for (name, text) in &change.sections {
            match text {
                Some(text) => self.sections.insert(name.clone(), text.clone()),
                None => self.sections.shift_remove(name),
            };
        }
        for tool in &change.tools_removed {
            self.tools.shift_remove(&tool.name);
        }
        for tool in &change.tools_added {
            self.tools.insert(tool.name.clone(), tool.clone());
        }
    }
}
