//! What the models can do comes from models.dev. Which of them a key can use comes from the
//! provider. Neither one gets to say where a request goes.

mod dev;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::anthropic::LONGEST_ANSWER;
use crate::{Model, Price};

/// The prefix of a stored model. OpenCode has two lists for the same key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Source {
    #[serde(rename = "openai")]
    OpenAi,
    Anthropic,
    #[serde(rename = "opencode")]
    OpenCode,
    #[serde(rename = "opencode-go")]
    OpenCodeGo,
}

impl Source {
    pub const ALL: [Self; 4] = [
        Self::OpenAi,
        Self::Anthropic,
        Self::OpenCodeGo,
        Self::OpenCode,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
            Self::OpenCode => "opencode",
            Self::OpenCodeGo => "opencode-go",
        }
    }

    /// Keep the starting models of `attnx run` even when a newer one comes out.
    fn first(self) -> &'static str {
        match self {
            Self::OpenAi => "gpt-6.1-terra",
            Self::Anthropic => "claude-opus-5-6",
            Self::OpenCode | Self::OpenCodeGo => "",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Api {
    Responses,
    Messages,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Facts {
    name: String,
    family: String,
    released: String,
    context: u64,
    input: Option<u64>,
    output: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    hidden: bool,
    expensive_above: Option<u64>,
    price: Price,
    pub efforts: Vec<String>,
    pub api: Api,
    pub system_updates: bool,
    pub tool_updates: bool,
    pub explicit_cache: bool,
}

impl Facts {
    pub fn max_tokens(&self) -> u64 {
        LONGEST_ANSWER.min(self.output)
    }

    pub fn compact_at(&self) -> u64 {
        // Leave the last tenth for the next turn, and in Messages at least what we request.
        let mut at = self.context - self.context.div_ceil(10);
        if self.api == Api::Messages {
            at = at.min(self.context.saturating_sub(self.max_tokens()));
        }
        [self.input, self.expensive_above]
            .into_iter()
            .flatten()
            .fold(at, u64::min)
    }

    fn usable(&self) -> bool {
        !self.name.is_empty() && self.compact_at() > 0 && self.output > 0
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Page {
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    facts: BTreeMap<String, Facts>,
    /// None until a provider has listed the models for a key.
    #[serde(skip_serializing_if = "Option::is_none")]
    ids: Option<BTreeSet<String>>,
}

impl Page {
    fn offers(&self, id: &str) -> bool {
        self.ids.as_ref().is_none_or(|ids| ids.contains(id))
            && self.facts.get(id).is_some_and(|facts| !facts.hidden)
    }

    fn check(&mut self) -> Result<(), String> {
        self.facts
            .retain(|id, facts| !id.is_empty() && facts.usable());
        if !self.facts.keys().any(|id| self.offers(id)) {
            return Err("no usable models".into());
        }
        Ok(())
    }

    /// `glm-5.3-fast` is a variant of `glm-5.3`. `claude-opus-5-6` is not one of `claude-opus-5`.
    fn variant(&self, id: &str) -> bool {
        id.match_indices('-').any(|(at, _)| {
            id[at + 1..].starts_with(|c: char| c.is_ascii_alphabetic()) && self.offers(&id[..at])
        })
    }
}

/// A snapshot for the lifetime of a chat. `scripts/catalog.sh` makes the copy in the release.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "BTreeMap<Source, Page>")]
pub struct Catalog(BTreeMap<Source, Page>);

impl TryFrom<BTreeMap<Source, Page>> for Catalog {
    type Error = String;

    fn try_from(mut pages: BTreeMap<Source, Page>) -> Result<Self, String> {
        for source in Source::ALL {
            pages
                .get_mut(&source)
                .ok_or("incomplete catalog")?
                .check()?;
        }
        Ok(Self(pages))
    }
}

impl Catalog {
    pub fn shipped() -> Self {
        serde_json::from_slice(include_bytes!("../catalog.json"))
            .expect("the shipped catalog is complete")
    }

    /// Build a release from fresh responses, without reading the previous release's format.
    pub fn from_dev(shards: BTreeMap<Source, Vec<u8>>) -> Result<Self, String> {
        let mut pages = BTreeMap::new();
        for (source, bytes) in shards {
            let facts = dev::facts(source, &bytes)?;
            pages.insert(
                source,
                Page {
                    facts,
                    etag: None,
                    ids: None,
                },
            );
        }
        Self::try_from(pages)
    }

    pub fn etag(&self, source: Source) -> Option<&str> {
        self.0[&source].etag.as_deref()
    }

    /// Replaces whole lists, never adding back a model that the provider removed. `None` keeps
    /// the facts after a 304, or the last list of ids when there is no key. Returns whether the
    /// models changed, not whether the etag did.
    pub fn replace(
        &mut self,
        source: Source,
        from_dev: Option<(Vec<u8>, Option<String>)>,
        ids: Option<BTreeSet<String>>,
    ) -> Result<bool, String> {
        let old = &self.0[&source];
        let (facts, etag) = match from_dev {
            Some((bytes, etag)) => (dev::facts(source, &bytes)?, etag),
            None => (old.facts.clone(), old.etag.clone()),
        };
        let ids = ids.or_else(|| old.ids.clone());
        let mut page = Page { facts, etag, ids };
        page.check()?;
        let changed = page.facts != old.facts || page.ids != old.ids;
        self.0.insert(source, page);
        Ok(changed)
    }

    pub(crate) fn facts(&self, source: Source, id: &str) -> Option<&Facts> {
        // The list is for new choices. A saved chat can still use a model no longer listed.
        self.0[&source].facts.get(id)
    }

    /// Newest non-variant of each family first, then the models behind “More models”.
    pub fn models(&self, source: Source) -> Vec<Model> {
        let page = &self.0[&source];
        let mut known: Vec<_> = page
            .facts
            .iter()
            .filter(|(id, _)| page.offers(id))
            .collect();
        known.sort_by_key(|(_, facts)| Reverse(&facts.released));
        let mut families = BTreeSet::new();
        let mut models: Vec<_> = known
            .into_iter()
            .map(|(id, facts)| Model {
                id: id.clone(),
                name: facts.name.clone(),
                context_window: facts.context,
                compact_at: facts.compact_at(),
                efforts: facts.efforts.clone(),
                price: Some(facts.price),
                more: page.variant(id) || !families.insert(&facts.family),
            })
            .collect();
        models.sort_by_key(|model| (model.id != source.first(), model.more));
        models
    }
}
