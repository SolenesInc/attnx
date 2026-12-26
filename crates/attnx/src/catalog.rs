//! The catalog on this machine. Only `refresh` needs the network.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fs;
use std::io::Write;
use std::path::PathBuf;

use attnx::Client;
use attnx_models::{Anthropic, Catalog, Http, HttpRequest, OpenCode, Source};
use futures::TryStreamExt;
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

use crate::host::{Keys, base};

#[derive(Serialize, Deserialize)]
struct Cache {
    version: String,
    catalog: Catalog,
}

fn path() -> Result<PathBuf, Box<dyn Error>> {
    let cache = std::env::var_os("XDG_CACHE_HOME").map(PathBuf::from);
    let cache = cache.filter(|folder| folder.is_absolute());
    let cache = cache.or_else(|| std::env::home_dir().map(|home| home.join(".cache")));
    Ok(cache
        .ok_or("there is no home folder for the catalog")?
        .join("attnx/catalog.json"))
}

pub fn load() -> Catalog {
    let read = || {
        let bytes = fs::read(path().ok()?).ok()?;
        let cache: Cache = serde_json::from_slice(&bytes).ok()?;
        // A new release may interpret the same models.dev response differently.
        (cache.version == env!("CARGO_PKG_VERSION")).then_some(cache.catalog)
    };
    read().unwrap_or_else(Catalog::shipped)
}

#[derive(Default, Serialize)]
pub struct Refresh {
    changed: bool,
    failed: BTreeMap<Source, String>,
}

/// Fetch all four lists independently. A failed provider keeps its last complete page.
pub async fn refresh() -> Result<Refresh, Box<dyn Error>> {
    let mut catalog = load();
    let keys = Keys::from_env();
    let client = Client::for_metadata()?;
    let fetch = async |source| {
        let facts = client.model_facts(source, catalog.etag(source));
        let ids = async {
            match keys.key(source) {
                Some(key) => ids(&client, source, key).await.map(Some),
                None => Ok(None),
            }
        };
        futures::try_join!(facts, ids)
    };
    let pages = join_all(Source::ALL.map(fetch)).await;
    let mut result = Refresh::default();
    for (source, page) in Source::ALL.into_iter().zip(pages) {
        let replace = page.and_then(|(facts, ids)| catalog.replace(source, facts, ids));
        match replace {
            Ok(changed) => result.changed |= changed,
            Err(why) => {
                result.failed.insert(source, why);
            }
        }
    }
    if result.failed.len() < Source::ALL.len() {
        let path = path()?;
        let folder = path.parent().expect("the catalog has a folder");
        fs::create_dir_all(folder)?;
        let mut file = NamedTempFile::new_in(folder)?;
        let cache = Cache {
            version: env!("CARGO_PKG_VERSION").into(),
            catalog,
        };
        file.write_all(&serde_json::to_vec(&cache)?)?;
        file.as_file().sync_all()?;
        file.persist(path)?;
    }
    Ok(result)
}

/// Providers can give more facts (or none at all). Only their ids count.
async fn ids(client: &Client, source: Source, key: &str) -> Result<BTreeSet<String>, String> {
    #[derive(Deserialize)]
    struct List {
        data: Vec<serde_json::Value>,
        #[serde(default)]
        has_more: bool,
        last_id: Option<String>,
    }

    let base = base(source)?;
    let url = match source {
        Source::OpenAi => format!("{base}/models"),
        _ => format!("{base}/v1/models"),
    };
    let mut url = reqwest::Url::parse(&url).map_err(|error| error.to_string())?;
    let headers = match source {
        Source::Anthropic => vec![
            ("x-api-key", key.to_owned()),
            ("anthropic-version", Anthropic::VERSION.into()),
        ],
        Source::OpenAi => vec![("authorization", format!("Bearer {key}"))],
        Source::OpenCode | Source::OpenCodeGo => vec![
            ("authorization", format!("Bearer {key}")),
            ("user-agent", OpenCode::USER_AGENT.into()),
        ],
    };
    let mut ids = BTreeSet::new();
    loop {
        let request = HttpRequest {
            url: url.to_string(),
            headers: headers.clone(),
            body: None,
        };
        let response = client.send(request).await?;
        if response.status != 200 {
            return Err(format!("{} answered {}", source.name(), response.status));
        }
        let bytes = response.body.try_concat().await?;
        let list: List = serde_json::from_slice(&bytes).map_err(|_| "invalid model list")?;
        let before = ids.len();
        let page = list.data.iter().filter_map(|model| model["id"].as_str());
        ids.extend(page.filter(|id| !id.is_empty()).map(str::to_owned));
        if ids.len() == before {
            return Err("no new model ids".into());
        }
        if !list.has_more {
            return Ok(ids);
        }
        // Anthropic pages its list. Never publish only the first page.
        if source != Source::Anthropic {
            return Err("incomplete model list".into());
        }
        let last = list.last_id.ok_or("missing last_id")?;
        url.query_pairs_mut().clear().append_pair("after_id", &last);
    }
}
