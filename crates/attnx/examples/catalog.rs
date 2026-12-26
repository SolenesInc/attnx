//! The release catalog. Never take model IDs from a maintainer's account, nor use a cached page.

use std::collections::BTreeMap;

use attnx::Client;
use attnx_models::{Catalog, Source};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), String> {
    let client = Client::for_metadata()?;
    let mut shards = BTreeMap::new();
    for source in Source::ALL {
        let (bytes, _) = client
            .model_facts(source, None)
            .await?
            .expect("a fresh page");
        shards.insert(source, bytes);
    }
    let catalog = Catalog::from_dev(shards)?;
    println!("{}", serde_json::json!(catalog));
    Ok(())
}
