#!/usr/bin/env bash
# Update the facts in the release through the same parser as a user's refresh. Write one model per
# line so that the changes show in git. This works even when the previous format no longer parses.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --locked -p attnx --example catalog
env -i "${CARGO_TARGET_DIR:-target}/debug/examples/catalog" | node --input-type=module -e '
import { readFileSync, writeFileSync } from "node:fs";
const pages = Object.entries(JSON.parse(readFileSync(0)));
const lines = pages.map(([source, { facts }]) => {
  const models = Object.entries(facts).map(([id, model]) => `    ${JSON.stringify(id)}: ${JSON.stringify(model)}`);
  return `  "${source}": {"facts":{\n${models.join(",\n")}\n  }}`;
});
writeFileSync("crates/attnx-models/catalog.json", `{\n${lines.join(",\n")}\n}\n`);
'
