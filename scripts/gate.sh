#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
# As a program that uses only these two gets them: without the order of JSON keys.
cargo test -p attnx-kernel -p attnx-sqlite --locked
cargo build -p attnx-tools -p attnx-protocol -p attnx-codemode --target wasm32-unknown-unknown --locked
scripts/test-durable-object.sh
