#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

WORKER_BUILD=0.9.0
tools="$PWD/target/tools-$WORKER_BUILD"
if [ ! -x "$tools/bin/worker-build" ]; then
  cargo install worker-build --version "$WORKER_BUILD" --locked --root "$tools"
fi

cd tests/durable-object
npm ci --ignore-scripts --no-audit --no-fund
PATH="$tools/bin:$PATH" worker-build --release
node run.mjs
