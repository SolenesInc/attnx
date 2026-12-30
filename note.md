# Protocol 2: target-addressed work streams, deferred binding, durable usage, and migrations

Implements protocol 2 (`VERSION = 2` in `crates/attnx-protocol/src/wire.rs`, no v1 fallback), target-addressed `Work`/`Receipt` commands, `Family` snapshots/deltas, deferred subagent binding, independent conversation and program streams (`Subject::{Main, Agent, Program}`), durable per-attempt usage (`Note::Usage` / `Frame::UsageRecord`), per-call actor metadata for attn MCP and bash, ordered forward-only SQLite migrations, and `StopResult.withdrawn` per conversation.

## Key changes
- **Protocol 2 wire & server (`crates/attnx-protocol`):** `Open` preflights root, `after`, and every `resumeWork` cursor (with optional `Cursor.after`) before mutating; `Family` diffs with O(1) scoped per-conversation refreshes and zero rebuilds on pure streaming text deltas; `Bind`/`Bound`; `Work`/`Receipt` with per-receipt durability (`ReceiptDoc`); `ProgramStart` discovery scoped to `entry.conversation_id == self.chat.id()` and `attached_programs` tracking so finished programs never replay; scoped `Skills` per conversation.
- **Durable usage & receipts (`crates/attnx-agent`, `crates/attnx-telemetry`):** Atomic `Note::Usage` for generation, retries, partial-aborted (`ModelCallEnd::Aborted` with measured duration), compaction, and ahead summaries; `StopGroup` validates all `expected` targets and returns withdrawn request IDs per conversation; shared `stop_conversation_in_tx`.
- **SQLite migrations (`crates/attnx-kernel`):** Ordered forward-only `schema_migrations` table, read-only newer-schema refusal without mutating, atomic rollback, v1->v2 upgrade tested against `0.1.0.db`.
- **Host wiring (`crates/attnx`):** `attnx serve` enables `AgentBinding::Deferred`, movable programs, `Bash::with_actor_env()` (strips `ATTN_SESSION_ID`, sets/strips `ATTN_TERMINAL_ID` per call), and `"attn": true` in `ATTNX_MCP_SERVERS` attaching `_meta["attn/actor"]` only to attn's MCP server.
- **Release hold (`AGENTS.md`, `Cargo.toml`):** `Cargo.toml` version remains `0.1.13` with a release hold notice in `AGENTS.md` until `attn` speaks protocol 2.

## Verification & review
- `scripts/gate.sh` (fmt, clippy `-D warnings`, full workspace tests, `attnx-kernel`/`attnx-sqlite`, `wasm32-unknown-unknown` build, and `scripts/test-durable-object.sh`).
- 3 independent adversarial reviews (concurrency/migrations, wire/actor isolation, contract hygiene), Copywriter prose pass (`9171526`), and Orchestrator review passes (R1–R5b).
