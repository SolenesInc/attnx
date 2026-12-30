# attnx

A durable coding agent as a Rust library. Read [README.md](README.md) first, and
[docs/pi-durable.md](docs/pi-durable.md) before you change how a session behaves.

## Rules

- The core does no I/O. It is every crate except `attnx`, `attnx-sqlite` and the tests. It reaches
  the world only through traits that the host implements, and it builds for
  `wasm32-unknown-unknown`. Never call the system clock, threads, files or the network from it.
  Outside of wasm, code mode is the sole exception: `attnx-codemode` runs each program's
  PsychoScript stretches on a dedicated worker thread so long scripts never stall sibling chats on
  the session thread, and PsychoScript itself measures how long a program computes and compiles
  deeply nested code on a thread that it waits for.
- Sessions run on one thread. Use `Rc` and local futures, not `Arc` and `Send`.
- A caller hears that a commit is stored only after it is durable.
- A Durable Object has no savepoints and no SQL transaction statements. Check a batch before you
  write any of it.
- Every storage passes the cases in `attnx-storage-tests`. A new promise of storage starts as a case
  there.
- A tool call that may have run never runs again by itself. Say `can_repeat` only for a tool that
  changes nothing, or that changes things only through the calls that it makes itself. No other tool
  can make calls.
- No telemetry event has a place for text of a conversation: only numbers, closed lists, and names that
  the host chose.
- Never run attnx on a real provider account without the owner's yes. `scripts/live.sh` is for that.
- When attnx should differ from pi-durable, write the difference and its reason in
  `docs/pi-durable.md` in the same landing.
- Test through the public API. Use a unit test only for logic with many cases, as a table.

## Landing

This repository lands changes straight on `main` with [land](https://github.com/SolenesInc/land).
Never open a pull request, and never push to `main` directly. Run `land guide` before you land.
`scripts/gate.sh` is the gate, and CI runs it again on Linux and macOS.

## Releases

> **Release hold: do not raise `version` in `Cargo.toml` or cut a release yet.** `main` speaks
> protocol 2 (`VERSION = 2` in `crates/attnx-protocol/src/wire.rs`). Keep releases held until
> `attn` supports protocol 2, and remove this notice when you lift the hold.

Raise `version` in `Cargo.toml` in a landing. When the gate has passed in CI, a version that has no
release yet gets one, with programs for Linux and macOS on x86-64 and arm64.

[attn](https://github.com/victorarias/attn) reads `attnx.json` of the latest release and moves to it by
itself, so a release soon runs in people's chats. It has to go on with the sessions of every release
before it: change what is stored only with a migration, and keep each file in
`crates/attnx/tests/sessions`. attn passes over a release whose protocol it does not
speak. Raise `VERSION` in `crates/attnx-protocol/src/wire.rs` with a change that the attn of today
would misread. To take a release back, mark it as a pre-release: attn then returns to the one before.
