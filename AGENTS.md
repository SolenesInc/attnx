# attnx

A durable coding agent as a Rust library. Read [README.md](README.md) first, and
[docs/pi-durable.md](docs/pi-durable.md) before you change how a session behaves.

## Rules

- The core does no I/O. It is every crate except `attnx`, `attnx-sqlite` and the tests. It reaches
  the world only through traits that the host implements, and it builds for
  `wasm32-unknown-unknown`. Never call the system clock, threads, files or the network from it. The
  engine of code mode does two of these itself, outside of wasm: it measures how long a program
  computes, and it compiles deeply nested code on a thread that it waits for.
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
