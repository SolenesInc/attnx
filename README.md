# attnx

attnx is a coding agent as a Rust library. A session survives a crash at any point: every step it
takes is one atomic commit, and a new process goes on from the last one.

The core does no I/O of its own. A host gives it storage, HTTP, files and a clock, so one core runs
in a native process, in a Cloudflare Durable Object and inside a mobile app.

attnx is experimental. The formats it stores can still change without a migration.

## What works today

A session with one line of atomic commits over conversations, entries, submissions and versioned
documents. A conversation can fork at any entry. Commits that gather while storage is busy are
stored in one call.

Tasks that a crash cannot stop. A task goes on from the last step it committed. It can own other
tasks and wait for them, sleep, and take signals from outside. An abort ends the work below it first
and lets each task clean up.

| Crate | What it holds |
| --- | --- |
| `attnx-kernel` | The session, its tasks and their scheduler, its records, the storage contract, storage in memory, and storage in any SQLite that a host has |
| `attnx-sqlite` | The SQLite file for native hosts |
| `attnx-storage-tests` | The cases that every storage passes, which also run inside a Durable Object |

## Work on it

`scripts/gate.sh` runs every check. It needs [rustup](https://rustup.rs) and Node 22 or later, and
downloads the other tools that it uses.

## Credit

The architecture is that of [pi-durable](https://github.com/earendil-works/pi/tree/main/packages/durable)
by Earendil Works. [docs/pi-durable.md](docs/pi-durable.md) says what attnx keeps and what it leaves
out. attnx and pi-durable are both under the MIT license. See [THIRD_PARTY.md](THIRD_PARTY.md).
