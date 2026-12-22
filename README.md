# attnx

attnx is a coding agent as a Rust library. A session survives a crash at any point: every step it
takes is one atomic commit, and a new process goes on from the last one.

The core does no I/O of its own. A host gives it storage, HTTP, files and a clock, so one core runs
in a native process, in a Cloudflare Durable Object and inside a mobile app.

attnx is experimental. The formats it stores can still change without a migration.

## Try it

`attnx run` gives an agent a task in the folder that you are in. It uses OpenAI's API with the key in
`OPENAI_API_KEY`.

```sh
cargo install --git https://github.com/SolenesInc/attnx attnx
attnx run "Find out why the tests fail, and fix it."
```

The answer goes to the standard output while the model writes it. Everything else goes to the error
output, starting with the file that keeps the session. Give that file to go on with the session, also
after a crash, Ctrl-C or `kill -9`:

```sh
attnx run --session FILE                       # goes on where it was cut off, or where it failed
attnx run --session FILE "Now add a test."     # sends another message
```

Only one process at a time can work on a session.

The agent works as you, without asking: it can change any file that you can change, and run any
command. `OPENAI_API_KEY` is not in the environment of a command, but a command that looks for it can
still find it.

## What works today

A session with one line of atomic commits over conversations, entries, submissions and versioned
documents. A conversation can fork at any entry. Commits that gather while storage is busy are
stored in one call.

Tasks that a crash cannot stop. A task goes on from the last step it committed. It can own other
tasks and wait for them, sleep, and take signals from outside. An abort ends the work below it first
and lets each task clean up.

An agent on top of that. Each model call and each tool call is a task, so a new process goes on with a
run that was cut off. It asks the model again, and never runs a command again by itself: the model
hears that the command was interrupted, and decides. A message can wait for the end of a run or join it
after the tools that run now. A host can listen to what happens, and gets numbers and names but no text
of a conversation.

| Crate | What it holds |
| --- | --- |
| `attnx-kernel` | The session, its tasks and their scheduler, its records, the storage contract, storage in memory, and storage in any SQLite that a host has |
| `attnx-models` | Messages, the interface to a provider, and OpenAI's Responses API |
| `attnx-telemetry` | The events that a host can listen to |
| `attnx-agent` | Runs, tool calls, the messages that wait, and the interface for tools |
| `attnx-tools` | The tools read, write, edit and bash, on the files and the shell that a host gives |
| `attnx` | Files, shell, HTTP and clock of a machine, and the program `attnx` |
| `attnx-sqlite` | The SQLite file for native hosts |
| `attnx-storage-tests` | The cases that every storage passes, which also run inside a Durable Object |

## Work on it

`scripts/gate.sh` runs every check. It needs [rustup](https://rustup.rs) and Node 22 or later, and
downloads the other tools that it uses. `scripts/live.sh` runs attnx on OpenAI's API and costs a few
cents.

## Credit

The architecture is that of [pi-durable](https://github.com/earendil-works/pi/tree/main/packages/durable)
by Earendil Works. [docs/pi-durable.md](docs/pi-durable.md) says what attnx keeps and what it leaves
out. attnx and pi-durable are both under the MIT license. See [THIRD_PARTY.md](THIRD_PARTY.md).
