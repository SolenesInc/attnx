# attnx

attnx is a coding agent as a Rust library. A session survives a crash at any point: every step it
takes is one atomic commit, and a new process goes on from the last one.

The core does no I/O of its own. A host gives it storage, HTTP, files and a clock, so one core runs
in a native process, in a Cloudflare Durable Object and inside a mobile app.

attnx is experimental, and the interfaces of the library can still change. A session that one release
stored goes on in each later one.

## Try it

`attnx run` gives an agent a task in the folder that you are in. Sign in with ChatGPT first, and OpenAI's
models answer on your ChatGPT plan:

```sh
cargo install --git https://github.com/SolenesInc/attnx attnx
attnx sign-in
attnx run "Find out why the tests fail, and fix it."
```

The [releases](https://github.com/SolenesInc/attnx/releases/latest) have the program for Linux and macOS
too. [Below](#sign-in-with-chatgpt) is more about the sign-in. Without a plan, OpenAI's models need an API key in
`OPENAI_API_KEY`. Claude needs one in `ANTHROPIC_API_KEY`. OpenCode uses `OPENCODE_API_KEY` for
both its Go plan and its balance.

The answer goes to the standard output while the model writes it. Everything else goes to the error
output, starting with the file that keeps the session. Give that file to go on with the session, also
after a crash, Ctrl-C or `kill -9`:

```sh
attnx run --session FILE                       # goes on where it was cut off, or where it failed
attnx run --session FILE "Now add a test."     # sends another message
```

A new session starts with the model that you name, as in `--model anthropic/claude-opus-5-6`.
Without one, it starts with OpenAI or Claude, never OpenCode. For OpenCode, name the plan too:

```sh
attnx run --model opencode-go/deepseek-v4.1-flash "Explain this project."  # Go
attnx run --model opencode/deepseek-v4.1-flash "Explain this project."     # balance
```

The same model can have a different price, context window or API on each plan. attnx never changes
plans for you. OpenCode itself can use the balance when Go reaches a limit if you allowed that in
OpenCode Console.

Only one process at a time can work on a session.

The agent works as you, without asking: it can change any file that you can change, and run any
command. The keys are not in the environment of a command, but a command that looks for them, or for the
sign-in, can still find them.

## List and refresh models

`attnx models` prints OpenAI and Anthropic models as JSON. It leaves out OpenCode even with a key,
for programs that cannot connect it. `attnx models --all` includes both OpenCode lists. Neither
command needs a key or the network. A model's `price`, when known, is in US dollars per million
input and output tokens. `more: false` marks the newest model of each family. Older models and
variants such as `glm-5.3-fast` have `more: true`.

`attnx refresh` asks [models.dev](https://models.dev) for each provider's model facts. It sends a
key only to the provider it belongs to, to list the model IDs that key can use. It takes keys only
from the environment, not from a ChatGPT sign-in. It sends no prompt. For example, when one list
fails, it can print:

```json
{"changed":true,"failed":{"anthropic":"anthropic answered 401"}}
```

The other lists still update. A failed list keeps its last good copy. Without a key, attnx keeps
that provider's last list of IDs, or offers all suitable models if the provider has never given a
list. Being listed does not guarantee access or credit. The catalog is shared on this machine in
`$XDG_CACHE_HOME/attnx/catalog.json` (by default `~/.cache/attnx/catalog.json`). Without a readable
copy from this version, attnx uses the one in the release. A new process picks up a refresh.
A saved chat keeps its model's compaction point and API while its facts are known, even after the
model leaves the list. The provider can still refuse the request.

OpenCode takes Responses or Messages, whichever the model speaks. For models that speak neither,
OpenCode translates Responses. A model without tool support, a beta or deprecated model, or a free
model restricted to OpenCode's own app does not appear. For an Anthropic key the model must also
accept an effort and changes to the instructions during a conversation.

## Sign in with ChatGPT

`attnx sign-in` opens your browser, where you let attnx use your ChatGPT plan. When the browser is on
another machine, it ends on a page that does not load. Paste the address of that page into the terminal.
`attnx models` then lists the models of your account. If the sign-in could not read that list,
attnx offers the four GPT models it knew in 0.1.6, not the models of an API key.

- While you are signed in, OpenAI's models answer only on the plan. attnx does not use `OPENAI_API_KEY`,
  also when the plan has nothing left or the sign-in has ended.
- [ChatGPT's settings](https://chatgpt.com/settings/usage) show what is left. There you can also limit
  how much of the plan attnx takes.
- The effort `persistent` has GPT-6.3 Astra work on a task for as long as it finds something to improve or
  to check, which can take hours and a large part of the plan.
- The sign-in is in `~/.config/attnx/chatgpt.json`, which only you can read. Every attnx of yours on the
  machine shares it, and renews it. Do not copy it: a copy stops working when either one is renewed.
- `attnx sign-out` removes it, and ends it at OpenAI. The next sign-in can be with another account, and is a
  new app in ChatGPT's settings, without the limits of the one before. `attnx account` says who is signed in.

## Tell it how you work

The agent hears what you and your project tell every agent, and hears of a change before the next model
call:

| What | Of you | Of the project, in each folder from the one with `.git` down to yours |
| --- | --- | --- |
| [Instructions](https://agents.md) | `~/.agents/AGENTS.md`, or else `~/.claude/CLAUDE.md` | `AGENTS.md`, or else `CLAUDE.md` |
| [Skills](https://agentskills.io) | `~/.agents/skills/NAME/SKILL.md` | `.agents/skills/NAME/SKILL.md` |

Of a skill, it hears the name and the description, and reads the rest when it needs the skill. It uses one
with `disable-model-invocation: true` only when you name it, as in `/NAME`. Of two skills with one name,
the one closest to your folder counts.

## Give it MCP servers

`ATTNX_MCP_SERVERS` names the [MCP](https://modelcontextprotocol.io) servers that the agent can use, in
the form that other agents call `mcpServers`:

```sh
export ATTNX_MCP_SERVERS='{
  "notes": {"url": "https://notes.example/mcp", "headers": {"Authorization": "Bearer KEY"}},
  "clock": {"command": "clock-server", "args": ["--stdio"], "env": {"ZONE": "CET"}}
}'
```

The model knows the tool `find` of the first one as `mcp__notes__find`. attnx waits up to 30 seconds
for the servers, says which of them do not work, and goes on without those. Neither a server nor a
command gets to see this variable or the keys of the models. Adding `"attn": true` to a server entry
marks attn's own MCP server so attnx attaches per-call `_meta["attn/actor"]` (`root`, `conversation`,
`session`, and optional `anchor`) for `main` and bound subagents; unrelated servers never receive it.

## Use it from another program

`attnx serve --stdio --session FILE` speaks protocol 2 for a program that starts it. Each command and
each message is one line of JSON. The program sends:

```json
{"type": "open", "protocol": 2, "mainActor": {"session": "s-main", "anchor": "t-main"}, "setup": {"cwd": "/work", "model": {"provider": "openai", "model": "gpt-6-luna"}, "freeTools": ["read"]}}
{"type": "work", "root": 1, "subject": {"main": true}, "request": "1", "op": "submit", "content": [{"type": "text", "text": "How many files are here?"}]}
{"type": "work", "root": 1, "subject": {"main": true}, "request": "2", "op": "decide", "call": "6/call0", "task": 7, "decision": "allow"}
```

and gets, among others:

```json
{"type": "opened", "protocol": 2, "conversation": 1, "models": [{"provider": "openai", "id": "gpt-6-luna", "name": "GPT-6 Luna", "contextWindow": 1050000, "compactAt": 272000, "efforts": ["none", "low", "medium", "high", "xhigh", "max"], "price": {"input": 0.1, "output": 0.5}, "more": false}]}
{"type": "family", "root": 1, "revision": 1, "full": true, "changed": [{"subject": {"main": true}, "session": "s-main", "owner": 1, "title": "main", "phase": "idle", "archived": false, "model": "openai/gpt-6-luna"}]}
{"type": "receipt", "root": 1, "subject": {"main": true}, "request": "1", "accepted": true}
{"type": "stream", "root": 1, "subject": {"main": true}, "frame": {"type": "item", "id": "5", "item": {"kind": "user", "request": "1", "text": "How many files are here?", "images": 0}}}
{"type": "stream", "root": 1, "subject": {"main": true}, "frame": {"type": "item", "id": "6/call0", "item": {"kind": "call", "tool": "bash", "arguments": {"command": "ls | wc -l"}, "status": "asking", "text": "", "images": 0}}}
{"type": "stream", "root": 1, "subject": {"main": true}, "frame": {"type": "item", "id": "6/call0", "item": {"kind": "call", "tool": "bash", "arguments": {"command": "ls | wc -l"}, "status": "done", "end": "done", "text": "3\n", "images": 0, "details": {"exitCode": 0}}}}
{"type": "stream", "root": 1, "subject": {"main": true}, "frame": {"type": "position", "after": 12}}
{"type": "stream", "root": 1, "subject": {"main": true}, "frame": {"type": "item", "id": "13.0", "item": {"kind": "text", "text": "There are"}}}
{"type": "stream", "root": 1, "subject": {"main": true}, "frame": {"type": "text", "id": "13.0", "at": 9, "text": " 3 files."}}}
```

Every command (`bind` or `work`) and every stream frame is explicitly addressed to a `root`
conversation and a `subject`: `{"main": true}`, `{"agent": id}`, or `{"program": id}`. `family`
gives a consistent snapshot (`full: true`) and incremental deltas (`full: false`) of live work items,
their `phase`, `run`, `holds` (`call` and `task`), and `bindRequest` for subagents awaiting `bind`.
Each mutating `work` command commits its effect and its `receipt` atomically, so replaying the same
`(root, subject, request)` after a disconnect returns the cached receipt without re-running the
effect, while reusing a `request` with a different operation is rejected.

A tool that is not in `freeTools` waits for `decide` addressed to the exact owning `subject`, `call`,
and `task`. Movable code-mode programs stream their own nested calls on `{"program": id}` with an
independent `position` cursor, without leaking into the parent conversation stream. Subagents spawn
with deferred identity binding (`phase: "binding"`) and wait for `bind` (with a `session` and
optional `anchor`, or a `refusal`) before running. Under `attnx serve`, bash sets or clears
`ATTN_TERMINAL_ID` per call from the calling actor's `anchor` and strips `ATTN_SESSION_ID`.

After a crash or clean close, the program starts attnx again, opens the root conversation with `after`
and any non-main cursors in `resumeWork`, and resends any command whose receipt it missed. `open`
preflights `protocol`, `conversation`, `after`, and every cursor in `resumeWork` before mutating the
session, stopping other roots, or driving tasks; when a conversation or cursor is missing, attnx
sends `lost` and `refused` and ends without modifying storage.

A program can let a person go back to an earlier message and go on from there. It starts attnx again on
the same file, and opens the session with `fork` at the last `position` that came before that message:

```json
{"type": "open", "protocol": 2, "conversation": 1, "after": 12, "fork": true, "setup": {"cwd": "/work", "model": {"provider": "openai", "model": "gpt-6-luna"}, "freeTools": ["read"]}}
```

No position comes before the first message of a session. To go back to that one, start a new session.

A fork starts a new conversation in the file. The model knows what came before the position and nothing of
what came after it, and the provider's cache still has the part that stays. `opened` gives the
`conversation` that is open now. The program stores it, and names it each time it opens the session. The
earlier conversation stays whole, so the program can go back to it by naming that one, without `fork`. Only
one root conversation family works at a time: opening one stops the work of the others, also their commands in the
background. The model hears in each conversation which of its commands no longer run.

`askBeside` (a `work` op with `question` on `main` or a bound `agent`) asks the model something that stays out of the conversation.
The model knows everything up to there, but no tool runs, and attnx stores neither the question nor the
answer. The stream frame `beside` has the same `request` and a `status`: `answered` with the `text`, or `failed`
with `why`. Its `usage` has the tokens of every model call for it, which no run or `usageRecord` counts.

Durable model call attempts (generations, retries, compactions, and ahead summaries) commit a
`usageRecord` stream frame keyed by its committed entry `id`, so clients can deduplicate attempt
costs across reconnects without relying on ephemeral `modelCalled` telemetry events.

`opened.models` includes both OpenCode lists after the others only when `OPENCODE_API_KEY` is set.
Both `usageRecord` frames (under `billing`) and `modelCalled` events (at top level) give the `payer`: `plan` for ChatGPT, `key` for a direct API key, or `go`,
`go-plus`, `balance`, `byok` or `free` as reported by OpenCode. An unknown payer is `other`.
`listCost` is the list price of this call and `cost` the charge, both in US dollars. OpenCode can
estimate `cost` for `byok`. A zero charge on Go is `0`. An unknown amount is absent.

On an `end` item, a refused key still gives `end: "signedOut"`, and a model error `end: "modelError"`.
Look for `failure.kind` to tell `keyRefused`, `limit`, `noCredit`, `notOffered` and `unavailable` apart.
A limit can have `failure.resetsAt`, in milliseconds since 1970. `unavailable` says that the provider could
not be reached or gave no whole answer, so the same message can work later. `detail` includes the
provider's words. A later attnx can send other kinds, and an error can have none.

When a conversation takes up more than the `compactAt` tokens of its model, a summary takes the place of
its older part before the model is asked again. The program can ask for that earlier with `compact`, which
has a `request` as a message has. The list then has an item of the kind `compaction`, and keeps all that
came before it. attnx writes the summary beside the run, some time before the conversation needs it, and
nothing shows that. The `usage` of an `end` item leaves out a summary that ended after the run, while its
durable `usageRecord` frame and `modelCalled` event arrive all the same.

A call of `bash` with `background` is done at once, and its command goes on. The stream frame `background` has
the IDs of the calls that do so, and comes whenever they change. When the command ends, the model hears
of it: the list gets an item of the kind `background`, and a run starts if none goes on. `stop` does not
stop background commands; `previewStop` and `stopGroup` preview and stop movable programs and confirmed
child agent turns atomically (with `scope: "family"` also stopping background commands), returning any
withdrawn queued user and compact submissions per conversation. Background work ends when attnx does,
so the program keeps attnx for as long as there is any.
[wire.rs](crates/attnx-protocol/src/wire.rs) has every command and message.

## What works today

A session with one line of atomic commits over conversations, entries, submissions and versioned
documents. A conversation can fork at any entry. Commits that come at the same time, or while storage
is busy, are stored in one call.

Tasks that a crash cannot stop. A task goes on from the last step it committed. It can own other
tasks and wait for them, sleep, and take signals from outside. An abort ends the work below it first
and lets each task clean up.

An agent on top of that. Each model call and each tool call is a task, so a new process goes on with a
run that was cut off. It asks the model again, and never runs a command again by itself: the model
hears that the command was interrupted, and decides. A tool can wait until a person allows it. A
message can wait for the end of a run or join it after the tools that run now. Under `attnx serve`, a
command can run in the background while the conversation goes on, and the model gets a message when it
ends. A host can listen to what happens, and gets numbers and names but no text of a conversation.

Code mode, for work that takes many calls. The model writes a program in JavaScript or TypeScript, and
`codemode` runs it. The program calls the other tools, and the model gets only what it returns or logs.
It has no files, network or timers of its own. After a crash it goes on where it was: it runs again
from its start, gets the results that it had, at the same times and with the same random numbers, and no
call runs twice. Limits on steps, time and memory stop a program that never ends.

| Crate | What it holds |
| --- | --- |
| `attnx-kernel` | The session, its tasks and their scheduler, its records, the storage contract, storage in memory, and storage in any SQLite that a host has |
| `attnx-models` | The catalog and messages, the provider interface, OpenAI Responses, Sign in with ChatGPT, Anthropic Messages and OpenCode |
| `attnx-telemetry` | The events that a host can listen to |
| `attnx-agent` | Runs, tool calls, the messages that wait, and the interface for tools |
| `attnx-tools` | The tools read, write, edit, bash and stop, on the files and the shell that a host gives |
| `attnx-codemode` | The tool codemode, which runs programs that call the other tools |
| `attnx-protocol` | The commands and messages of `attnx serve`, for any connection that carries lines |
| `attnx` | Files, shell, HTTP, clock, sign-in and MCP servers of a machine, and the program `attnx` |
| `attnx-sqlite` | The SQLite file for native hosts |
| `attnx-storage-tests` | The cases that every storage passes, which also run inside a Durable Object |

## Work on it

`scripts/gate.sh` runs every check. It needs [rustup](https://rustup.rs) and Node 22 or later, and
downloads the other tools that it uses. `scripts/catalog.sh` updates the shipped catalog from
models.dev without any keys. `scripts/live.sh` runs attnx on a real model and costs a few
cents.

## Credit

The architecture is that of [pi-durable](https://github.com/earendil-works/pi/tree/main/packages/durable)
by Earendil Works. [docs/pi-durable.md](docs/pi-durable.md) says what attnx keeps and what it leaves
out. attnx and pi-durable are both under the MIT license. See [THIRD_PARTY.md](THIRD_PARTY.md).
