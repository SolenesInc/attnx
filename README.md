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

The model knows the tool `find` of the first one as `mcp__notes__find`. Under `attnx run`, attnx waits
up to 30 seconds for the servers, says which of them do not work, and goes on without those. Under
`attnx serve`, MCP servers connect asynchronously after the database and socket are open, are keyed by
name on live `updateConfig` diffs, and refresh their tools and instructions on reconnect. Neither a
server nor a command gets to see this variable or the keys of the models. Add `"attn": true` to attn's
own MCP server entry so attnx sends `_meta["attn/actor"]` (`root`, `conversation`, `session`, and
optional `anchor`) on each tool call from conversations with a stored actor (`create.actor`,
`follow.actor`, or a bound agent). Servers without `"attn": true` never receive it.

To restrict specific tools of an MCP server to selected conversations, list them in the server's entry
by the server's own tool names, such as `"withheld": ["say"]`. A conversation gets a withheld tool
only when its `setup` lists the full tool name, such as `"extraTools": ["mcp__notes__say"]`.

- For all other conversations, a withheld tool is absent from the model's tool list and from code
  mode, and calls to it fail as unknown tools. A new `attnx run` conversation starts with no
  `extraTools`.
- An agent does not inherit `extraTools` from the conversation that started it, and an agent with a
  `tools` list gets only what that list holds.
- `extraTools` does not replace `freeTools`: a call still waits for a decision unless `freeTools`
  allows it.
- Every conversation still gets the server's instructions, so do not describe a withheld tool there.
- If `withheld` names a tool that the server does not offer, attnx reports a `problem`.

## Use it from another program

`attnx serve --socket SOCKET --session FILE` serves every chat of a profile over one Unix domain socket
(mode `0600`), opening the database and acquiring `<FILE>.lock` before replacing any stale socket.
`attnx serve --stdio --session FILE` is a thin single-connection adapter speaking the same protocol 2.
Both start even with no provider keys configured; `SIGTERM` and `SIGINT` close the session cleanly,
stop MCP child processes, remove the socket file, and keep `<FILE>.lock`. Distinct exit codes report a
corrupt database (`10`), a newer schema version (`11`, without modifying the file), or a runtime
storage failure (`12`).

Each command and each message is one line of JSON. The program sends:

```json
{"type": "hello", "protocol": 2}
{"type": "subscribeProfile"}
{"type": "create", "request": "c1", "actor": {"session": "s-main", "anchor": "t-main"}, "setup": {"cwd": "/work", "model": {"provider": "openai", "model": "gpt-6-luna"}, "freeTools": ["read"]}}
{"type": "follow", "conversation": 2}
{"type": "work", "subject": {"conversation": 2}, "request": "1", "op": "submit", "content": [{"type": "text", "text": "How many files are here?"}]}
{"type": "work", "subject": {"conversation": 2}, "request": "2", "op": "decide", "call": "6/call0", "task": 7, "decision": "allow"}
```

and gets, among others:

```json
{"type": "ready", "protocol": 2, "models": [{"provider": "openai", "id": "gpt-6-luna", "name": "GPT-6 Luna", "contextWindow": 1050000, "compactAt": 272000, "efforts": ["none", "low", "medium", "high", "xhigh", "max"], "price": {"input": 0.1, "output": 0.5}, "more": false}]}
{"type": "registry", "revision": 1, "full": true, "changed": [{"subject": {"conversation": 2}, "root": 2, "session": "s-main", "owner": 2, "title": "main", "phase": "idle", "archived": false, "model": "openai/gpt-6-luna"}]}
{"type": "created", "request": "c1", "conversation": 2}
{"type": "receipt", "subject": {"conversation": 2}, "request": "1", "accepted": true}
{"type": "stream", "subject": {"conversation": 2}, "frame": {"type": "item", "id": "5", "item": {"kind": "user", "request": "1", "text": "How many files are here?", "images": 0}}}
{"type": "stream", "subject": {"conversation": 2}, "frame": {"type": "item", "id": "6/call0", "item": {"kind": "call", "tool": "bash", "arguments": {"command": "ls | wc -l"}, "status": "asking", "text": "", "images": 0}}}
{"type": "stream", "subject": {"conversation": 2}, "frame": {"type": "item", "id": "6/call0", "item": {"kind": "call", "tool": "bash", "arguments": {"command": "ls | wc -l"}, "status": "done", "end": "done", "text": "3\n", "images": 0, "details": {"exitCode": 0}}}}
{"type": "stream", "subject": {"conversation": 2}, "frame": {"type": "position", "after": 12}}
{"type": "stream", "subject": {"conversation": 2}, "frame": {"type": "item", "id": "13.0", "item": {"kind": "text", "text": "There are"}}}
{"type": "stream", "subject": {"conversation": 2}, "frame": {"type": "text", "id": "13.0", "at": 9, "text": " 3 files."}}}
```

Every `work` command and every `stream` frame names a uniform `subject`: `{"conversation": id}` (for
both roots and spawned agents) or `{"program": id}`. `hello` answers with `ready` (reporting the
negotiated `protocol` and current `models`). `subscribeProfile` sends a full `registry` snapshot
(`full: true`, `revision: 1`) of every live or registered conversation and program across the profile —
including `root`, `phase`, `run`, active `holds` (`call` and `task`), `bindRequest`, and each
conversation's durable `lastEntry` — followed by incremental `registry` deltas (`full: false`) as
durable state changes.
If a conversation's state cannot be read, attnx reports it in `unreadable` as
`{"subject": ..., "why": "..."}` instead of `changed`. It stays unreadable until a later `registry`
message lists it in `changed` or `removed`, and every full snapshot includes all unreadable
conversations.

### Reopen, follow, and recover from a loss

Each subject emits `position` frames (`after`) as entries commit. Store each conversation ID from
`created` (or `registry`), each program ID from `registry` until its stream ends and it is removed, and
the latest `after` cursor for each subject you track. After a reconnect or crash, send `hello`,
`subscribeProfile`, and `follow` (`conversation`, optional `after`, optional `setup`, optional `actor`)
or `followProgram` (`program`, optional `after`) for the subjects you want to stream. Send `leave` to
stop streaming a subject without stopping its work. Omitting `actor` on `follow` preserves the
conversation's stored actor identity.

`follow` and `followProgram` validate the target and `after` cursor before mutating the session. If the
file does not contain that conversation, program, or position (for example, the file was replaced or
belongs to another profile), attnx sends `lost` (naming the missing `conversation`, `after`, and
`subject`) followed by `followEnded`. Do not treat that file as the old session: open the right file, or
follow without the missing cursor if you intend to replay what this file holds from its start.

`{"type": "followEnded", "subject": ..., "why": "..."}` means this connection is not following the
subject, because `follow` or `followProgram` failed or because the stream could not continue. A failed
`follow` or `followProgram` also ends any earlier follow of the same subject on this connection. The
subject's work continues, and you can follow it again. attnx does not send `followEnded` after `leave`
or when a program's stream is complete.

When a streamed answer is cut off before committing and the retried generation ends without committing
an answer, attnx emits `{"type": "answer", "answer": <generation>, "texts": 0}` before the `end` item
so reconnecting clients clear any unstored partial text.

### Receipts and retries

`create` is idempotent by its `request` ID, and every mutating `work` command (`submit`, `withdraw`,
`configure`, `compact`, `continue`, `decide`, `stop`, `move`, `archive`, `restore`, and `stopGroup`)
commits its effect and its `receipt` in one atomic transaction keyed by `(root, subject, request)`. If
the connection drops before a `created` or `receipt` arrives, reconnect and resend the exact same
command with the same `request`. If the command already committed, attnx returns the stored result
without repeating the effect (and re-emits `submission` state for `submit`, `compact`, and `withdraw`).
Never reuse a `request` ID for a different operation on the same `(root, subject)`: attnx rejects the
conflict without changing the stored receipt.

### Bind agents

Under `attnx serve`, newly spawned agents start with deferred identity binding. They appear in
`registry` with `phase: "binding"` and a `bindRequest` token, and wait before running. Reply with
`bind`, passing either a non-empty `session` (with optional `anchor`) or a non-empty `refusal`,
never both:

```json
{"type": "bind", "conversation": 9, "request": "<bindRequest>", "session": "s-sub", "anchor": "t-sub"}
```

An accepted `bind` replies with `bound` (replaying the exact same `bind` after a disconnect is
idempotent and also replies with `bound`). An invalid or conflicting `bind` replies with a rejected
`receipt`. Under `attnx serve`, each `bash` call strips inherited `ATTN_SESSION_ID` and sets
`ATTN_TERMINAL_ID` to the calling actor's `anchor` (or strips `ATTN_TERMINAL_ID` when the actor has
no `anchor`).

### Decide tool calls and move programs

Any tool not listed in `freeTools` (unless `freeTools` contains `"*"`) pauses in `status: "asking"`.
`registry` lists active approvals on each item's `holds` array as `{"call": "...", "task": ...}`,
where `call` matches the item ID in `stream`. Send `work` with `op: "decide"`, addressed to the
exact owning `subject`, with `call`, `task`, and either `"decision": "allow"` or
`"decision": "refuse", "words": "..."`. Addressing the wrong subject or an already-decided call is
rejected without changing other holds.

Code-mode programs stream their nested calls on `{"program": id}` with their own `position` cursor,
separate from the parent conversation stream. Send `op: "move"` on `{"program": id}` to move a
foreground program into the background. Its nested calls and approval holds stay live on
`{"program": id}` even after the parent turn ends or stops.

### Stop work, archive, live config, pruning, and health checks

- Single target: send `op: "stop"` on `{"conversation": id}` to stop that conversation's active
  turn and foreground programs and withdraw its queued messages (`receipt.value.withdrawn` lists the
  withdrawn request IDs). Background commands and background programs keep running. Send
  `op: "stop"` on `{"program": id}` to stop only that program and its nested calls (never
  agents). Pass optional `expectedRun` (the item's `run` from `registry`) so a stale stop is
  rejected instead of stopping a newer turn.
- Multiple targets or whole family: send `op: "previewStop"` first (`scope: "turn"` by default, or
  `scope: "family"` on a root conversation only). Its `receipt.value` lists the live `programs` and
  child `agents` (each with its `operation` and any `otherSenders` sharing an active turn). Then send
  `op: "stopGroup"` with `scope`, `expected` (`[{"subject": ..., "run": ...}]` checked atomically
  before mutating), and `selected` (confirmed `{"conversation": ..., "operation": ...,
  "allowShared": ...}` items from the preview). `scope: "family"` stops background commands and
  background programs too. `stopGroup` never archives agents. Its `receipt.value` reports
  `stoppedPrimary`, `stoppedAgents`, `skipped`, and any `withdrawn` request IDs per conversation.
- Archiving: `archive` and `restore` are symmetric across roots and spawned agents. Send `op: "archive"`
  on `{"conversation": id}` to stop that conversation's active turn and foreground programs and withdraw
  its queued work while leaving siblings, children, and background work running. Send `op: "restore"`
  (with optional `name` for spawned agents; roots cannot be renamed) to make it writable again.
- Live configuration: send `updateConfig` with any combination of `auth` (API keys, base URLs, or
  `reloadChatgpt: true`), `catalog` (`"reload"` or a catalog JSON object), and `mcp` (`{"servers": ...}`,
  diffed by server name so unchanged servers stay connected). `updateConfig` replies with
  `configUpdated` (`models`) without interrupting active turns; MCP servers connect in the background
  and emit `mcpReady` or `problem`.
- Pruning: send `{"type": "prune", "conversations": [...]}` to delete idle closed leaf conversations
  and reclaim SQLite space. Conversations that still have live work or a live descendant are marked
  prunable and reported in `pruned.deferred`; later `prune` calls (including an empty list) retry them
  and cascade upward once the last descendant goes.
- Health check: send `{"type": "ping", "id": "..."}` to receive `{"type": "pong", "id": "..."}` from
  the `Session` event loop itself.

### Forking, side questions, usage, compaction, and background work

A program can let a person go back to an earlier message and go on from there by sending `create` with
`fork: {"from": id, "after": pos}` at the last `position` before that message:

```json
{"type": "create", "request": "f1", "fork": {"from": 2, "after": 12}, "setup": {"cwd": "/work", "model": {"provider": "openai", "model": "gpt-6-luna"}, "freeTools": ["read"]}}
```

No position comes before the first message of a conversation. To go back to that one, start a new
conversation.

A fork starts a new root conversation in the same profile database. The model knows what came before the
position and nothing of what came after it, and the provider's cache still serves the part that stays.
`created` gives the new `conversation` ID. Multiple root conversations run concurrently in the same
profile server: creating or following one root never stops the work of other roots.

`askBeside` (a `work` op with `question` on any active conversation) asks the model
something that stays out of the conversation. It returns an immediate `receipt` (`accepted: true`),
then later emits a `beside` stream frame with the same `request` and `status`: `answered` with
`text`, or `failed` with `why`. The model sees everything up to that point, no tool runs, and attnx
stores neither the question nor the answer (a crash forgets it). Its `usage` has the tokens of every
model call for it, which no run or `usageRecord` counts.

Each settled durable model call attempt (generation, retry, compaction, and ahead summary) commits a
`usageRecord` stream frame keyed by its committed entry `id`, so clients can deduplicate attempt
costs across reconnects without relying on ephemeral `modelCalled` telemetry events.

`ready.models` and `configUpdated.models` include both OpenCode lists after the others only when an
OpenCode API key is configured.
Both `usageRecord` frames (under `billing`) and `modelCalled` events (at top level) give the
`payer`: `plan` for ChatGPT, `key` for a direct API key, or `go`, `go-plus`, `balance`, `byok` or
`free` as reported by OpenCode. An unknown payer is `other`. `listCost` is the list price of this
call and `cost` the charge, both in US dollars. OpenCode can estimate `cost` for `byok`. A zero
charge on Go is `0`. An unknown amount is absent.

On an `end` item, a refused key still gives `end: "signedOut"`, and a model error `end: "modelError"`.
Look for `failure.kind` to tell `keyRefused`, `limit`, `noCredit`, `notOffered` and `unavailable` apart.
A limit can have `failure.resetsAt`, in milliseconds since 1970. `unavailable` says that the provider could
not be reached or gave no whole answer, so the same message can work later. `detail` includes the
provider's words. A later attnx can send other kinds, and an error can have none.

When a conversation takes up more than the `compactAt` tokens of its model, a summary takes the place of
its older part before the model is asked again. Request that earlier with `op: "compact"` (with
optional `instructions`). The list then gets a `compaction` item and keeps all that came before it.
attnx writes the summary beside the run some time before the conversation needs it, without showing
that work. The `usage` of an `end` item leaves out a summary that ended after the run, while its
durable `usageRecord` frame and `modelCalled` event arrive all the same.

A call of `bash` with `background: true` returns at once and keeps running. The `background` stream
frame lists the item IDs of active background calls whenever they change. When a background command
ends, the model hears of it: the stream gets a `background` item, and a run starts if none is
running. Background commands and programs end when attnx exits, so keep attnx running while any
background work is active.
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
