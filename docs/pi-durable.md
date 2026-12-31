# attnx and pi-durable

attnx follows the specification of pi-durable 1.11.0 at commit `f41a711`. Where this page says
nothing, attnx means to behave as `packages/durable/docs/spec.md` says at that commit.

## Left out

Rust makes these rules unnecessary:

| pi-durable's rule | Why attnx has no such rule |
| --- | --- |
| Storage detaches every value that it stores or returns | A caller gives a value away or gets its own copy, so it cannot change a stored one |
| JSON keys such as `__proto__` need care, and changes refuse them | A JSON object is a map without a prototype |
| A draft of a document stops working when its commit ends (`§3.4`) | A draft borrows the commit, so it cannot outlive it |
| Values must be strict JSON, checked at each assignment | A document, and what a task or a signal holds, is a Rust type that serializes to JSON. The commit refuses a value that the type could not read again, such as one with a NaN |

Nothing in attnx needs these yet:

| Not there | Until |
| --- | --- |
| `snapshotAsOf()`, a document as it was at an entry. A fork still copies documents as of its entry | A caller wants to read one |
| `observeCommits()` | A replica or an audit needs every commit |
| `ownedTasks()`, `outcomes()` and `abortOwned()` for a task that runs | A task needs to find or stop its own work by other means than its checkpoint |
| The `t` and `m` changes, which cut a string's start and reorder a list | A comparison of two values is slow or large without them |
| Definitions that change while a session is open (`§5.1`) | A host loads extensions while it runs. Until then it opens the session again |
| Extensions and the hooks of a run: `onYield`, `afterTools`, `afterRun` (`§8`) | A host wants to change what a run does, not only to give it tools and instructions. Ending a run after a valid `reply` call is built into the generation loop directly |
| `reset`, handoff, and edits of the context | A host wants to change what the model sees other than by a summary |
| The hook of a compaction, and settings for when it starts and how much it keeps | A host wants to write the summary itself, or a model needs other numbers |
| Writes, which are entries that wait for the end of a run, and entries that only people see | A host has something to add that is not a message |
| Rounds that run one call after the other | A host has a tool that needs it |
| In code mode: a tool search, namespaces, images and long program output in files, and model calls from a program | A model needs one of them for a task that it does today |
| `maxTurns` | A host wants to limit a run by its number of model calls |
| A cost worked out from the tokens | A host needs an estimate. Each settled durable model call attempt (generation, retry, compaction, and ahead summary) commits a `Note::Usage` (`AttemptUsage`) entry with its outcome, sent in protocol 2 as `usageRecord` keyed by committed `EntryId` so clients can deduplicate costs across reconnects. Ephemeral `ask_beside` stays outside durable usage. `modelCalled` also emits the payer and amounts the provider reports, and `Totals` holds token sums (reset on fork) |

## Stored differently

| What | pi-durable | attnx |
| --- | --- | --- |
| Names of record kinds and tasks | Start with `pi.` | Have no prefix |
| A signal that a task holds | A memo named `pi.signal.<name>/<key>` | A memo named `signal.<name>/<key>` |
| SQLite schema | One set of tables for node:sqlite and other drivers, with the next ID as text | Its own tables, with every ID as an integer. Opening a session upgrades it through ordered forward-only migrations recorded in `schema_migrations`, after checking `session.schema` read-only so a newer schema is refused without changing the file |

A session of one cannot be opened by the other. Apart from these names and the numbers of IDs and
commits, both store the same records: `crates/attnx-sqlite/tests/pi_durable.rs` compares them for the
sessions in `tests/pi-durable`.

## Different behavior

| What | pi-durable | attnx |
| --- | --- | --- |
| A commit call that fails | Has told its caller which batches are stored before it failed | Says nothing about them. The session ends, and the next one reads what is stored |
| What a commit's callback sees of commits that are not stored yet | Nothing. It waits at each record that one of them wrote | Everything. Its answer still comes only after they are stored, and a storage that fails ends the session, so nobody outside hears of state that was lost. A commit that turns out to be stored answers so, also when the session has failed since. One rule replaces the waits at each key and the decisions that run again after one |
| A read inside a commit after its first write | Fails | Works for one record, which it sees as the commit left it. A scan fails after a record was written, and never shows documents that the commit changed |
| The order in which callers hear of commits stored in one call | Line order | The order in which the host's executor wakes them |
| The order of the keys in a document's maps | As the callback left it | Can change |
| Two submissions of a conversation with one request ID | The session facade finds the first before it writes | The commit refuses the second |
| A read of a document through a definition of another type | Drops the cached value and reads it from storage | Converts the stored value for each read |
| Changes to a document | Recorded as the callback assigns them | The difference between the value before and after the callback, so an assignment that changes nothing stores nothing |
| What follows from a change to a task: marks on the work below an aborted or failed one, on the rest of a wait that fails fast, and the end of an owner after its last work | Written by later commits, which the next process repeats after a crash | Written by the commit that makes the change |
| Aborting a task that runs | Its handler gets a signal, and the abort waits until it returns | Its phase is dropped where it waits. Then the abort handler runs |
| A phase that throws or panics | Faults the task | Both errors and panics fault only that task (via `catch_unwind` around migration, phase execution, and `faulted` settlement, falling back to plain faulting if `faulted` itself panics), so sibling chats in one process keep running |
| Timers for sleeping tasks | The harness arms them, or asks the host through `onWake` | `Runner::drive` returns the time of the next one, and `Runner::serve` waits for it on the host's clock |
| A host that stops in the middle of its tasks but lives on | Closes the harness | Can drop `Runner::drive`. That cuts the running tasks off as a crash does, and the next drive takes them over. Closing the session stops them in order |
| How often in a row a task may be cut off | A setting, five unless the host says otherwise | Five |
| A definition that cannot read what its own version stored, because its author changed a type and not the version | Runs, and the task ends as faulted when it fails | The task waits for a definition that can read it |
| A signal with an empty key | Answers `invalid` | Is a key like any other |
| A change that is shown before it is stored (`§4.1`) | A commit marked as deferred, stored after a second, on close, or with the next commit that opens the document | `Session::show`, which changes one document in memory. The next commit that opens the document stores it. Whoever shows changes also decides how often to commit them |
| What a watch of a document answers (`§9.1`) | A handle that holds the present value and sends changes | `Watch::next`, which returns the whole document once it differs from the last answer |
| When a document leaves memory after ten idle minutes | A timer, or the next commit | The next commit |
| Two processes that open one session | Is forbidden, and nothing checks it | The second one cannot open a SQLite file, enforced by an advisory `<db>.lock` file that is never unlinked while SQLite uses `locking_mode = NORMAL` for concurrent WAL reads and writes |
| When a commit to a SQLite file survives a power cut | Later, at the next checkpoint | Before its caller hears that it is stored |
| What a definition does for a task that ends as faulted | The harness settles what it knows of | `Task::faulted`, which runs in the commit that ends the task |

The agent:

| What | pi-durable | attnx |
| --- | --- | --- |
| Messages that steer a run | One joins after each round of tools, unless a setting says all | All that wait join after the round, so the model sees them together |
| Messages that wait when a run ends | The first that steers and the first that follows up share the next run | Those that steer share the next run, and those that follow up get a run each after it |
| A message sent after an abort, while the run still ends | Waits until another message comes | Starts the next run |
| Why an input has no answer, when a person took it back or the run was cut off too often | `aborted`, `restart_limit` | `withdrawn`, `faulted` |
| The provider's cache after a fork | Each conversation has a cache key of its own, so the first answer after a fork is read at full price | A fork keeps the key of the conversation that it came from, because it starts with the same messages. A person who goes back to an earlier message pays only for what is new |
| A question beside the conversation | Its specification has none | `Conversation::ask_beside` asks the model with all that the conversation holds, and stores nothing of it. The request keeps the tools, because the cache holds nothing without them, but none runs. A crash forgets the question |
| Work in the other conversations of a session | Goes on | The same in both the library and `attnx serve`: `Agent::create_root`, `Agent::fork_root`, `Agent::create_root_with_receipt`, and `attnx serve` (`--socket` and `--stdio`) run independent root trees concurrently in one database without calling `stop_others`, and every work command checks that its target belongs to the caller's tree. Standalone `attnx run` still calls `stop_others` to keep one root family running at a time, and the model hears in each stopped conversation that its background calls no longer run |
| Deleting closed conversations and reclaiming disk space | Its specification has none | `Agent::prune` (backed by `Storage::prune`) deletes idle closed leaf conversations and their entries, tasks, submissions, and documents completely, marks closed conversations that still have live work or a live forked or owned descendant as `prunable = 1` so they stay whole and are retried on later prunes (cascading upward once the last descendant goes), removes aged `ReceiptDoc`s (30 days, yielding between scan pages), and shrinks SQLite files with stepped `PRAGMA incremental_vacuum` + `PRAGMA wal_checkpoint(TRUNCATE)`. There is no partial-chat compaction |
| Calls that ran in the background at the entry of a fork | The fork knows nothing of how they ended | The fork starts with a message for each of them, which says that it does not run any more. Without that, the model would wait for a message that never comes |
| Asking a person before a tool runs | A hook of an extension, `beforeTool`, which runs again each time its task wakes | A setting that names the tools which run without asking. The task of any other call waits for a signal with the decision |
| An answer with two calls that share an ID | Its specification has no rule | Counts as a call that failed, and the model is asked again. A person who allows one of them could not tell which |
| How a program hears how a run ended | Hooks, `afterRun` and `onRunEnd` | An entry at the end of each run, so a program that was away reads it later. It keeps the reason for a provider's refusal and any reset time, so that the program can offer the right next step. The model does not see it |
| Which tools run again after a crash | Those that say `replay: "safe"`. None of its own tools does | Those whose `can_repeat` says so, which is only `read` |
| Work that goes on after the result of its call | The tool creates a task in the background, which sends what it finds as a message that follows up | The tool says so in its result, and the agent calls its `go_on` in the background. What that finds joins a run as a message that steers does, or starts one |
| What came from the background when a person stops the run, or when the run fails | Goes with the messages that wait, unless its sender said to keep it. After a failure it waits | Joins the conversation and starts no run, so the model hears of it with the next message |
| A command that runs when its process is killed | Its specification has no rule | Stops at once, because a watcher beside it hears that attnx is gone |
| What stops with a command | Its process group | Also what the group started in groups of its own, as `timeout` does |
| A program that a command leaves running | Its output belongs to the command until it is silent for 100 ms | It has 100 ms in all. If it still holds the output then, the model hears that this output is lost |
| What the model hears of a command's output after a crash | The part that was stored | The same. It is at most a second old |
| Where the machine and the network come from | The harness gives each tool an environment | Tools and providers bring their own, so the agent knows of neither |
| `edit` when a text only matches loosely | Compares all edits loosely, and counts how often a text occurs loosely | The same, but a text that matches exactly is counted exactly |
| `edit` in a file with mixed line ends | Gives all lines the first line's end | Changes only the lines that it touches |
| `edit` in a file that is not UTF-8 | Replaces what it cannot read | Refuses |
| A pipe or a device as a file | Is opened, which can wait for ever | Is refused |
| Images for the model | Up to 2,000 px and 4.5 MiB, or what the model's entry in the catalog says | Up to 2,000 px and 4.5 MB for every model. A GIF becomes a still PNG, because OpenAI takes no other. A BMP is a file like any other |

Compaction (`§8.7`):

| What | pi-durable | attnx |
| --- | --- | --- |
| When a conversation is too long | At the model's window less 16,384 tokens | For a model in the catalog, the least of 90% of its window, its input limit, the point where long input costs more and, for Messages, the window less the output tokens requested. This leaves room for the answer and avoids a price increase. For a ChatGPT account's own list, 90% of the window as in Codex. For a model with no known window, when the provider refuses the request |
| A summary that is written while the run goes on | Starts 32,768 tokens before the limit, and replaces the older part once the run has ended. A run that reaches the limit first has another one written, and waits for all of it | Starts 60,000 tokens before the limit, or at three quarters of it for a small window. In a long chat, 99% of all minutes of work added less. The summary waits until the limit, so the provider's cache serves the conversation until then, and is put in place between two model calls of the run. A run that reaches the limit first waits only for the rest. When much more came after the summary, because the model has changed, a new one is written |
| What stays after a summary that was written beside the run | About 20,000 tokens from before its request, and what is newer | Only what is newer than its request |
| A summary beside the run that fails | Is written again at the next model call above the threshold | Is written again too, but only once. After two failures, or one while the run already waits, the run has a summary written and says why when there is none |
| A summary beside the run when the host closes the session | Starts again when the session is opened | The same, so a program that opens a long conversation for one short answer at a time pays for the request each time. Neither `attnx run` nor the `status` of `attnx serve` waits for it |
| What the model knows after a summary of calls that go on in the background | What the summary says | The summary is followed by a list of them, as they are when it is put in place, also after `/compact`. GPT-6 Luna stopped the right commands in 9 of 12 tries with the list, and in 2 of 12 without |
| What the model knows after a summary of values kept by `codemode` | What the summary says | When values are kept via `store(key, value)`, the summary is followed by the stored keys and their byte sizes, so the model knows what it can `load(key)` |
| A compaction that someone asks for | Goes on beside the run. Its summary joins as a write once the run has ended | Waits for its turn as a message does, and is a run of its own. It takes the place of a summary that is being written beside the run |
| What the model reads for a summary | A transcript of the part that goes, with 2,000 characters of each tool result | The conversation as it was sent, with its tools, and one message more, so the provider reads it from its cache. No tool runs. The transcript only when the provider finds the conversation too long |
| The text that asks for the summary | Its own, which has the last summary carried on. Summaries of a long chat grew to 46,916 characters with it | OpenCode's, which has a text for the first summary, and one for the next that drops what is done |
| The request for the summary | A request that is fixed at the first attempt, with a limit on the length of the answer | Each attempt takes the model that the conversation has then. Without a limit |
| A compaction that failed | Shows in the live document until another one works | Leaves an entry, as a run that ended does |
| The length of a text that no provider has counted | A token for 3.5 characters | A token for 3.85 bytes, which is what a long chat had |
| The length of a conversation after a summary | The provider's count from before, less an estimate of what went | An estimate of all that the model then reads, which came three times as close in a long chat |

Code mode (`§7.6`):

| What | pi-durable | attnx |
| --- | --- | --- |
| The engine | QuickJS, in a sandbox that the host gives, one for Node and one for Cloudflare | PsychoScript, the same everywhere. On native targets each program's stretches compile and run on a dedicated worker thread so long scripts never stall sibling chats on the session thread (cancelling a run sets an atomic flag checked at host calls and detaches a mid-stretch worker without blocking the session thread, letting its step/CPU limit end pure-compute loops); on `wasm32` it runs inline on the session thread |
| How a program goes on after a crash | From its start, with a journal of every value that it got from outside, and a check that host and engine are the same | From its start, with the kept values as they were when it began and the results that it had heard, in the order and at the times at which it had heard them. Nothing else reaches it |
| A program that makes other calls after a crash than before | Fails | The same. The model hears of the calls that were made |
| A program whose calls all wait for a person | Is stopped at once, and starts again when one has ended | The same after a second for legacy calls, so a program that decides for the person costs no start. With `Host::with_movable_programs`, a program host parks as soon as every open nested call is sleeping or waiting (including approvals, deferred bindings, and waited agents), dropping the PsychoScript VM until one ends |
| Moving a program to the background | Not supported (code mode runs only in the foreground of a generation round) | With `Host::with_movable_programs`, each program runs in its own background-owned host task even while attached to the foreground turn, so its journal, nested calls, live output, and approval holds survive turn completion or stop. A call can start detached with `background: true` and an optional short `description`, or move via `Conversation::move_program` (even while waiting for approval). Move and completion race in one commit, so the foreground call gets one result and a detached program delivers at most one completion message. `Conversation::stop_program` stops only that program and its nested calls and records the stop without waking its parent. `Agent::preview_stop` and `Agent::stop_with_agents` preview affected live agent turns recursively, leave later personal turns alone, require explicit confirmation for shared turns, and never archive agents |
| Limits | Those of the sandbox, and a time after which the program itself wants to be stopped | On steps, time and memory between two calls, on 10,000 calls in all, on 16 at once, and on 16 MB of arguments of calls that have no result yet |
| Arguments that a tool cannot take | Its specification has no rule | Text that was cut in the middle of a character is repaired. For anything else the call throws |
| A command that ends with an exit code other than 0 | Returns its output and the exit code | Returns `{output, exitCode, truncated, fullOutputPath?, note?}` with up to 1 MiB (512 KiB head and 512 KiB tail around an omission marker) and does not throw; `background: true` returns a status string; timeouts, start failures, aborts, and interrupts still throw. Pre-existing `codemode` tasks and journals from releases before structured values keep legacy string replay |
| What the program gets when an output was cut | Truncation notes forwarded for schema-less tools; `read` keeps continuation hints in diagnostics | Nested `bash`, MCP, and `read` calls keep up to 1 MiB for the program (50 KB for UI previews): `bash` returns `truncated` and `fullOutputPath`, MCP returns parsed JSON (`structuredContent` or JSON object/array text) or uncut text up to 1 MiB (with a truncation marker if over 1 MiB), and `read` appends a continuation hint with `offset` when cut by the 1 MiB cap. Other tools forward their notes to the model as before |
| Tool lookup and return formatting | `Proxy` over exact and unambiguous normalized names (throws close-match `TypeError` on unknown tools); compact JSON | Non-enumerable unambiguous casing/separator aliases (including `__`-preserving MCP variants, excluding `Object.prototype`, `then`, `toJSON`, `__proto__`) on `tools` because PsychoScript has no `Proxy` (unknown tools evaluate to `undefined`); compact `JSON.stringify` for non-string return values |
| The tools in the prompt | Declared in TypeScript | Listed once, as the tools that the model can also call itself |
| Values kept across programs (`store` / `load`) | 256 KiB per value and 1 MiB total counted in UTF-16 characters; accepts empty keys and `JSON.stringify` coercions; checks the total limit only inside each program | The same limits counted in serialized UTF-8 bytes. Rejects empty keys, non-finite numbers, non-plain objects, and `undefined` array elements, and re-checks the 1 MiB total when parallel programs settle. Rejects the entire write atomically if any updated or deleted key changed since the program started to a value different from both its start value and its new value (keeping JSON `null` distinct from absence). On conflict, keeps the program's output and returns `{saved: false, result, conflicts}` with each key's current value, `missing: true`, or `tooLarge: true` and a `load(...)` hint so a fresh program can read the current value and decide what to save |

The engine is a fork of PsychoScript 0.10.3, `SolenesInc/psychoscript`. The release collects garbage by
the number of values, so a loop that made and dropped 1 MB of text each turn passed 16 GB. The fork
also collects by bytes. And the release lets a regular expression compute without a limit. The fork
counts its steps with those of the program. attnx goes back to a release once one does both.

The engine looks at the clock and at the memory only between the turns of a loop and when a function
starts. So a single call of a built-in function can outrun these two limits. What ends a regular
expression is the limit on steps:

| Program | In the release | In the fork |
| --- | --- | --- |
| `/^(a+)+$/` on 60 letters and another | Has no end that anyone could wait for | Is stopped after 1.5 seconds |
| `text.replace(/\s+$/, '')` on 200,000 spaces | Computed for 104 seconds | Is stopped after 3 seconds |
| `text.match(/\w+/g)` on a log of 1.8 MB | Took 0.13 seconds | Takes 0.17 seconds |

What a match remembers in order to go back is outside the limit on memory: `/^(?:a|b)*$/` on 1 MB of text
takes about 100 MB while it runs.

When the host stops such a process, the program is given up after five attempts, as any task.

Agents (compared with Pi Roam's `plugins/subagents`, since `pi-durable` itself has no agent specification):

| What | Pi Roam | attnx |
| --- | --- | --- |
| How the model calls it | Separate tools in code mode under a namespace | One `agent` tool that works directly and as `tools.agent` in code mode, so a model does not need code mode for a single spawn or message. Hosts opt in with `Host::with_agents` |
| Who can start and manage agents | Only `main` spawns, updates, or stops agents | Any agent with the `agent` tool can spawn children, so work can nest. Each agent manages its direct children, messages direct children and active siblings, and sends one-way steering messages to `parent` or `main` |
| Narrowing a child's tools | A non-empty allowlist still keeps code mode and subagent messaging tools. `[]` drops them and keeps `reply` | Each `tools` allowlist is exact and is intersected with every ancestor's allowlist in prompts, in code mode, and at dispatch (including after approval), so a child cannot escalate past a parent or a later `update`. `[]` grants no ordinary tools, omits code mode and `agent`, and keeps `reply` when `schema` is set |
| Tools that only some conversations have | No withheld tools. An agent without a `tools` list inherits all of its parent's tools | A tool can be withheld with `Tool::is_withheld` or an MCP server's `withheld` list. A conversation gets a withheld tool only when its `Settings::extra_tools` lists it. An agent never inherits withheld tools from its parent, forked or not, and a `tools` list cannot include them. One server runs all chats of a profile, while a tool such as `say` works only in a bot's chat |
| Where membership lives and how a host binds an agent | `Anchor` and `Carrier` tasks with registry rows in an external Agent Durable Object | The same `Anchor` and `Carrier` tasks and orphan `Anchor` sweep on open, with membership in a `Registry` document on the root conversation so the library needs no external database. `AgentBinding::Deferred` pauses a spawn until the host binds its own session identity before the first turn runs. Each conversation's host actor identity (`MainActor`) is persisted durably in an `actor` document (`LatestFork::Initial`) so `ATTN_TERMINAL_ID` and `_meta["attn/actor"]` survive restarts before client reattach |
| Archiving and restoring root conversations and agents | Only subagents are archived | Roots and agents are symmetric: `Registry.root_archived` and `Registry::is_archived` apply to both. Archiving a root stops only its active turn, foreground programs, and inbox, leaves its children and background work running, and passively records later child and program completions without waking it until restored |
| Delivering an answer once when waited and detached calls share a run | Tracks delivered answers and stops in `DeliveredDoc` and `StopsDoc`, and silences intentional stops with a `Quiet` signal | The same, plus `DeliveredDoc` is marked when a run with a waited caller settles, so a detached `Carrier` polled ahead of the waited one cannot send a duplicate report. `stop` quiets only the stopping caller's carriers, while other senders and `archive_agent` still hear of the stop. Pre-queue carriers (`Bind`, `Setup`, `Deliver`, `Ask`) are cancelled and signalled in the same commit as the stop or archive, so they never queue a turn |
| Forking the parent's context | Cuts at `Live.run.first - 1` (fresh when turn 1 has no prior entry) and warns when model or tools differ | The same, keeping `Store` as of the fork point under `Anchor` ownership, and noting the parent's background calls as gone on the fork just as on a regular fork |
| Validating a structured `reply` | A per-conversation `reply` tool, an `afterTools` hook that ends the run when a valid `reply` passes, and one corrective turn | The same flow, built into the generation loop because attnx has no `afterTools` hook. Draft 2020-12 object schemas are compiled locally with `jsonschema` (external `$ref` resolution disabled) before the spawn commits, so an invalid schema fails immediately without creating a conversation. `ReplyDoc` applies only to the spawn request and is cleared once that request settles, while `answer` still reads the stored result |
| Checking model, credentials, and effort | Checks `models.getModel` at spawn and in `Carrier` setup | Checks model presence, `Provider::available()` credentials, and `Model::efforts` at spawn, at `update`, and in `Carrier` setup, so missing keys or unsupported efforts fail before queuing a turn. A helper agent freezes its model and effort when a turn starts, so a mid-turn `update` takes effect on the next turn. An inherited effort that the chosen model does not support falls back to that model's default, while an explicit unsupported effort is rejected |
