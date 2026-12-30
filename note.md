A whole code-mode program can now keep running after its launching turn moves on, park its script VM while waiting on slow calls, be stopped on its own or with a previewed group of related agents, and avoid silently overwriting shared store values that changed while it ran.

This capability lives in the agent runtime behind an opt-in host setting (`Host::with_movable_programs()`, off by default) so existing protocol v1 clients and stored sessions behave unchanged until the wire protocol exposes Move and Stop preview in the next landing.

## Moving a program out of the foreground

Before this change, a code-mode program lived inside a single foreground tool call. If the model waited on a slow shell command or subagent, the turn stayed occupied and the script VM stayed alive for the whole wait.

Now, when movable programs are enabled, the launching tool call spawns a durable host task (`ToolInput::Program`) for the program and waits on it. While the program waits on open nested calls, the runtime drops the PsychoScript VM immediately and parks the host task in the kernel until a child finishes. Moving the program — either at launch or mid-run, even while a nested call waits for approval — resolves the launching tool call right away as `"Moved to background"` while the host task keeps running under the conversation's live programs (`Live.programs`). When the program later finishes, its result arrives once as a structured notice (`program-end:<host-id>`).

What happens when a foreground program is moved while a nested call is still running, and later finishes:

```mermaid
sequenceDiagram
    participant Turn as Launching turn
    participant Host as Program host task
    participant VM as Script VM
    participant Child as Nested call

    Turn->>Host: launch program
    Host->>VM: run script until wait
    Host->>Child: start nested call
    Host->>VM: drop VM and park
    Turn->>Host: Move
    Host-->>Turn: launcher settles once ("Moved to background")
    Note over Turn: parent conversation can take new turns
    Child-->>Host: nested call finishes
    Host->>VM: replay journal and resume
    Host-->>Turn: single program-end notice
```

If Move and natural completion race in the same window, the first commit wins: the launcher gets either the normal result or the moved message, never both, and a moved program sends at most one completion notice.

## Previewing and stopping work safely

Stopping a turn or a moved program no longer relies on guessing which subagents were involved. `Agent::preview_stop` walks the durable live state and pending carriers to show the exact programs and subagents that belong to a chosen scope (`Program`, `Turn`, or `Family`). The caller inspects that preview and confirms which subagents to stop with `Agent::stop_with_agents`.

- Only turns and pending work linked to the chosen scope are stopped; a subagent's unrelated personal turns stay untouched, and shared turns are marked so the caller can decide explicitly.
- Stopping a running subagent never auto-archives it, even for one-shot workers.
- If a program or agent finishes or changes state between preview and confirmation, that entry is reported as skipped instead of stopping the wrong work.

## Atomic store updates without silent overwrites

When a program reads keys from the conversation store and later writes changes back, it records the values it saw at the start. On completion, the runtime checks every written key against the live store in one commit. If nothing changed — or a key changed to the same value — all writes commit together. If any key changed meanwhile (including distinguishing a stored `null` from an absent key), no key is written: the conflict details are returned in the tool result and recorded in the completion notice so the model can inspect current values and overwrite intentionally.
