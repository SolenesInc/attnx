**`attnx run "…"` works: a coding agent whose work survives `kill -9`.**

It reads, writes and edits files and runs commands in your folder, on OpenAI's API with your own key. The answer prints while the model writes it. Kill it at any point and `attnx run --session FILE` goes on.

```mermaid
flowchart LR
  message --> generation["model call (a task)"]
  generation -->|answer| done
  generation -->|tool calls| tools["one task per call"]
  tools --> generation
```

- **After a crash** the model is asked again, but a command never runs a second time by itself. The model hears that it was interrupted.
- **Commands stop with attnx.** A small watcher beside each command notices when attnx is gone, however it died, and stops the command with what it started.
- **One process per session.** A second one is refused, because two could run one command twice.
- **Telemetry** has numbers, closed lists and tool names, and no place for text of a conversation.

Tested with recorded and mocked answers, including 500 sessions with random kills. It has not run on the live API yet: `scripts/live.sh` does that and costs a few cents.
