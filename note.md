The `bash` tool now accepts an optional short `description`, and GPT-6 models now receive concise progress-update guidance alongside tool batching advice.

## Why

Hosts such as `attn` display each running shell command in the chat transcript. Without a short description argument from the model, the host could only show raw command text, which often wraps multi-line scripts or boilerplate. Separately, GPT-6 models rarely emitted brief commentary between tool batches, leaving long runs silent until the final answer.

## What changed

- **Optional `bash` description**: `Bash::spec` now advertises an optional string `description` (`"A short phrase saying what the command does"`) in `parameters.properties` while keeping `"required": ["command"]` and `"additionalProperties": false`. `Arguments` deserializes `description` as `Option<String>`, so omitted or `null` values work as before and non-string values are rejected cleanly. `Bash::recall` still prints the raw command after compaction so the model can identify background commands to stop.
- **GPT-6 commentary advice**: The `ADVICE` table in `crates/attnx/src/prompt.rs` now attaches `COMMENTARY` beside `BATCHING` for every `gpt-` model at version `6.0` and above, instructing the model to include a 1-2 sentence progress update with tool calls during multi-step work, skip updates on trivial 1-2 call turns, and never send a standalone progress message without tool calls.

### Example `bash` schema

The `bash` tool schema sent to providers now includes `description` as an optional property alongside `command` and `timeout` (and `background` under `attnx serve`):

```json
{
  "type": "object",
  "properties": {
    "command": { "type": "string" },
    "description": {
      "type": "string",
      "description": "A short phrase saying what the command does"
    },
    "timeout": {
      "type": "number",
      "description": "Stop the command after this many seconds"
    }
  },
  "required": ["command"],
  "additionalProperties": false
}
```

A model can call `bash` with `{"command": "cargo test -p attnx-tools", "description": "Run attnx-tools tests"}` or omit `description` as before. Hosts receive the `arguments` object unchanged over `attnx serve --stdio`.

### Boundaries and trade-offs

- `description` is optional rather than required so existing sessions, models, and `codemode` callers that omit it keep working without change.
- `attnx-protocol` `VERSION` and `Cargo.toml` version stay unchanged: `Item::Call.arguments` is already arbitrary JSON and no wire contract changed.
