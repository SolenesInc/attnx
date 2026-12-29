# Structured 1 MiB codemode tool values, lookup ergonomics, and docs

Gives `codemode` programs structured 1 MiB tool values and lookup ergonomics while keeping direct tools and pre-existing sessions (`0.1.0.db`, `At::Decide` tasks) backward-compatible:
- `Call::is_nested()`, `ToolOutput::program_value` (preserving `Some(Value::Null)` across persistence), `ToolInput::Answered { structured }`, and `Journal::structured` (`#[serde(default)]`).
- Nested `bash`: resolves to `{output, exitCode, truncated, fullOutputPath?, note?}` with up to 1 MiB head+tail output (512 KiB + 512 KiB around an omission marker) and does not throw on non-zero exit (`background: true` returns status string; timeouts, start failures, aborts, and interrupts still throw).
- Nested MCP tools: up to 1 MiB in-program output returning parsed JSON (`structuredContent` or JSON object/array text) or uncut text (with truncation marker over 1 MiB); `isError: true` still throws.
- Nested `read`: up to 1 MiB (honoring explicit `offset`/`limit`) with truthful continuation hints when cut by size.
- Non-enumerable unambiguous casing/separator aliases on `tools` (including `__`-preserving MCP variants, excluding `Object.prototype`/`then`/`toJSON`/`__proto__`), compact JSON return formatting, updated `codemode` tool description, and updated `docs/pi-durable.md`.

## Checks

- 14 targeted tests passed across `attnx-tools`, `attnx-codemode`, `attnx` (`mcp::tests`, `bash::tests`, `codemode.rs`, `tools.rs`, `mcp.rs`, `run.rs`, and `serve.rs::a_session_of_an_earlier_release_goes_on` / `0.1.0.db`), plus `wasm32-unknown-unknown` build and workspace `clippy --all-targets -- -D warnings`.
- Three independent adversarial reviewers (Correctness, Every surface, Extra machinery) ran on `155645e`. All confirmed P1 findings fixed and verified with regression tests before landing:
  1. Preserved blank lines around `HeadTail` cut boundaries with exact `omitted` math; deduplicated `bash.rs` missing-output notes.
  2. Simplified `Lines` truncation check to `last + 1 < self.end` (fixing BOM + explicit `limit` boundaries) and used `strip_suffix('\n')` to preserve counted trailing blank lines.
  3. Added `#[serde(default)] structured: bool` to `ToolInput::Answered` so pre-upgrade `codemode` calls waiting in `At::Decide` also keep legacy string replay.
  4. Added custom `some_value` deserializer so `Some(Value::Null)` round-trips through `Found`; moved 1 MiB payloads without cloning in `bash`/`read`/`settle`/`report`; counted `program_value` bytes in nested `Event::ToolCalled.output_bytes`.
  5. Collapsed `ProgramText` into `Content`, fixed multibyte boundary drop ordering and `\n` separator budgeting in `mcp.rs`, and eliminated `structuredContent` clone/double-serialization.
  6. Added `__`-preserving MCP aliases (for hyphenated/camelCase MCP tool names) and guarded `Object.prototype`/`toJSON`/`__proto__` in `prelude.js`.
  7. Updated `CodeMode::spec()` (`note?`, `background: true`) and restored `long program output in files` in `docs/pi-durable.md`'s left-out table.
