# Report discovered skills over `attnx serve` and release `0.1.13`

## Summary

Expose skills discovered by `attnx` over `attnx serve` as an additive `Message::Skills` wire frame (keeping `attnx_protocol::VERSION = 1`) from the same discovery path that feeds the system prompt, and bump `[workspace.package].version` from `0.1.12` to `0.1.13`.

- Extracted `find_skills(files: &dyn Files, cwd: Option<&str>)` in `crates/attnx-tools/src/project.rs`, shared by `project_sections` (`"skills"`) and `project_skills(files: Rc<dyn Files>)`. Includes `disable-model-invocation: true` skills and normalizes descriptions to single-line trimmed text (empty if unreadable).
- Added `Skill`, `SkillList`, `Host::skills(...)`, and `Conversation::skills(&self)` in `crates/attnx-agent` (`Rc` + local futures, I/O-free, `wasm32-unknown-unknown` compatible).
- Added `Message::Skills { skills: Vec<Skill> }` in `crates/attnx-protocol/src/wire.rs` (`VERSION = 1`) and emitted it in `crates/attnx-protocol/src/server.rs` right after `Message::Opened`, after `Command::Configure`, and after `View` emits `Message::Item { item: Item::End(_), .. }`, suppressing duplicates against `last_skills: Option<Vec<Skill>>`.
- Wired `.skills(project_skills(Rc::new(LocalFiles)))` in `crates/attnx/src/host.rs`.

## Verification

- `cargo test -p attnx-protocol --test protocol --locked` (30/30 passed, including `a_client_hears_the_skills_when_they_change`)
- `cargo test -p attnx --test serve --test run --locked` (12/12 `serve` including `a_client_hears_of_the_skills_and_updates_when_they_change`; 17/17 `run` including existing `a_model_hears_of_the_skills_and_where_to_read_them`)
- `scripts/gate.sh` (run by `land`): `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --locked -- -D warnings`, `cargo test --workspace --locked`, `cargo test -p attnx-kernel -p attnx-sqlite --locked`, `wasm32-unknown-unknown` build, and `scripts/test-durable-object.sh`.

## Review

- Independent pre-landing read by Chat slash commands · Orchestrator (`s-cfr45t`, `gpt-6.3-astra`) on `d078fe05`: no blocking findings; verified precedence, slash-only and invalid frontmatter handling, duplicate suppression, `Configure`, and reopen behavior.
