# Structured model, provider, and version-range prompt advice

Adds a declarative advice table in `crates/attnx/src/prompt.rs` (`Target::{Provider, Model, Range}` + `Version`) wired into `coding_sections()` as an `advice` section, with the initial rule applying batching advice to `gpt >= 6.0` across providers.

## Checks

- Unit tests (`cargo test --locked -p attnx --lib prompt::tests`): 3/3 passed (version parsing across catalog conventions, provider/model/range rule matching, full `catalog.json` coverage).
- Integration test (`cargo test --locked -p attnx --test run a_model_gets_only_the_advice_that_applies_to_it`): passed (`openai/gpt-6.3-astra`, mid-session switch to/from `openai/gpt-5.6-luna`, `opencode-go/gpt-6-luna`, omitted for `opencode-go/deepseek-v4.1-flash` and `anthropic/claude-opus-5-6`).
- Adversarial diff review: 1 independent read-only reader, no P0/P1 findings.
