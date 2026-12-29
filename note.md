# Release 0.1.12

Bumps `[workspace.package]` version in `Cargo.toml` and workspace entries in `Cargo.lock` from `0.1.11` to `0.1.12` so CI builds and publishes the `v0.1.12` release.

## Included since v0.1.11

- `9e97785` — Add structured model, provider, and version-range prompt advice
- `645bc2c` — Add durable codemode store/load with compaction recall
- `35cbf0b` — Add optional bash description and GPT-6 commentary advice
- `594f4fb` — Return structured 1 MiB tool values and lookup ergonomics in codemode

## Verification

- Verified `git diff` only bumps `Cargo.toml` and the 11 workspace crate versions in `Cargo.lock`.
- Verified `scripts/version.sh` prints `0.1.12` and `cargo check --workspace --locked` passes.
- `land` runs `scripts/gate.sh` across the full workspace before pushing.
