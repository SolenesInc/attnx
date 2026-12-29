# Durable codemode store/load with compaction recall

Adds durable kept values (`store(key, value)` / `load(key)`) across `codemode` programs:
- Conversation document `Store` (`KIND = "store"`, `History::Rewindable(RewindableFork::AsOf)`) with Pi's 256 KiB per-value / 1 MiB total limits (counted in UTF-8 bytes), applied atomically in `ToolTask::settle` only on `ToolCallEnd::Done`.
- `Calls`'s `Journal` snapshots `start_values` (`#[serde(default)]`) so crash and approval-wait replays start from identical values.
- `compaction::place` lists stored keys and byte sizes after `</summary>` (bounded to 50 keys and 200-byte key previews so recall cannot overflow compaction).
- `docs/pi-durable.md` updated with exact behavioral differences vs `pi-durable`.

## Checks

- 8 new behavioral tests in `crates/attnx-codemode/tests/codemode.rs` (store/load/delete/detached copies, JSON & UTF-8 byte limits, failed/aborted atomicity, overlapping parallel merge & settle-time total limit, crash/approval-wait replay from start snapshot, `AsOf` forks, compaction recall, shadowing `const store`/`const load`, 2,000-write linear loop, bounded recall) + `a_model_hears_why_its_program_failed_and_what_it_had_done` + `a_session_of_an_earlier_release_goes_on` (`0.1.0.db`): all passed.
- Three independent adversarial reviewers (Correctness, Every surface, Extra machinery) ran on `dd2f278`. Confirmed P1 findings fixed and verified before landing:
  1. Bounded `recall_store` output (50 keys / 200-byte key preview) to prevent compaction overflow.
  2. Wrapped program in `(tools, store, load) => async () => { ... }` so user `const store`/`const load` don't collide and `0.1.11` replays remain compatible.
  3. Replaced O(N^2) per-call full-store clones with O(|value|) incremental `StoreState` accounting, pre-parse size tripwire, and zero-duplicate `touched: BTreeSet<String>` delta extraction.
  4. Eliminated redundant `ToolOutput` clones and premature empty `Store` creation in `ToolTask::settle`, and tightened `Store` visibility to `pub(crate)`.
  5. Corrected `docs/pi-durable.md` to state the real divergences vs `pi-durable`.
