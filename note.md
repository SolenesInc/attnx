**attnx has a session engine.** A session runs commits one at a time and stores them as a group:

```mermaid
flowchart LR
  A[commit 1] --> S[(storage call 1)]
  B[commit 2] --> G[gathered]
  C[commit 3] --> G
  G --> S2[(storage call 2)]
```

- While storage is busy with one call, later commits run, see what earlier ones wrote, and share the
  next call.
- A caller hears its answer only once storage holds its commit and everything before it. When storage
  fails, the session ends, and a new one goes on from what is stored.
- Documents are Rust types. The session stores what changed between the value before and after a
  commit. A conversation can fork at any entry, with copies of its documents.

Trade-off: pi-durable lets a commit wait at each record that is not stored yet. attnx shows it at
once, and in exchange a failed write ends the whole session. `docs/pi-durable.md` lists this and the
other differences.

Two adversarial readers found 21 defects before this landed. The fixes are in the commit, each with
a test, except for four that `docs/pi-durable.md` or the storage contract now states as behavior.

Nothing runs tasks yet. They land next (seed s-7e0dek).
