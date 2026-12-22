attnx starts here: a durable coding agent as a Rust library, with the architecture of pi-durable. This landing holds only the storage layer. Nothing runs an agent yet.

A session is a line of atomic commits. One storage call stores many batches in order, checks each against the ones before it, and stops at the first that it refuses. The session engine will use that to group commits.

```mermaid
flowchart LR
  engine["session engine (next)"] --> contract["Storage"]
  contract --> memory["MemoryStorage"]
  contract --> sqlite["SqliteStorage"]
  sqlite --> sql["Sql: a few calls a host implements"]
  sql --> file["a file, through rusqlite"]
  sql --> object["the SQL of a Durable Object"]
```

Every storage passes the same 31 cases. The gate also runs them inside a local Durable Object, then kills that process five times while it commits and checks that nothing a caller was told is stored is lost.

A trade-off: a commit to a SQLite file waits for the disk, so it survives a power cut. pi-durable settles for surviving a crash of the process.
