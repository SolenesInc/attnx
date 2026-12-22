# attnx and pi-durable

attnx follows the specification of pi-durable 1.11.0 at commit `f41a711`. Where this page says
nothing, attnx means to behave as `packages/durable/docs/spec.md` says at that commit.

## Left out

Rust makes these rules unnecessary:

| pi-durable's rule | Why attnx has no such rule |
| --- | --- |
| Storage detaches every value that it stores or returns | A caller gives a value away or gets its own copy, so it cannot change a stored one |
| JSON keys such as `__proto__` need care, and changes refuse them | A JSON object is a map without a prototype |

## Stored differently

| What | pi-durable | attnx |
| --- | --- | --- |
| Names of record kinds and tasks | Start with `pi.` | Have no prefix |
| SQLite schema | One set of tables for node:sqlite and other drivers, with the next ID as text | Its own tables, with every ID as an integer |

A session of one cannot be opened by the other.

## Different behavior

| What | pi-durable | attnx |
| --- | --- | --- |
| A commit call that fails | Has told its caller which batches are stored before it failed | Says nothing about them. The session ends, and the next one reads what is stored |
| When a commit to a SQLite file survives a power cut | Later, at the next checkpoint | Before its caller hears that it is stored |
