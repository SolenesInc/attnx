# attnx and pi-durable

attnx follows the specification of pi-durable 1.11.0 at commit `f41a711`. Where this page says
nothing, attnx means to behave as `packages/durable/docs/spec.md` says at that commit.

## Left out

Rust makes these rules unnecessary:

| pi-durable's rule | Why attnx has no such rule |
| --- | --- |
| Storage detaches every value that it stores or returns | A caller gives a value away or gets its own copy, so it cannot change a stored one |
| JSON keys such as `__proto__` need care, and changes refuse them | A JSON object is a map without a prototype |
| A draft of a document stops working when its commit ends (`§3.4`) | A draft borrows the commit, so it cannot outlive it |
| Values must be strict JSON, checked at each assignment | A document is a Rust type that serializes to JSON. The commit refuses a value that the type could not read again, such as one with a NaN |

Nothing in attnx needs these yet:

| Not there | Until |
| --- | --- |
| `snapshotAsOf()`, a document as it was at an entry. A fork still copies documents as of its entry | A caller wants to read one |
| `observeCommits()` | A replica or an audit needs every commit |
| The `t` and `m` changes, which cut a string's start and reorder a list | A comparison of two values is slow or large without them |
| Deferred commits (`§4.1`) | Documents can be watched, because nobody sees a deferred change before that |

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
| What a commit's callback sees of commits that are not stored yet | Nothing. It waits at each record that one of them wrote | Everything. Its answer still comes only after they are stored, and a storage that fails ends the session, so nobody outside hears of state that was lost. A commit that turns out to be stored answers so, also when the session has failed since. One rule replaces the waits at each key and the decisions that run again after one |
| A read inside a commit after its first write | Fails | Works for one record, which it sees as the commit left it. A scan fails after a record was written, and never shows documents that the commit changed |
| The order in which callers hear of commits stored in one call | Line order | The order in which the host's executor wakes them |
| The order of the keys in a document's maps | As the callback left it | Can change |
| Two submissions of a conversation with one request ID | The session facade finds the first before it writes | The commit refuses the second |
| A read of a document through a definition of another type | Drops the cached value and reads it from storage | Converts the stored value for each read |
| Changes to a document | Recorded as the callback assigns them | The difference between the value before and after the callback, so an assignment that changes nothing stores nothing |
| When a document leaves memory after ten idle minutes | A timer, or the next commit | The next commit |
| When a commit to a SQLite file survives a power cut | Later, at the next checkpoint | Before its caller hears that it is stored |
