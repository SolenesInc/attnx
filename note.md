**Code mode.** A model can now write a program in JavaScript or TypeScript that calls the other tools, instead of making each call itself. It gets back only what the program returns or logs.

```js
const files = (await tools.bash({ command: "git ls-files '*.rs'" })).trim().split("\n");
const texts = await Promise.all(files.map((path) => tools.read({ path })));
return files.filter((_, i) => texts[i].includes("TODO"));
```

```mermaid
sequenceDiagram
    participant P as program
    participant S as session
    P->>S: calls 1, 2, 3
    S-->>P: results, stored in the order heard
    Note over P: kill -9
    P->>S: runs again from its start
    S-->>P: the same results, same order, same clock
    P->>S: goes on with call 4
```

- Each call is a normal tool call: it waits for a person if it must, clients see it, and it never runs twice.
- Limits stop a program: steps, time and memory between two calls, 10,000 calls, 16 at once, 16 MB of open arguments.
- **Trade-off:** the engine, PsychoScript, runs on the session's thread and adds 7 MB to the program. It collects garbage by the number of values and not by their size, so an endless loop over a text of 1 MB can take 16 GB before anything stops it. `docs/pi-durable.md` lists what outruns the limits.

**Commits share a sync.** Commits that come at the same time are now stored in one call: 1,000 reads by one program take 0.9 s instead of 5.4 s.

**Clients.** A call that a client saw end no longer goes back to running.
