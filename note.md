attnx can now be driven by another program: `attnx serve --stdio --session FILE`. attn's chat will be the first one. It shows a conversation as a list of items, asks before a tool runs that is not on the free list, and can be killed at any point.

How a client that comes back is kept right:

```mermaid
sequenceDiagram
    participant C as client
    participant A as attnx
    A->>C: item 5 (user), position 5
    A->>C: item 6.0 "Hel"
    Note over A: kill -9
    C->>A: open after 5
    A->>C: answer 6 has 0 texts
    A->>C: item 6.0 "Hello."
```

- 4,800 random sessions with crashes, lost lines, old positions and a slow disk end with what a new client sees, and so do 120 sessions of the real program with 928 `kill -9`.
- An adversarial reader found that a client which stops reading blocked everything, that a setup without a list of free tools allowed all of them, and that two calls with one ID let a person allow the wrong one. All three are fixed and tested.
- Not there yet: MCP servers. It has not run on a real provider yet.
