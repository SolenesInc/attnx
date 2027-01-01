When an attnx server is replaced, the chats that were busy now go on only after a client has said `hello`. Before, they could end with "signed out" although the person was signed in.

attn keeps the provider keys out of the server's environment and sends them in `hello`, the first command on the socket. A new server used to pick up the unfinished runs of the last one as soon as it started. A run that reached the model before `hello` was read had no key, and a missing key ends a run for good.

```mermaid
sequenceDiagram
    participant attn
    participant server as New attnx server
    participant model as Model
    Note over server: Opens the database, finds an unfinished run, waits
    attn->>server: hello, with the keys
    server->>attn: ready
    server->>model: The run goes on, with the key
```

For example, a server dies while a chat runs a command. The new server marks that command as interrupted and asks the model what to do next. That question now always has the key.

The boundary: with no client, unfinished work stays where it is. This holds for `--socket` and `--stdio`. `attnx run` has its keys from the start and does not change. A client that says `hello` without keys still lets the work go on, because attnx also works with keys from its environment.
