# One attnx server for all chats of a profile

One `attnx serve --socket <path> --session <database>` can now serve every chat of a profile. Until now
each main chat needed a process and a database of its own. A client such as attn connects over a Unix
socket that only its user can open, and works with all chats, their agents and their programs over that
one connection. `--stdio` still works, for one client.

This is not released, and attn does not use it yet. It speaks protocol 2, which no released attnx speaks.

```mermaid
flowchart LR
  attn[attn's daemon] -- "one socket, protocol 2" --> server[attnx server]
  server --> chatA[Chat A]
  server --> chatB[Chat B]
  chatB --> agent[Agent that B started]
  server --> db[(One database)]
  server -. "connects after the socket is open" .-> mcp[MCP servers]
```

## What a client can rely on

- **A slow chat holds up nobody else.** Commands run beside the loop that streams answers. Commands for
  the same chat keep their order. Deleting old chats does not stop the streams.
- **A crash loses no work.** After a kill, a client follows each chat from the last position it had. A
  program goes on without repeating the calls that had ended, and a shell command that was running is
  marked as interrupted and does not run again. Text that was cut off is replaced or cleared.
- **A slow MCP server does not delay the start.** Tools appear once their server has connected. A server
  that failed is tried again when a client connects or sends the same settings again.
- **Keys, models and MCP servers can change while chats work.** A tool call that runs finishes on the old
  MCP server. The tools of a changed server are missing until the new one has connected.
- **The profile registry says what every chat does**, so a client follows only the chats that it shows.

## When something goes wrong with one chat

One connection carries every chat, so an error has to name the chat that it is about. When a follow fails
or its stream cannot go on, the client hears this, and every other chat continues:

```json
{"type": "followEnded", "subject": {"conversation": 7}, "why": "Conversation 7 is not in this database. Start a new conversation instead."}
```

A failed follow also ends an earlier follow of the same chat on that connection, so the message always
means the same: nothing more comes from this chat until you follow it again. A chat that the registry
cannot read is listed there as `unreadable`, with the reason.

## Under load

Measured in release mode with 1,000 archived chats, 20 chats that stream, one chat that starts 84 agents,
and 100 chats being deleted meanwhile. "Before" is the first version of this server, in which commands and
the registry ran inside the streaming loop. The last changes of this landing came after the measurement.

| | Before | After |
| --- | --- | --- |
| Longest pause of the loop | 79 ms | 4 ms |
| Longest gap between updates of one answer, which come every 100 ms | 2,901 ms | 120 ms |
| Slowest answer to a health check | 2,776 ms | under 1 ms |
