# Some MCP tools can now be kept for the chats that ask for them

One attnx server runs all chats of a profile and connects once to each MCP server, so every chat used to get the same tools. That does not fit attn: a bot's own chat has tools such as `say` that work nowhere else. Every other chat would have paid for them in its prompt, and its model would have tried them.

The entry of an MCP server can now list tools as withheld. A chat gets one of them only when its setup names it.

```json
{"type": "updateConfig", "mcp": {"servers": {"attn": {"url": "http://…/mcp", "attn": true, "withheld": ["say"]}}}}
{"type": "create", "request": "bot", "setup": {"cwd": "/work", "extraTools": ["mcp__attn__say"]}}
```

The three kinds of conversation then differ like this:

```mermaid
flowchart LR
  S["MCP server attn: look, say (withheld)"] --> X[attnx server]
  X -->|"look"| O[Ordinary chat]
  X -->|"look, say"| B["Bot's chat, its setup names say"]
  B -->|starts| A[Agent]
  X -->|"look"| A
```

In the ordinary chat and in the agent, `say` is missing from the model's list and from code mode. If the model calls it anyway, it hears `There is no tool mcp__attn__say.`, as for any unknown tool. The bot's chat cannot hand `say` to its agent either, because attn would refuse a call from an agent that is not that bot.

A chat's choice is stored with its other settings, so it survives a restart, and it can change while the chat goes on. Databases that exist need no migration.

Two things to know:

- When the `withheld` list changes, attnx connects to that MCP server again. Its tools are away until the server is ready.
- A misspelled name in `withheld` would leave the tool open to every chat, so attnx reports a `problem` for a name that the server does not offer.
