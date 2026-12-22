# An agent gets the tools of MCP servers

`ATTNX_MCP_SERVERS` names servers the way other agents' settings do: a `url` with headers, or a `command`. Their
tools join the agent's own as `mcp__server__tool`, for `attnx run` and `attnx serve`. The first user is attn, whose
chats get attn's tools this way.

- A server that does not work is a `problem` that the person sees, and the agent works without it.
- A program that ended starts again with the next call. A server that fails at one call keeps its session.
- Keys in headers go to that server alone: a redirect to another address is not followed, a server on this machine is
  never reached through a proxy, and addresses stay out of error texts.

A client of `attnx serve` also gets what a chat app needs: the models in `opened`, `lost` when the session does not hold
its position, and events it can count.

Two costs: the official client library adds 5 MB to the program, and a server that never answers delays a start by up to
30 seconds.
