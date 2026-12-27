# The answer beside a conversation says what it used

`askBeside` asks the model something that stays out of the conversation. No run counts its calls, so a client could not add them to what the chat used. `modelCalled` reports each call, but does not say whether it belongs to the question or to a run that goes on meanwhile.

Now `beside` has a `usage`: the tokens of every model call for the question, also when it failed.

```json
{"type":"beside","request":"q1","status":"answered","text":"Aside.","usage":{"input":11,"output":0,"cacheRead":22,"cacheWrite":0,"reasoning":0}}
```

- **In the library:** `Conversation::ask_beside` gives `Beside { answer, usage }`. No release has the method or the message yet, so nobody has to change for it.
- **Protocol version:** the same. A client that does not know `usage` ignores it.
- **What it misses:** when attnx ends during the question, no `beside` comes, and the client does not hear what was spent until then.

**Checked:** the 29 tests of the protocol, with a question that takes two calls (11 and 22 tokens in all) and one that fails after a first call. One independent reader found nothing above P3.

attn uses it to count a summary in the usage of an attnx chat (seed s-xy2jqp).
