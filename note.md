# attnx says when a provider is unavailable

When a model gives no answer, attnx tells the program around it why: a refused key, a used-up limit, no credit, or a
model that is not offered. One common reason was missing. If the provider could not be reached, or broke off its answer
each time, attnx sent only a general error. From 0.1.11 on it says `unavailable`:

```json
{"kind": "end", "end": "modelError", "failure": {"kind": "unavailable"}, "detail": "... Connection refused ..."}
```

attnx still asks up to four times before it gives up, which takes about 14 seconds when nobody answers. It asks only
once if the provider wants more than a minute of patience.

attn's Chat shows the same as before for now, because attn does not know this reason yet. It can then say "The provider
is unavailable right now".

A provider can also report a rate limit in the middle of an answer. That is now told as a limit, as it already was when
the limit came at the start.

This comes one version after 0.1.10 on purpose. If 0.1.11 is taken back, chats return to 0.1.10, which opens a chat with
a reason that it does not know. Earlier versions refused such a chat.
