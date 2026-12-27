A program that opens an attnx session can now always tell whether the session is gone or the attnx is too old.

Since [the last landing](https://land-feed.caketroll.cloud/SolenesInc/attnx/41b1044), one session file can hold several conversations: going back to an earlier message starts a new one beside the old one. When the program opens one of them and the file no longer holds it, attnx answers `lost`, and the program starts over with a new session. Until now this answer came only for the first conversation. For any other one, attnx just refused, so a chat that had gone back and then lost its file would have been refused at every message. After `lost`, the program opens the session with neither a position nor a conversation, which starts it over.

`lost` now also names the conversation:

```json
{"type": "lost", "conversation": 40, "after": 12}
```

An older attnx cannot open a second conversation, and says `lost` about it without a name, although the file still holds it. So the program reads the two answers like this:

| Answer | What it means | What the program does |
| --- | --- | --- |
| `lost` with `conversation` | the file does not hold it | starts a new session |
| `lost` without it, after asking for another conversation | this attnx is too old | keeps the session, and says that attnx needs an update |

attn will use this when a person goes back in one of its attnx chats. No release has the two commands yet.
