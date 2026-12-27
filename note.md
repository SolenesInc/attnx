# Release 0.1.8

A program that runs `attnx serve` can now go back in a session, and ask the model something that stays out of the conversation.

- **Go back:** `open` with `after` and `fork` starts a new conversation in the same file, from that position on. `open` with `conversation` returns to an earlier one.
- **Ask beside:** `askBeside` brings one answer and what it used. attnx stores neither the question nor the answer.
- **Lost:** `lost` comes for any conversation or position that the session does not hold, and names it.

**For attn:** the protocol version stays 1. attn moves to this release by itself. Its setting `chat_go_back_enabled` is off by default, so nobody sees a new control until it is turned on.

**Tried live** from attn on OpenCode Go, with the owner's yes: one chat, 9 calls of DeepSeek V4.1 Flash.

| Call | Input tokens | From the cache |
|---|---|---|
| First turn after going back | 12395 | 99.1% |
| The summary, asked beside the conversation | 12721 | 96.6% |
| First turn after bringing the turns back | 12475 | 98.5% |

After going back, the model did not know the code word from the turns that left. After bringing them back, it did.

**To take it back:** mark the release as a pre-release. attn then returns to 0.1.7.
