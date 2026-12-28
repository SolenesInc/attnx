After a compaction, attnx now reports about how large the chat really is.

A compaction puts a summary in the place of the older part of a chat. attnx then says how many tokens the
chat takes up, which attn shows. It used to start from the provider's exact count and subtract an estimate
of what had gone. That estimate was too high, so the result was too low, at worst by more than half.

Now it adds up what the model will read next: the instructions and tools, the summary, and the messages
that stay.

| The 15 compactions of one long chat | Before | Now |
| --- | --- | --- |
| Mean error against the provider's next count | 17% | 5% |
| Worst error | 57% too low | 17% too high |

Measured by replaying a copy of the chat with a script that follows both rules, not with a new chat.

The estimate also takes 3.85 bytes for a token instead of 3.5, because that is what the chat had. The same
rate decides how much a compaction leaves as it is, so that part grows from 70,000 to 77,000 bytes. Text of
another kind, or another model, can have another rate.
