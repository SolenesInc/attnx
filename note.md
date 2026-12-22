# Compact a conversation that grows too long

**What changes.** A long conversation no longer ends with the provider's "too long" error. A summary takes the
place of its older part, and about 20,000 tokens at its end stay. It happens before a request over the model's
`compactAt` (272,000 tokens for OpenAI, above which the whole request costs twice as much), after a request that
the provider found too long, and on the new `compact` command.

**How it was checked.** The gate; 11 new tests through the public API, with crashes and aborts in the middle of a
summary; 700 random histories in which a client that reconnects must see what a new one sees; and the release
build against a local stand-in for OpenAI, with `kill -9` while the summary was written.

**Review.** One adversarial read of the commit. It found no lost, doubled or stuck message. Two findings are fixed
with tests: the parts of the system prompt could change order after a summary, and a summary that was tried again
still showed as waiting.

**Risk.** The stored formats only gain optional fields. A session that has a compaction cannot be opened by an
older build. No live model has written a summary yet.
