A chat no longer stops at the limit of its model while a summary is written. attnx writes the summary beside the work, some time before the chat needs it, and puts it in place between two model calls. This is version 0.1.9.

When a chat gets too long, a summary takes the place of its older part. Until now the run stopped for that. In one long chat this took 50 of 319 working minutes.

```mermaid
sequenceDiagram
  participant R as Run
  participant S as Summary
  participant M as Model
  R->>M: next call, 60,000 tokens before the limit
  R->>S: start
  S->>M: the same conversation, and a request for a summary
  M-->>R: answer, and the work goes on
  M-->>S: summary, which waits
  R->>M: more calls
  Note over R: The chat reaches the limit
  S-->>R: put in place, without a model call
  R->>M: next call, with the summary and all that came after its start
```

In that chat, 99% of all minutes of work added fewer than 60,000 tokens, so the summary has about a minute. A small window starts at three quarters of its limit instead. The finished summary waits until the limit, so the provider's cache serves the chat until then.

What happens when it does not go to plan:

| Case | What attnx does |
| --- | --- |
| The run reaches the limit first | It waits for the rest, and shows the compaction as before |
| attnx is killed | The next start writes the unfinished summary again. A finished one is kept |
| You stop the run | The summary goes on, and the next run uses it |
| You go back to an earlier message | The new conversation writes its own |
| You ask for `/compact` | The one beside the work is dropped |
| It fails twice, or while the run waits for it | The run has one written as before, and says why if that fails too |
| You change to another model and much more is added | A new one is written if it would leave less |

The model now also knows its running commands after a summary. attnx adds a list of them, as they are at that moment, also after `/compact`:

```
These commands still run in the background. A message comes when one ends.
- 2847: `npm run dev`, output in /tmp/attnx-output-2847
```

A summary alone was not enough for smaller models: asked to stop all running commands, GPT-6 Luna stopped the right ones in 2 of 12 tries without the list, and in 9 of 12 with it.

There is one cost. A summary that has not ended when attnx closes starts again next time. So a program that opens a long chat for one short answer at a time, as `attnx run` does, can pay for that request more than once.

You can go back to 0.1.8. It does not know the new kind of work, so a run that was waiting for a summary goes on after at most a minute and writes one as it always did. This was tried with the 0.1.8 program, and 0.1.9 then opened the same chat again.
