A compaction now asks for its summary at the end of the conversation itself. Before, it sent the model a separate transcript. The run still waits for the summary. A later landing changes that.

When a chat gets too long, attnx replaces its older part with a summary that the same model writes. What the model reads for that, and what it is asked, are both new:

```mermaid
flowchart LR
  subgraph Before
    A[Older part of the chat] --> B[Transcript, 2,000 characters of each tool result]
    B --> C[Request that no provider has cached]
  end
  subgraph Now
    D[The chat as it was last sent, with its tools] --> E[One message more: write the summary]
    E --> F[Request that the provider reads from its cache]
  end
```

The provider has just read the chat, so all but the last message comes from its cache. The model also sees whole tool results, where the transcript cut them.

The text that asks is OpenCode's. It has one version for the first summary, and one for the next that drops what is done. The old text had each summary carry on the one before, so in one long chat they grew from 13,304 to 46,916 characters. One trial at two points of that chat gave:

| Characters of the summary | Before | Now |
| --- | --- | --- |
| First point | 46,916 | 17,212 |
| Second point | 44,707 | 10,801 |

What you add to `/compact` still reaches the model, after that text. The tools stay in the request, because the cache holds nothing without them, but none runs: a model that calls one is told to answer in words.

A chat can be too long to send whole. When the provider says so, or its window is full before the summary ends, attnx makes the summary from the transcript, as it did before.
