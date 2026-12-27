A program that drives `attnx serve` can now let a person go back to an earlier message, and can ask the model something beside the conversation. attn will use both in its attnx chats. Nothing changes for a program that does not ask for them, and this landing makes no release.

## Go back

`open` takes `fork` with a position. attnx then starts a new conversation in the same session file. The model knows what came before that position and nothing of what came later. The earlier conversation stays whole, so the program can open it again by its number.

```mermaid
flowchart LR
  subgraph F[one session file]
    M1[message 1] --> A1[answer 1] --> M2[message 2] --> A2[answer 2]
    A1 --> M3[another message 2] --> A3[its answer]
  end
  C1[conversation 1] -.-> A2
  C2[conversation 2, a fork] -.-> A3
```

```json
{"type": "open", "protocol": 1, "conversation": 1, "after": 12, "fork": true, "setup": {…}}
{"type": "opened", "protocol": 1, "conversation": 40, "models": […]}
```

A fork sends the same cache key and the same first messages as the conversation it came from, so the provider can answer from its cache. That is tested with a scripted model. How much a real provider then reads from its cache is not measured yet.

Only one conversation works at a time. Opening one stops the others, with their commands in the background. A model that had started such a command was told that a message would come when it ends. So attnx now tells it, in each conversation that knows of the command, that it does not run any more.

## Ask beside the conversation

```mermaid
sequenceDiagram
  participant P as Program
  participant X as attnx
  participant M as Model
  P->>X: askBeside "What did we try?"
  X->>M: the whole conversation, and the question
  M-->>X: the answer
  X-->>P: beside, answered
  Note over X: nothing is stored
```

The request keeps the tools, because the provider's cache holds nothing without them, but none runs. A model that calls one is refused, and gives up after three answers.

## Older versions

`opened` now names the conversation. An older attnx leaves that out and always opens the first conversation, so a program that asked for another one can tell, and must end it. The stored form of a session has not changed.
