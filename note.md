GPT-6.3 Astra can now work in persistent mode when attnx runs on a ChatGPT plan. Choose it as an effort, as in `attnx run --model openai/gpt-6.3-astra --effort persistent "…"`, or in the model picker of attn.

In this mode the model goes on until it finds nothing more to complete, improve or check, instead of stopping at the first result that works. A large task can take hours and a large part of the plan. The mode does not widen what the model may do: it still leaves out what nobody asked for, and still asks before it destroys something.

```mermaid
flowchart LR
  E[effort: persistent] --> R[the request says "disabled" in place of an effort]
  E --> P[the prompt says to go on until nothing is left to improve]
  R --> A[GPT-6.3 Astra on the plan]
  P --> A
```

- Another effort ends the mode, and the model is told so.
- An API key does not offer it. OpenAI documents another form for keys, with a clock that a plan refuses.
- Two small tasks on a plan ended by themselves after 28 and 33 seconds. A long task is still to come.
