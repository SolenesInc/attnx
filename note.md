# attnx works with Claude too

A key in `ANTHROPIC_API_KEY` or in `OPENAI_API_KEY` is enough. `attnx models` lists the models of both providers, and a session that names none starts with one that has a key.

| Model | Sums up the older part of a conversation before |
| --- | --- |
| Claude Opus 5.6, Fable 5.2, Sonnet 5.6 | 872,000 tokens, which leaves room for the longest answer |
| Claude Haiku 5.5 | 100,000 tokens, because a longer request costs five times as much |

- What changes in the setup, such as a skill or a tool, goes to Claude as a message at the place where it changed. So Anthropic's cache and Claude's earlier thinking still hold.
- A refusal by one of Anthropic's safety classifiers ends the run with an error that says so. attnx does not ask another model instead.
- Checked against recorded and written answers of the API. No run on a real key yet.
