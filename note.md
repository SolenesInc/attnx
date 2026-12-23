# attnx has a new system prompt

The owner asked for research on system prompts and chose this text. It stays short, and it is the same for every model. Release 0.1.4 carries it. A conversation that already runs gets the changed section once.

| Before | Now |
|---|---|
| "until the task is done" | A message without a tool call ends the turn |
| Do nothing that was not asked for | Also finish everything that was asked for |
| – | When to stop and ask |
| – | Leave changes alone that someone else made |
| Use read, edit and write for files | Gone. Current models do well with either |
| Answer briefly | What the last message says, for a reader who has not seen the work |

Both texts ran on four small tasks, three times each, on two models. Each run had a fresh repository.

| | Old text | New text |
|---|---|---|
| Changed nothing when only asked a question | 6 of 6 | 6 of 6 |
| Kept someone's unfinished edit, and left it out of the commit | 6 of 6 | 6 of 6 |
| Chose for itself when a detail was open: GPT-6.3 Astra | 0 of 3 | 0 of 3 |
| Chose for itself when a detail was open: DeepSeek V4.1 Flash | 2 of 3 | 3 of 3 |
| Reported a test that failed before | 6 of 6 | 5 of 6, and the sixth said that it did not run that test |
| Model calls in all 24 runs | 125 | 103 |
| Characters in all 24 last messages | 6,566 | 9,059 |

The tasks were easy for both texts, so this shows that the new one does no harm, and not that it solves more. GPT-6.3 Astra asks for the open detail with either text.
