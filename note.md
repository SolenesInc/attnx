Attnx can now run on an OpenCode key, and it learns its models from a list that it can refresh.

```console
$ attnx run --model opencode-go/deepseek-v4.1-flash "Which word does a.txt name?"
$ attnx models --all      # every model, without the network
$ attnx refresh           # asks for new models
{"changed":true,"failed":{}}
```

Until now the eight models were written by hand, so a new one needed a release. The list now has two sources. models.dev, a public catalog, says what a model can do and what it costs. The provider says which models a key may use. Neither can say where a key is sent: those addresses stay in the source of attnx.

```mermaid
flowchart LR
  D[models.dev: what a model can do] --> C[the list on this machine]
  P[the provider: what a key may use] --> C
  R[the copy in the release] -->|nothing refreshed yet, or by another version| C
  C --> M[attnx models]
  C --> A[a chat]
```

- **OpenCode has two prefixes for one key.** `opencode-go/` is for the Go plan and `opencode/` for the balance. OpenCode is never the model that attnx takes by itself.
- **`attnx models` still names only OpenAI and Claude.** attn shows every model of that command and cannot connect OpenCode yet. `--all` has the rest.
- **Each model call says who paid and what it cost.** An unknown cost is left out. A zero is a real zero, as on the Go plan.
- **A run that cannot go on says why:** the key was refused, a limit is reached and when it ends, the credit is gone, or the model is not offered.
- **A chat keeps its model when the model leaves the list.** The provider decides whether it still answers.

Tried live on the Go plan with DeepSeek V4.1 Flash, Kimi K3.2 Flash and Claude Haiku 5.5: a tool, thinking and an image with each, and one chat that went from Kimi to Claude and back. A call paid from the balance is not tried, because that balance was empty.

A copy of today's attn, with a made-up OpenCode key, finds no OpenCode model in attnx:

![The model picker of attn, with no match for OpenCode](https://land-feed.caketroll.cloud/m/SolenesInc/attnx/d55d56d42722e1c34c1d3310a560a36cb2bf331fc7415421d8d6ba015c1248b8.png)

Attnx wrote this change itself, with GPT-6.3 Astra in persistent mode. Claude reviewed it and found seven faults, which Attnx then fixed.
