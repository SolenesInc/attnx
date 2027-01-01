attnx now takes its durable kernel from a repository of its own, [tireless](https://github.com/SolenesInc/tireless). Nothing changes for anyone who uses attnx: the same chats open, what is stored is the same, and there is no new release.

The kernel is the part that stores a session and goes on with its work after a crash. attn's own chats run on it as well, so a change for one of the two had to go through the other's repository. Now both pin a commit of tireless, and each moves its pin when it is ready.

```mermaid
flowchart LR
  subgraph before [Before]
    attn1[attn's chats] -->|pins a commit| repo1
    subgraph repo1 [attnx repository]
      agent1[agent, tools, protocol] --> kernel1[kernel and SQLite]
    end
  end
  subgraph after [After]
    attn2[attn's chats] -.->|next| tireless
    agent2[attnx: agent, tools, protocol] -->|pins a commit| tireless[tireless: kernel and SQLite]
  end
```

The names changed with the move:

| In attnx before | In tireless |
| --- | --- |
| `attnx-kernel` | `tireless` |
| `attnx-sqlite` | `tireless-sqlite` |
| `attnx-storage-tests` | `tireless-storage-tests` |

The price is a second landing: a fix in the kernel lands in tireless first, and reaches attnx when its pin moves.

The kernel's tests went along, and so did its comparison with pi-durable. The test in a Durable Object is split. tireless stores entries and tasks there and kills the process, and attnx does the same to a program that a model wrote.

One text changed. When `attnx run` meets a session from a newer version, it now says "this program" where it said "this attnx". `attnx serve` has its own text and still names attnx.
