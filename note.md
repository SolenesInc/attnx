attnx can now run durable tasks: work that goes on after a crash, a restart or an abort.

```
pending -> running -> done | failed | aborted | faulted
            |   ^
            v   |  a wake: time, a signal, or the tasks it waited for
     sleeping / waiting
```

A task runs one phase at a time and stores its next step in a commit. After a crash, the next
process repeats only the phase that was cut off. A task can own other tasks, and it ends after them.

- **Two kinds of host.** A process that lives on calls `Runner::serve`. A host that sleeps between
  requests, such as a Durable Object, calls `Runner::drive`, which returns when to wake it.
- **Compared with pi-durable.** The same scripted sessions run through both, and their stored records
  match. The differences on purpose are in `docs/pi-durable.md`.
- **Killed on purpose.** A process that is killed at every step of a grouped write leaves a prefix of
  its commits, and no caller hears of a commit that was lost. The gate also kills a Durable Object
  five times while a task runs.
- **Speed.** With 32 conversations and 4 ms for each storage call, attnx finishes 606 runs a second
  and pi-durable 382 on the same machine.
- **Trade-off.** An abort drops the running phase where it waits, instead of asking it to stop. A
  phase must therefore keep what matters in commits, not in local variables.

Three adversarial reviews found 34 defects in the scheduler. Those that a real host can reach are
fixed, each with a regression test. A random model test of 30,000 sessions and 600,000 tasks then
found nothing more. One slow case is left as it is: 1,000 callers that each wait for another
conversation to become idle cost 4 seconds of CPU.

Nothing uses tasks yet. The agent loop comes next.
