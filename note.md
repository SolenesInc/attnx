Code mode's programs can no longer use up the memory of the machine.

The engine measured what a program can still reach, but collected garbage by the number of values. A loop that made and dropped 1 MB of text each turn passed 16 GB, and the limit of 5 seconds came more than 10 seconds late.

`SolenesInc/psychoscript` is a fork of PsychoScript 0.10.3 that also collects by bytes, in loops, callbacks and recursion:

| Endless program | Before | Now |
| --- | --- | --- |
| `text.toUpperCase()` with 1 MB, in a loop | more than 16 GB after 18 s | 41 MB, stopped after 5.3 s |
| the same in the comparator of a sort | more than 4 GB | 46 MB, stopped after 5.1 s |
| `text.split(',')` into 100,000 parts | a false error about too many strings | 161 MB, stopped after 5.1 s |

attnx goes back to a release of the engine once one has a fix. This landing also publishes attnx 0.1.1.
