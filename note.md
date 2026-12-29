# A chat no longer gets stuck for good on two rare occasions

**A program that computes without an end now always stops.** When the model works in code mode, it writes a small
program. If that program held a certain kind of regular expression, the chat froze: it did not answer, Stop did
nothing, and after a restart it froze again, because the program was run once more. One line was enough:

```js
return /^(a+)+$/.test('a'.repeat(60) + 'b')
```

There are more ways to split 60 letters into groups than anyone could wait for, and the engine tried them all in one
go, without a look at the clock. Now each step of a regular expression counts as a step of the program, and a program
has 250 million of them between two calls. The model hears "It computed for too long without a call, so it was
stopped" and can write a better program. The chat goes on.

Measured in a release build on a busy machine:

| Program | Before | Now |
| --- | --- | --- |
| The line above | no end | stopped after 1.5 s |
| Cutting the spaces off the end of 200,000 spaces | 104 s | stopped after 3 s |
| Counting the words of a 1.8 MB log | 0.13 s | 0.17 s |
| Reading six fields from each of its 20,000 lines | 0.05 to 0.07 s | 0.06 to 0.08 s |

What stays: a regular expression can remember a lot while it runs, outside the limit on a program's memory. A simple
one on 1 MB of text took about 100 MB for that moment.

The count is in our fork of PsychoScript, the JavaScript engine of code mode, together with a small patch to the crate
that matches regular expressions there. A very slow regular expression that used to end after 2 to 5 seconds is now
stopped too.

**A chat stays open when attnx goes back to an earlier release.** attnx writes down why a run failed, as one of a few
kinds. A release that met a kind it did not know refused the whole chat. From this release on it leaves the unknown
kind out and keeps the sentence that says what went wrong. So a later release can add a kind, and taking that release
back does not lock anybody out. The first one to come is "the provider is unavailable".
