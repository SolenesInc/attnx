# A command can run in the background and report its end

A build that takes minutes no longer holds up the conversation. The model sets `background` on a call of
bash, gets a number and the file with the output at once, and a message when the command ends. The tool
`stop` ends it. Under `attnx run` nothing changes.

**Before:** `bash {"command": "cargo test"}` → the run waits until the tests end.

**After:** `bash {"command": "cargo test", "background": true}` → "The command runs in the background as 11.
Its output goes to /tmp/attnx-Ab12.log." The run ends. Later a run starts with "bash has ended, which ran
in the background as 11. The command ended with exit code 1. Its output is in /tmp/attnx-Ab12.log."

What to look at: `Tool::go_on` in `crates/attnx-agent/src/tool.rs` and `end` in `runs.rs`, which decide
who hears of an end after a crash, a stop or a failed run.

Checked: a client that crashes, reconnects and stops at random moments sees what a new client sees, over
12,000 seeds on the first version of this commit and 20 in the gate. Each rule fails a test when it is
taken out. One adversarial read found that output was lost when a command opens `/dev/stderr`, and that a
failed run held the end back. Both are fixed here with a test each.

Known and left: a client has no command to stop one, only the model does. An end that a crash caused does
not name the output file again.
