# Stops an MCP test from waiting for ever

The Linux gate of ab83d05 hung in `a_program_gets_parsed_and_uncut_mcp_results_up_to_one_mib` until CI ended it after 20 minutes. The fault is in the test; attnx itself does not change.

The test waited for `mcpReady` and then for the idle status, and the first wait throws away what it passes over. MCP servers connect beside the session, so the two messages come in either order. When idle came first, the test waited for ever, before it had asked its question. Now it goes on after `mcpReady` and reads the second request to the model, which exists only once the program has ended.

On one and two busy cores the old test hung in 5 of 400 runs, exactly those where idle came first. The fixed test hung in none of 400. The CI log does not show the messages, so that CI hung for this reason is inferred from the same test and symptom.

Review: the Orchestrator of this work read the change and cleared it.
