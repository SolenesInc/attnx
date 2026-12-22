# attnx hears your AGENTS.md and your skills

The agent worked by its own short prompt only. Now it also gets what you and the project tell every agent:

| What | Of you | Of the project, in each folder from the one with `.git` down to yours |
| --- | --- | --- |
| Instructions | `~/.agents/AGENTS.md`, or else `~/.claude/CLAUDE.md` | `AGENTS.md`, or else `CLAUDE.md` |
| Skills | `~/.agents/skills/NAME/SKILL.md` | `.agents/skills/NAME/SKILL.md` |

It hears the name and the description of a skill, and reads the rest itself when it needs it.

**How OpenAI gets it.** The setup no longer goes into the `instructions` field. OpenAI bills that field in full
with each request from GPT-6.2 on, and with older models a change of it made the whole conversation uncached.
Now the setup is the first message, and a change, such as an edited `AGENTS.md`, is a new message at the end:

```
developer  <task> <environment> <agents-md> <skills>     stays as it is, so it stays in the cache
user       ...
assistant  ...
developer  From here on, this is <agents-md>: ...         only when it changed
```

The files are read again before each model call. With three instruction files and more than 40 skills, a whole
`attnx run` against a local service takes 28 ms.

For clients of `attnx serve`: the number at the start of an item's ID is higher in a later run. This was so
already, and now it is a promise with a test.
