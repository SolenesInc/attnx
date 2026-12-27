A program can now keep its own sessions in attnx's storage core, `attnx-kernel`, without a side effect on the rest of its JSON.

Before, depending on the core switched on an option of the JSON library that keeps the keys of an object in the order in which they were added. Cargo switches an option on for the whole program, so all other JSON of that program changed its order too. attn hit this while it tried the core for its chats: the settings that it gives Claude Code came out in another order.

Only the part that talks to model providers needs that order. A provider's cache holds only while a request repeats its bytes. That part, `attnx-models`, now asks for the option itself, so attnx sends and stores what it did before.

The core never promised an order of keys, and one line in it used the option for speed. That line now works both ways. The gate tests the core and its SQLite file once more without the option, because the tests of the whole workspace always have it.

No release comes with this. A program that wants it points at this commit.
