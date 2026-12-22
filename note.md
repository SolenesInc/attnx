A host can now watch a document as it changes, for example an answer that streams in.

- `Session::watch` answers with the document at once, and then each time it has changed. It shows only what is stored, so a client never sees state that a crash takes back.
- `Session::show` is the exception, on purpose. It changes a document for those who watch it and leaves the storing to the next commit that opens the document. Streamed text then costs no write for each word, and a crash loses only the text since the last commit.

One adversarial reader attacked it. Two of the findings lost data: a commit that only read a shown document could store less than it held, and closing the session could swallow the last change. Both are fixed with tests.

The agent loop is the first user (seed s-9gsh1a).
