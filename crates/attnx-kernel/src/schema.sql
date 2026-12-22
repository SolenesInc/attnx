CREATE TABLE session (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    schema INTEGER NOT NULL,
    next_id INTEGER NOT NULL,
    next_seq INTEGER NOT NULL
) STRICT;
CREATE TABLE record_ids (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL
) STRICT;
CREATE TABLE conversations (
    id INTEGER PRIMARY KEY,
    owner_conversation INTEGER,
    owner_task INTEGER,
    record TEXT NOT NULL
) STRICT;
CREATE INDEX conversations_by_owner_conversation
    ON conversations (owner_conversation, id);
CREATE INDEX conversations_by_owner_task ON conversations (owner_task, id);
CREATE TABLE entries (
    id INTEGER PRIMARY KEY,
    conversation INTEGER NOT NULL,
    head INTEGER,
    commit_seq INTEGER NOT NULL,
    record TEXT NOT NULL
) STRICT;
CREATE INDEX entries_by_conversation ON entries (conversation, id);
CREATE INDEX heads_by_conversation ON entries (conversation, id)
    WHERE head IS NOT NULL;
CREATE TABLE tasks (
    id INTEGER PRIMARY KEY,
    conversation INTEGER NOT NULL,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    abort_requested INTEGER NOT NULL,
    background INTEGER NOT NULL,
    record TEXT NOT NULL
) STRICT;
CREATE INDEX tasks_by_status ON tasks (status, id);
CREATE INDEX tasks_by_conversation ON tasks (conversation, id);
CREATE INDEX tasks_by_kind ON tasks (kind, id);
CREATE TABLE submissions (
    id INTEGER PRIMARY KEY,
    conversation INTEGER NOT NULL,
    request TEXT,
    status TEXT NOT NULL,
    record TEXT NOT NULL
) STRICT;
CREATE INDEX submissions_by_request ON submissions (conversation, request);
CREATE INDEX submissions_by_conversation ON submissions (conversation, id);
CREATE INDEX submissions_by_status ON submissions (status, id);
CREATE TABLE documents (
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    key TEXT,
    scope TEXT NOT NULL,
    owner INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    retired_at INTEGER,
    record TEXT NOT NULL
) STRICT;
CREATE INDEX documents_by_address ON documents (kind, scope, owner, key, created_at);
CREATE INDEX documents_by_scope ON documents (scope, owner, id);
CREATE TABLE document_contents (
    document INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    is_base INTEGER NOT NULL,
    version INTEGER NOT NULL,
    content TEXT NOT NULL,
    PRIMARY KEY (document, seq)
) STRICT;
CREATE INDEX document_bases ON document_contents (document, seq) WHERE is_base = 1;
