CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS doc_chunks (
    chunk_id SERIAL PRIMARY KEY,
    doc_title TEXT NOT NULL,
    content TEXT NOT NULL,
    acl_groups TEXT[] NOT NULL,
    embedding VECTOR(32) NOT NULL,
    fts TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', content)) STORED
);

CREATE INDEX IF NOT EXISTS idx_doc_chunks_acl ON doc_chunks USING GIN (acl_groups);
CREATE INDEX IF NOT EXISTS idx_doc_chunks_fts ON doc_chunks USING GIN (fts);

CREATE TABLE IF NOT EXISTS agent_runs (
    run_id TEXT NOT NULL,
    step_idx INT NOT NULL,
    state_json JSONB NOT NULL,
    tool_calls INT NOT NULL DEFAULT 0,
    tokens_spent INT NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    PRIMARY KEY (run_id, step_idx)
);

CREATE TABLE IF NOT EXISTS preference_pairs (
    pair_id SERIAL PRIMARY KEY,
    prompt TEXT NOT NULL,
    chosen_model TEXT NOT NULL,
    chosen_reply TEXT NOT NULL,
    rejected_reply TEXT NOT NULL,
    reason TEXT NOT NULL
);
