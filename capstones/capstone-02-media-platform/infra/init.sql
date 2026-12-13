CREATE TABLE IF NOT EXISTS media_assets (
    media_id      TEXT PRIMARY KEY,
    owner_id      TEXT NOT NULL,
    title         TEXT NOT NULL,
    tags          TEXT[] NOT NULL DEFAULT '{}',
    raw_s3_key    TEXT NOT NULL,
    status        TEXT NOT NULL,
    variants_json JSONB NOT NULL DEFAULT '{}',
    fts           TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', title)) STORED,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_media_fts ON media_assets USING GIN (fts);
