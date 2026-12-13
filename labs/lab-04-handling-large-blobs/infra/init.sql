CREATE TABLE IF NOT EXISTS media_assets (
    id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    filename TEXT NOT NULL,
    bucket TEXT NOT NULL,
    object_key TEXT NOT NULL,
    upload_id TEXT NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    size_bytes BIGINT NOT NULL DEFAULT 0,
    renditions_json JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS upload_parts (
    asset_id TEXT NOT NULL REFERENCES media_assets(id) ON DELETE CASCADE,
    part_number INT NOT NULL,
    etag TEXT NOT NULL,
    size_bytes INT NOT NULL,
    PRIMARY KEY (asset_id, part_number)
);
