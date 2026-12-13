CREATE TABLE IF NOT EXISTS short_links (
    id BIGINT PRIMARY KEY,
    short_code VARCHAR(32) UNIQUE NOT NULL,
    long_url TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_short_links_expires
    ON short_links (expires_at) WHERE expires_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS idempotency_keys (
    tenant_id TEXT NOT NULL,
    idem_key TEXT NOT NULL,
    response_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, idem_key)
);
