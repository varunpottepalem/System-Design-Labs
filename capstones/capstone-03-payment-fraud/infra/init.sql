CREATE TABLE IF NOT EXISTS accounts (
    account_id    TEXT PRIMARY KEY,
    balance_cents BIGINT NOT NULL CHECK (balance_cents >= 0),
    version       BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS transfers (
    tx_id           TEXT PRIMARY KEY,
    from_account    TEXT NOT NULL,
    to_account      TEXT NOT NULL,
    amount_cents    BIGINT NOT NULL CHECK (amount_cents > 0),
    clearing_mode   TEXT NOT NULL DEFAULT 'NORMAL',
    status          TEXT NOT NULL, -- 'AUTHORIZED' | 'SETTLED' | 'COMPENSATED'
    idempotency_key TEXT UNIQUE NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id    BIGSERIAL PRIMARY KEY,
    tx_id       TEXT NOT NULL,
    account_id  TEXT NOT NULL REFERENCES accounts(account_id),
    delta_cents BIGINT NOT NULL,
    kind        TEXT NOT NULL, -- 'TRANSFER' | 'COMPENSATION'
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id   TEXT PRIMARY KEY,
    topic      TEXT NOT NULL,
    payload    JSONB NOT NULL,
    published  BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpub
    ON outbox_events (created_at) WHERE published = FALSE;
