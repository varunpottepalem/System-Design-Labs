CREATE TABLE IF NOT EXISTS inventory (
    id INT PRIMARY KEY,
    name TEXT NOT NULL,
    stock INT NOT NULL,
    version INT NOT NULL DEFAULT 1,
    fencing_token BIGINT NOT NULL DEFAULT 0,
    last_writer TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS seat_holds (
    seat_id INT PRIMARY KEY,
    status VARCHAR(16) NOT NULL DEFAULT 'AVAILABLE',
    hold_owner TEXT,
    hold_expires_at TIMESTAMPTZ,
    version INT NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idem_key TEXT PRIMARY KEY,
    request_hash TEXT NOT NULL,
    response_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO seat_holds (seat_id, status) VALUES (101, 'AVAILABLE'), (102, 'AVAILABLE')
ON CONFLICT (seat_id) DO NOTHING;
