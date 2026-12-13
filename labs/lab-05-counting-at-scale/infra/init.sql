CREATE TABLE IF NOT EXISTS single_counter (
    metric_id TEXT PRIMARY KEY,
    count BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sharded_counters (
    metric_id TEXT NOT NULL,
    shard_id INT NOT NULL,
    count BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (metric_id, shard_id)
);
