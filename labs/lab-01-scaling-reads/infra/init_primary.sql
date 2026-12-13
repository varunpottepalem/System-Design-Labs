CREATE TABLE IF NOT EXISTS items (
    id BIGSERIAL PRIMARY KEY,
    category VARCHAR(64) NOT NULL,
    popularity INT NOT NULL,
    title TEXT NOT NULL,
    description TEXT NOT NULL,
    version INT NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Seed 100,000 rows so sequential scan vs composite B-Tree index scan shows a clear gap.
INSERT INTO items (category, popularity, title, description)
SELECT
    (ARRAY['electronics', 'books', 'clothing', 'home', 'sports', 'toys', 'music', 'games'])[1 + (g % 8)],
    (g * 37) % 10000,
    'Item #' || g,
    'Catalog payload description for item ' || g || ' designed for read-scaling benchmarks.'
FROM generate_series(1, 100000) AS g;

-- Composite B-Tree index tailored for: WHERE category = ? ORDER BY popularity DESC LIMIT ?
CREATE INDEX IF NOT EXISTS idx_items_cat_pop ON items (category, popularity DESC);
ANALYZE items;
