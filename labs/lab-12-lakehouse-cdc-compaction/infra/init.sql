CREATE TABLE IF NOT EXISTS products (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    category TEXT NOT NULL,
    price_cents INT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS cdc_changelog (
    lsn BIGSERIAL PRIMARY KEY,
    op CHAR(1) NOT NULL,
    row_id TEXT NOT NULL,
    payload JSONB NOT NULL,
    captured_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION fn_capture_products_cdc() RETURNS TRIGGER AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        INSERT INTO cdc_changelog (op, row_id, payload)
        VALUES ('D', OLD.id, row_to_json(OLD)::jsonb);
        RETURN OLD;
    ELSIF TG_OP = 'UPDATE' THEN
        INSERT INTO cdc_changelog (op, row_id, payload)
        VALUES ('U', NEW.id, row_to_json(NEW)::jsonb);
        RETURN NEW;
    ELSE
        INSERT INTO cdc_changelog (op, row_id, payload)
        VALUES ('I', NEW.id, row_to_json(NEW)::jsonb);
        RETURN NEW;
    END IF;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_products_cdc ON products;
CREATE TRIGGER trg_products_cdc
AFTER INSERT OR UPDATE OR DELETE ON products
FOR EACH ROW EXECUTE FUNCTION fn_capture_products_cdc();
