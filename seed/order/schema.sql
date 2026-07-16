-- order_db schema
CREATE TABLE IF NOT EXISTS orders (
    order_id   TEXT PRIMARY KEY,
    product_id TEXT NOT NULL,
    quantity   INTEGER NOT NULL,
    unit_price NUMERIC(10, 2) NOT NULL,
    customer   TEXT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'PENDING',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
