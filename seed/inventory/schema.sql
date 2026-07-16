-- inventory_db schema
CREATE TABLE IF NOT EXISTS stock (
    product_id TEXT PRIMARY KEY,
    quantity   INTEGER NOT NULL CHECK (quantity >= 0)
);
