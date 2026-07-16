-- invoice_db schema
-- A sequence backs the running invoice number (survives restarts, unlike the
-- old in-memory counter).
CREATE SEQUENCE IF NOT EXISTS invoice_seq START 1;

CREATE TABLE IF NOT EXISTS invoices (
    invoice_number TEXT PRIMARY KEY,
    order_id       TEXT UNIQUE NOT NULL,   -- UNIQUE gives us DB-level idempotency
    customer       TEXT NOT NULL,
    product_id     TEXT NOT NULL,
    quantity       INTEGER NOT NULL,
    unit_price     NUMERIC(10, 2) NOT NULL,
    net_amount     NUMERIC(12, 2) NOT NULL,
    vat_amount     NUMERIC(12, 2) NOT NULL,
    total_amount   NUMERIC(12, 2) NOT NULL,
    issued_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
