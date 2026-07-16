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

-- Transactional OUTBOX: an event is written in the SAME transaction as the
-- invoice, so the DB state and the outgoing event can never diverge. A relay
-- publishes unpublished rows to Kafka and stamps published_at.
CREATE TABLE IF NOT EXISTS outbox (
    id             BIGSERIAL PRIMARY KEY,
    aggregate_type TEXT NOT NULL,           -- e.g. 'invoice'
    aggregate_id   TEXT NOT NULL,           -- e.g. the order_id
    event_type     TEXT NOT NULL,           -- e.g. 'INVOICE_CREATED'
    topic          TEXT NOT NULL,           -- destination Kafka topic
    payload        JSONB NOT NULL,          -- the event body to publish
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ              -- NULL until the relay sends it
);

-- Partial index so the relay's "find unpublished" scan stays cheap.
CREATE INDEX IF NOT EXISTS outbox_unpublished_idx
    ON outbox (id) WHERE published_at IS NULL;
