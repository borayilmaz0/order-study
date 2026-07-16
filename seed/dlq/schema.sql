-- dlq_db schema — one row per message that could not be processed.
CREATE TABLE IF NOT EXISTS dead_letters (
    id              BIGSERIAL PRIMARY KEY,
    source_service  TEXT NOT NULL,          -- who failed (e.g. inventory-service)
    source_topic    TEXT NOT NULL,          -- topic the poison message came from
    kafka_partition INTEGER,                -- original partition (for reference)
    kafka_offset    BIGINT,                 -- original offset (for reference)
    error           TEXT NOT NULL,          -- the exception that finally killed it
    payload         TEXT NOT NULL,          -- the raw original message (as text)
    retry_count     INTEGER NOT NULL,       -- attempts made before dead-lettering
    status          TEXT NOT NULL DEFAULT 'DEAD',   -- DEAD | RETRIED
    failed_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
