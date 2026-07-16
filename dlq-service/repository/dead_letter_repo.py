"""
REPOSITORY layer — dead-letter persistence (Postgres via asyncpg).
"""
from datetime import datetime

import asyncpg

from config import DATABASE_URL
from models.dead_letter import DeadLetter

_pool: asyncpg.Pool | None = None


async def connect() -> None:
    global _pool
    _pool = await asyncpg.create_pool(DATABASE_URL)


async def disconnect() -> None:
    if _pool is not None:
        await _pool.close()


def _to_dead_letter(row: asyncpg.Record) -> DeadLetter:
    failed = row["failed_at"]
    return DeadLetter(
        id=row["id"],
        source_service=row["source_service"],
        source_topic=row["source_topic"],
        kafka_partition=row["kafka_partition"],
        kafka_offset=row["kafka_offset"],
        error=row["error"],
        payload=row["payload"],
        retry_count=row["retry_count"],
        status=row["status"],
        failed_at=failed.isoformat() if isinstance(failed, datetime) else str(failed),
    )


async def insert(envelope: dict) -> None:
    """Persist an inbound dead-letter envelope (dict from the Kafka message)."""
    failed_at = envelope.get("failed_at")
    failed_dt = (
        datetime.fromisoformat(failed_at)
        if isinstance(failed_at, str)
        else datetime.now()
    )
    await _pool.execute(
        """
        INSERT INTO dead_letters
            (source_service, source_topic, kafka_partition, kafka_offset,
             error, payload, retry_count, status, failed_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, 'DEAD', $8)
        """,
        envelope.get("source_service", "unknown"),
        envelope.get("source_topic", "unknown"),
        envelope.get("kafka_partition"),
        envelope.get("kafka_offset"),
        envelope.get("error", ""),
        envelope.get("payload", ""),
        int(envelope.get("retry_count", 0)),
        failed_dt,
    )


async def list_all(status: str | None = None) -> list[DeadLetter]:
    if status is None:
        rows = await _pool.fetch("SELECT * FROM dead_letters ORDER BY id DESC")
    else:
        rows = await _pool.fetch(
            "SELECT * FROM dead_letters WHERE status = $1 ORDER BY id DESC", status
        )
    return [_to_dead_letter(r) for r in rows]


async def get(dead_letter_id: int) -> DeadLetter | None:
    row = await _pool.fetchrow(
        "SELECT * FROM dead_letters WHERE id = $1", dead_letter_id
    )
    return _to_dead_letter(row) if row else None


async def mark_retried(dead_letter_id: int) -> DeadLetter | None:
    row = await _pool.fetchrow(
        "UPDATE dead_letters SET status = 'RETRIED' WHERE id = $1 RETURNING *",
        dead_letter_id,
    )
    return _to_dead_letter(row) if row else None
