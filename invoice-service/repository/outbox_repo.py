"""
REPOSITORY layer — outbox access for the relay.

Reads unpublished rows (oldest first, so events keep their order) and stamps
them published once the relay has sent them to Kafka.
"""
import asyncpg

from repository import db


async def fetch_unpublished(limit: int = 100) -> list[asyncpg.Record]:
    return await db.pool().fetch(
        """
        SELECT id, topic, event_type, payload
        FROM outbox
        WHERE published_at IS NULL
        ORDER BY id
        LIMIT $1
        """,
        limit,
    )


async def mark_published(outbox_id: int) -> None:
    await db.pool().execute(
        "UPDATE outbox SET published_at = now() WHERE id = $1", outbox_id
    )


async def unpublished_count() -> int:
    return await db.pool().fetchval(
        "SELECT count(*) FROM outbox WHERE published_at IS NULL"
    )
