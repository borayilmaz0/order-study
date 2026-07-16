"""
REPOSITORY — shared asyncpg connection pool.

Both invoice_repo and outbox_repo use this single pool so that an invoice and
its outbox row can be written inside ONE transaction (that's the whole point of
the outbox pattern).
"""
import asyncpg

from config import DATABASE_URL

_pool: asyncpg.Pool | None = None


async def connect() -> None:
    global _pool
    _pool = await asyncpg.create_pool(DATABASE_URL)


async def disconnect() -> None:
    if _pool is not None:
        await _pool.close()


def pool() -> asyncpg.Pool:
    assert _pool is not None, "db pool not initialised (call connect() first)"
    return _pool
