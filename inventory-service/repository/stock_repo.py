"""
REPOSITORY layer — stock persistence (Postgres via asyncpg).

The reserve() query is the interesting bit: it decrements stock ATOMICALLY and
only if there's enough, so two concurrent orders can't oversell.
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


async def reserve(product_id: str, quantity: int) -> int | None:
    """
    Try to reserve `quantity` of `product_id` in a single atomic statement.
    Returns the remaining stock on success, or None if there wasn't enough.
    """
    row = await _pool.fetchrow(
        """
        UPDATE stock
        SET quantity = quantity - $2
        WHERE product_id = $1 AND quantity >= $2
        RETURNING quantity
        """,
        product_id,
        quantity,
    )
    return row["quantity"] if row else None


async def available(product_id: str) -> int:
    """Current quantity for a product (0 if unknown) — used for the fail reason."""
    value = await _pool.fetchval(
        "SELECT quantity FROM stock WHERE product_id = $1", product_id
    )
    return value if value is not None else 0


async def snapshot() -> dict[str, int]:
    """A copy of the whole stock table, for the health check."""
    rows = await _pool.fetch("SELECT product_id, quantity FROM stock ORDER BY product_id")
    return {r["product_id"]: r["quantity"] for r in rows}
