"""
REPOSITORY layer — all order persistence (Postgres via asyncpg).

Owns the connection pool and turns rows into Order models. The service layer
calls these functions and never writes SQL itself.
"""
import asyncpg

from config import DATABASE_URL
from models.order import Order, OrderStatus

_pool: asyncpg.Pool | None = None


async def connect() -> None:
    """Open the connection pool on startup (called by lifespan)."""
    global _pool
    _pool = await asyncpg.create_pool(DATABASE_URL)


async def disconnect() -> None:
    """Close the pool on shutdown."""
    if _pool is not None:
        await _pool.close()


def _to_order(row: asyncpg.Record) -> Order:
    return Order(
        order_id=row["order_id"],
        product_id=row["product_id"],
        quantity=row["quantity"],
        unit_price=float(row["unit_price"]),
        customer=row["customer"],
        status=OrderStatus(row["status"]),
    )


async def insert(order: Order) -> None:
    await _pool.execute(
        """
        INSERT INTO orders (order_id, product_id, quantity, unit_price, customer, status)
        VALUES ($1, $2, $3, $4, $5, $6)
        """,
        order.order_id,
        order.product_id,
        order.quantity,
        order.unit_price,
        order.customer,
        order.status.value,
    )


async def update_status(order_id: str, status: OrderStatus) -> Order | None:
    """Set an order's status; returns the updated row, or None if not found."""
    row = await _pool.fetchrow(
        "UPDATE orders SET status = $2 WHERE order_id = $1 RETURNING *",
        order_id,
        status.value,
    )
    return _to_order(row) if row else None


async def get(order_id: str) -> Order | None:
    row = await _pool.fetchrow("SELECT * FROM orders WHERE order_id = $1", order_id)
    return _to_order(row) if row else None


async def list_all() -> list[Order]:
    rows = await _pool.fetch("SELECT * FROM orders ORDER BY created_at")
    return [_to_order(r) for r in rows]
