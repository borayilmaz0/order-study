"""
REPOSITORY layer — invoice persistence (Postgres via asyncpg).

The running invoice number comes from a Postgres SEQUENCE (invoice_seq), and the
order_id UNIQUE constraint gives us DB-level idempotency.
"""
from datetime import datetime, timezone

import asyncpg

from config import DATABASE_URL
from models.invoice import Invoice

_pool: asyncpg.Pool | None = None


async def connect() -> None:
    global _pool
    _pool = await asyncpg.create_pool(DATABASE_URL)


async def disconnect() -> None:
    if _pool is not None:
        await _pool.close()


def _to_invoice(row: asyncpg.Record) -> Invoice:
    issued = row["issued_at"]
    return Invoice(
        invoice_number=row["invoice_number"],
        order_id=row["order_id"],
        customer=row["customer"],
        product_id=row["product_id"],
        quantity=row["quantity"],
        unit_price=float(row["unit_price"]),
        net_amount=float(row["net_amount"]),
        vat_amount=float(row["vat_amount"]),
        total_amount=float(row["total_amount"]),
        issued_at=issued.isoformat() if isinstance(issued, datetime) else str(issued),
    )


async def exists(order_id: str) -> bool:
    """True if this order was already invoiced (idempotency check)."""
    found = await _pool.fetchval(
        "SELECT 1 FROM invoices WHERE order_id = $1", order_id
    )
    return found is not None


async def next_invoice_number() -> str:
    """Pull the next value from the sequence and format it as INV-YYYY-000001."""
    n = await _pool.fetchval("SELECT nextval('invoice_seq')")
    year = datetime.now(timezone.utc).year
    return f"INV-{year}-{n:06d}"


async def insert(invoice: Invoice, issued_at: datetime) -> None:
    await _pool.execute(
        """
        INSERT INTO invoices
            (invoice_number, order_id, customer, product_id, quantity, unit_price,
             net_amount, vat_amount, total_amount, issued_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        """,
        invoice.invoice_number,
        invoice.order_id,
        invoice.customer,
        invoice.product_id,
        invoice.quantity,
        invoice.unit_price,
        invoice.net_amount,
        invoice.vat_amount,
        invoice.total_amount,
        issued_at,
    )


async def get(order_id: str) -> Invoice | None:
    row = await _pool.fetchrow(
        "SELECT * FROM invoices WHERE order_id = $1", order_id
    )
    return _to_invoice(row) if row else None


async def list_all() -> list[Invoice]:
    rows = await _pool.fetch("SELECT * FROM invoices ORDER BY issued_at")
    return [_to_invoice(r) for r in rows]


async def count() -> int:
    return await _pool.fetchval("SELECT count(*) FROM invoices")
