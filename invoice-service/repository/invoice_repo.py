"""
REPOSITORY layer — invoice persistence (Postgres via asyncpg).

The running invoice number comes from a Postgres SEQUENCE (invoice_seq), and the
order_id UNIQUE constraint gives us DB-level idempotency.

save_with_outbox writes the invoice AND its outbox event in a SINGLE transaction
— either both land or neither does, so the DB and the event stream stay in sync.
"""
import json
from datetime import datetime, timezone

import asyncpg

from models.invoice import Invoice
from repository import db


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
    found = await db.pool().fetchval(
        "SELECT 1 FROM invoices WHERE order_id = $1", order_id
    )
    return found is not None


async def next_invoice_number() -> str:
    """Pull the next value from the sequence and format it as INV-YYYY-000001."""
    n = await db.pool().fetchval("SELECT nextval('invoice_seq')")
    year = datetime.now(timezone.utc).year
    return f"INV-{year}-{n:06d}"


async def save_with_outbox(
    invoice: Invoice,
    issued_at: datetime,
    *,
    topic: str,
    event_type: str,
    payload: dict,
) -> None:
    """
    Insert the invoice AND an outbox row atomically. If the process dies right
    after this commit, the event is safe in the outbox and the relay will still
    publish it — no lost INVOICE_CREATED.
    """
    async with db.pool().acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """
                INSERT INTO invoices
                    (invoice_number, order_id, customer, product_id, quantity,
                     unit_price, net_amount, vat_amount, total_amount, issued_at)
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
            await conn.execute(
                """
                INSERT INTO outbox (aggregate_type, aggregate_id, event_type, topic, payload)
                VALUES ('invoice', $1, $2, $3, $4::jsonb)
                """,
                invoice.order_id,
                event_type,
                topic,
                json.dumps(payload),
            )


async def get(order_id: str) -> Invoice | None:
    row = await db.pool().fetchrow(
        "SELECT * FROM invoices WHERE order_id = $1", order_id
    )
    return _to_invoice(row) if row else None


async def list_all() -> list[Invoice]:
    rows = await db.pool().fetch("SELECT * FROM invoices ORDER BY issued_at")
    return [_to_invoice(r) for r in rows]


async def count() -> int:
    return await db.pool().fetchval("SELECT count(*) FROM invoices")
