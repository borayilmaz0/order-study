"""
SERVICE layer — invoice business rules.

Computes a VAT-inclusive invoice from a STOCK_RESERVED event and persists it via
the repository. It does NOT know about Kafka; the controller consumes the event
and publishes the result.
"""
from datetime import datetime, timezone

from config import INVOICES_TOPIC, VAT_RATE
from models.invoice import Invoice
from repository import invoice_repo


async def create_invoice(event: dict) -> Invoice | None:
    """
    Issue an invoice for a STOCK_RESERVED event, writing the invoice and its
    INVOICE_CREATED outbox event in one transaction. The relay publishes it.
    Returns None if this order was already invoiced (idempotency).
    """
    order_id = event["order_id"]

    # Don't invoice the same order twice
    if await invoice_repo.exists(order_id):
        return None

    quantity = event["quantity"]
    unit_price = event["unit_price"]

    net = round(quantity * unit_price, 2)
    vat = round(net * VAT_RATE, 2)
    total = round(net + vat, 2)

    issued_at = datetime.now(timezone.utc)
    invoice = Invoice(
        invoice_number=await invoice_repo.next_invoice_number(),
        order_id=order_id,
        customer=event["customer"],
        product_id=event["product_id"],
        quantity=quantity,
        unit_price=unit_price,
        net_amount=net,
        vat_amount=vat,
        total_amount=total,
        issued_at=issued_at.isoformat(),
    )

    # Atomic: the invoice row and the INVOICE_CREATED event land together.
    event_payload = {"event_type": "INVOICE_CREATED", **invoice.model_dump()}
    await invoice_repo.save_with_outbox(
        invoice,
        issued_at,
        topic=INVOICES_TOPIC,
        event_type="INVOICE_CREATED",
        payload=event_payload,
    )
    return invoice


async def get_invoice(order_id: str) -> Invoice | None:
    """Get the invoice for a given order, or None if not found."""
    return await invoice_repo.get(order_id)


async def list_invoices() -> list[Invoice]:
    """List all issued invoices."""
    return await invoice_repo.list_all()


async def count() -> int:
    """Number of issued invoices (for the health check)."""
    return await invoice_repo.count()
