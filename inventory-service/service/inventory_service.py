"""
SERVICE layer — stock business rules.

Decides whether to reserve stock for an ORDER_CREATED event by delegating the
atomic update to the repository. It does NOT know about Kafka; it just returns
the result (as a model) and the controller does the publishing.
"""
from models.inventory import StockFailedEvent, StockReservedEvent
from repository import stock_repo


async def snapshot() -> dict[str, int]:
    """Current stock levels, for the health check."""
    return await stock_repo.snapshot()


async def reserve(event: dict) -> StockReservedEvent | StockFailedEvent:
    """
    Try to reserve stock for an ORDER_CREATED event.
    On success returns STOCK_RESERVED (with the remaining stock); otherwise
    STOCK_FAILED with the reason.
    """
    order_id = event["order_id"]
    product_id = event["product_id"]
    quantity = event["quantity"]

    remaining = await stock_repo.reserve(product_id, quantity)

    if remaining is not None:
        # carry unit_price and customer on to the Invoice service (enrichment)
        return StockReservedEvent(
            order_id=order_id,
            product_id=product_id,
            quantity=quantity,
            unit_price=event["unit_price"],   # came from Order
            customer=event["customer"],       # came from Order
            remaining_stock=remaining,
        )

    available = await stock_repo.available(product_id)
    return StockFailedEvent(
        order_id=order_id,
        product_id=product_id,
        reason=f"Not enough stock (available: {available}, requested: {quantity})",
    )
