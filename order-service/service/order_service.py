"""
SERVICE layer — order business rules.

This layer does NOT know about Kafka or SQL. It uses the models and delegates
persistence to the repository. Publishing/consuming events is the controller
layer's job (controller/kafka/...).
"""
import uuid

from models.order import CreateOrderRequest, Order, OrderStatus
from repository import order_repo


async def create_order(req: CreateOrderRequest) -> Order:
    """
    Build a new order record and persist it as PENDING.
    Publishing the event is done by the calling controller.
    """
    order = Order(
        order_id=str(uuid.uuid4())[:8],
        product_id=req.product_id,
        quantity=req.quantity,
        unit_price=req.unit_price,
        customer=req.customer,
    )
    await order_repo.insert(order)
    return order


async def apply_stock_result(order_id: str, event_type: str) -> Order | None:
    """
    Update the order status based on the stock result from Inventory.
    Returns None for an unknown order or an event we don't act on.
    """
    if event_type == "STOCK_RESERVED":
        status = OrderStatus.CONFIRMED
    elif event_type == "STOCK_FAILED":
        status = OrderStatus.CANCELLED
    else:
        return None

    return await order_repo.update_status(order_id, status)


async def get_order(order_id: str) -> Order | None:
    """Return the current state of an order, or None if it doesn't exist."""
    return await order_repo.get(order_id)


async def list_orders() -> list[Order]:
    """Return all orders."""
    return await order_repo.list_all()
