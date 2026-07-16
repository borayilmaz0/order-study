"""
MODEL layer — the event bodies produced by the Inventory service.

There are two outcomes: stock reserved (enriched) or not enough stock.
No business logic here, just the shape of the data.
"""
from pydantic import BaseModel


class OrderCreatedEvent(BaseModel):
    """
    INBOUND event we expect on the 'orders' topic. Used to VALIDATE a message
    before we touch any stock — if a field is missing or the wrong type, the
    ValidationError is raised here (before the atomic decrement), so a poison
    message can be dead-lettered without half-processing it.
    """
    event_type: str
    order_id: str
    product_id: str
    quantity: int
    unit_price: float
    customer: str


class StockReservedEvent(BaseModel):
    """Stock reserved successfully. Price/customer carried on for Invoice."""
    event_type: str = "STOCK_RESERVED"
    order_id: str
    product_id: str
    quantity: int
    unit_price: float   # came from Order (enrichment)
    customer: str       # came from Order (enrichment)
    remaining_stock: int


class StockFailedEvent(BaseModel):
    """Not enough stock; the order will be cancelled."""
    event_type: str = "STOCK_FAILED"
    order_id: str
    product_id: str
    reason: str
