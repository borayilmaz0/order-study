"""
MODEL layer — Order service data models (Pydantic).
These models describe both the API request/response shapes and the bodies
of Kafka events. No business logic here, just the shape of the data.
"""
from enum import Enum

from pydantic import BaseModel, Field


class OrderStatus(str, Enum):
    """The states an order can move through."""
    PENDING = "PENDING"       # created, waiting for the stock result
    CONFIRMED = "CONFIRMED"   # stock reserved, order confirmed
    CANCELLED = "CANCELLED"   # not enough stock, order cancelled


class CreateOrderRequest(BaseModel):
    """POST /orders body — sent by the client."""
    product_id: str = Field(..., examples=["kahve-01"])
    quantity: int = Field(..., gt=0, examples=[3])
    unit_price: float = Field(..., gt=0, examples=[45.0])  # unit price (TL)
    customer: str = Field(..., examples=["ahmet"])


class Order(BaseModel):
    """The order record we keep inside the service."""
    order_id: str
    product_id: str
    quantity: int
    unit_price: float
    customer: str
    status: OrderStatus = OrderStatus.PENDING
