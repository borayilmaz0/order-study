"""
CONTROLLER / API layer — REST endpoints.

Job: take the HTTP request -> delegate to the service -> publish an event via
the producer when needed -> return the response. Business rules do NOT live
here, they live in the service layer.
"""
from fastapi import APIRouter, Depends, HTTPException

from controller.api.rate_limit import rate_limit
from controller.kafka.producer import order_producer
from models.order import CreateOrderRequest, Order
from service import order_service

router = APIRouter()


@router.post(
    "/orders",
    response_model=Order,
    status_code=201,
    dependencies=[Depends(rate_limit)],
)
async def create_order(req: CreateOrderRequest):
    """
    Create a new order and publish an ORDER_CREATED event.
    Note: returns PENDING immediately WITHOUT waiting for the stock check.
    Confirmation/cancellation arrives later, asynchronously, over Kafka.
    """
    order = await order_service.create_order(req)
    await order_producer.publish_order_created(order)
    print(f"[order-service] ORDER_CREATED published: {order.order_id}")
    return order


@router.get("/orders/{order_id}", response_model=Order)
async def get_order(order_id: str):
    """Query the current state of an order (PENDING -> CONFIRMED/CANCELLED)."""
    order = await order_service.get_order(order_id)
    if order is None:
        raise HTTPException(status_code=404, detail="order not found")
    return order


@router.get("/orders")
async def list_orders():
    """List all orders."""
    return await order_service.list_orders()


@router.get("/")
async def health():
    return {"service": "order-service", "status": "up"}
