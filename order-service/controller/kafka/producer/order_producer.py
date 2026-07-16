"""
CONTROLLER / KAFKA / PRODUCER — publishes events to the 'orders' topic.

This module owns the AIOKafkaProducer instance lifecycle (start/stop) and the
typed publish functions, so the business layer never sees Kafka.
"""
import json

from aiokafka import AIOKafkaProducer

from config import KAFKA_BOOTSTRAP, ORDERS_TOPIC
from models.order import Order

_producer: AIOKafkaProducer | None = None


async def start() -> None:
    """Start the producer on app startup (called by lifespan)."""
    global _producer
    _producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await _producer.start()


async def stop() -> None:
    """Clean up the producer on app shutdown."""
    if _producer is not None:
        await _producer.stop()


async def publish_order_created(order: Order) -> None:
    """
    Publish ORDER_CREATED to the 'orders' topic.
    NOTE: we also put unit_price and customer in the event. Downstream services
    (Inventory, Invoice) will need this data -> "event enrichment".
    """
    event = {
        "event_type": "ORDER_CREATED",
        "order_id": order.order_id,
        "product_id": order.product_id,
        "quantity": order.quantity,
        "unit_price": order.unit_price,
        "customer": order.customer,
    }
    await _producer.send_and_wait(ORDERS_TOPIC, json.dumps(event).encode("utf-8"))
