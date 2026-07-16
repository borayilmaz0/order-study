"""
CONTROLLER / KAFKA / CONSUMER — listens to the 'inventory' topic.

A consumer loop that runs in the background. It delegates incoming
STOCK_RESERVED / STOCK_FAILED events to the service layer, where the rules live.
"""
import json

from aiokafka import AIOKafkaConsumer

from config import INVENTORY_TOPIC, KAFKA_BOOTSTRAP
from service import order_service


async def run() -> None:
    """
    Update the matching order's status based on events from the 'inventory'
    topic. Runs for the app's lifetime (as an asyncio task).
    """
    consumer = AIOKafkaConsumer(
        INVENTORY_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="order-service",              # consumer group name
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",          # read from the start (handy while learning)
    )
    await consumer.start()
    print(f"[order-service] listening on '{INVENTORY_TOPIC}'...")
    try:
        async for msg in consumer:
            event = msg.value
            order_id = event.get("order_id")
            event_type = event.get("event_type")

            order = await order_service.apply_stock_result(order_id, event_type)
            if order is None:
                continue  # not ours / unknown order

            print(f"[order-service] Order {order_id} -> {order.status.value}")
    finally:
        await consumer.stop()
