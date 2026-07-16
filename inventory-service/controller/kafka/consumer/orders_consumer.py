"""
CONTROLLER / KAFKA / CONSUMER — listens to the 'orders' topic.

For each ORDER_CREATED: ask the service for the stock decision -> publish the
result to the 'inventory' topic via the producer. The consume -> service ->
produce flow lives here.
"""
import json

from aiokafka import AIOKafkaConsumer

from config import KAFKA_BOOTSTRAP, ORDERS_TOPIC
from controller.kafka.producer import inventory_producer
from models.inventory import StockReservedEvent
from service import inventory_service


async def run() -> None:
    consumer = AIOKafkaConsumer(
        ORDERS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="inventory-service",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
    )
    await consumer.start()
    print(f"[inventory-service] listening on '{ORDERS_TOPIC}'...")
    try:
        async for msg in consumer:
            event = msg.value
            if event.get("event_type") != "ORDER_CREATED":
                continue

            result = await inventory_service.reserve(event)
            await inventory_producer.publish_stock_result(result)

            if isinstance(result, StockReservedEvent):
                print(
                    f"[inventory-service] Stock reserved: "
                    f"{result.order_id} ({result.product_id})"
                )
            else:
                print(
                    f"[inventory-service] Stock UNAVAILABLE: "
                    f"{result.order_id} ({result.product_id})"
                )
    finally:
        await consumer.stop()
