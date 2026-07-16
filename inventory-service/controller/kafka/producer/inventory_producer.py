"""
CONTROLLER / KAFKA / PRODUCER — publishes results to the 'inventory' topic.
"""
import json

from aiokafka import AIOKafkaProducer
from pydantic import BaseModel

from config import INVENTORY_TOPIC, KAFKA_BOOTSTRAP

_producer: AIOKafkaProducer | None = None


async def start() -> None:
    global _producer
    _producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await _producer.start()


async def stop() -> None:
    if _producer is not None:
        await _producer.stop()


async def publish_stock_result(result: BaseModel) -> None:
    """Send a STOCK_RESERVED or STOCK_FAILED event to the 'inventory' topic."""
    payload = json.dumps(result.model_dump()).encode("utf-8")
    await _producer.send_and_wait(INVENTORY_TOPIC, payload)
