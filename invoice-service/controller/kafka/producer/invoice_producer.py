"""
CONTROLLER / KAFKA / PRODUCER — publishes events to Kafka.

With the outbox pattern, business code no longer publishes directly. The outbox
relay calls publish() with the payload it read from the outbox table.
"""
from aiokafka import AIOKafkaProducer

from config import KAFKA_BOOTSTRAP

_producer: AIOKafkaProducer | None = None


async def start() -> None:
    global _producer
    _producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await _producer.start()


async def stop() -> None:
    if _producer is not None:
        await _producer.stop()


async def publish(topic: str, payload: str) -> None:
    """Publish a already-serialized JSON payload (from the outbox) to a topic."""
    await _producer.send_and_wait(topic, payload.encode("utf-8"))
