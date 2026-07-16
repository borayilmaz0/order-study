"""
CONTROLLER / KAFKA / PRODUCER — replays a dead letter's payload back onto its
original topic, so the owning service gets another chance to process it.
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


async def republish(topic: str, payload: str) -> None:
    """Send the stored payload (text) back to the given topic as bytes."""
    await _producer.send_and_wait(topic, payload.encode("utf-8"))
