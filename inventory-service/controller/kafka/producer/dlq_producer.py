"""
CONTROLLER / KAFKA / PRODUCER — routes poison messages to the shared
'dead-letters' topic as an envelope the dlq-service can store.
"""
import json
from datetime import datetime, timezone

from aiokafka import AIOKafkaProducer

from config import DEAD_LETTERS_TOPIC, KAFKA_BOOTSTRAP

_producer: AIOKafkaProducer | None = None


async def start() -> None:
    global _producer
    _producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await _producer.start()


async def stop() -> None:
    if _producer is not None:
        await _producer.stop()


async def publish_dead_letter(
    *,
    source_topic: str,
    partition: int,
    offset: int,
    error: str,
    payload: bytes,
    retry_count: int,
) -> None:
    """
    Wrap the original (raw) message plus failure metadata in an envelope and
    send it to the dead-letters topic. The payload is decoded as text with
    errors replaced so non-JSON poison is still human-readable in the store.
    """
    envelope = {
        "source_service": "inventory-service",
        "source_topic": source_topic,
        "kafka_partition": partition,
        "kafka_offset": offset,
        "error": error,
        "payload": payload.decode("utf-8", errors="replace"),
        "retry_count": retry_count,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    await _producer.send_and_wait(
        DEAD_LETTERS_TOPIC, json.dumps(envelope).encode("utf-8")
    )
