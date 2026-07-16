"""
CONTROLLER / KAFKA / CONSUMER — listens to the shared 'dead-letters' topic.

Every message here is an envelope (JSON) produced by some other service when it
gave up on a poison message. We just persist it via the service layer.

Note: this consumer is deliberately forgiving — if an envelope is itself
malformed we log and skip it, because the DLQ must never become a place that
crashes. (We control the producers, so envelopes should always be valid JSON.)
"""
import json

from aiokafka import AIOKafkaConsumer

from config import DEAD_LETTERS_TOPIC, KAFKA_BOOTSTRAP
from service import dlq_service


async def run() -> None:
    consumer = AIOKafkaConsumer(
        DEAD_LETTERS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="dlq-service",
        auto_offset_reset="earliest",
    )
    await consumer.start()
    print(f"[dlq-service] listening on '{DEAD_LETTERS_TOPIC}'...")
    try:
        async for msg in consumer:
            try:
                envelope = json.loads(msg.value.decode("utf-8"))
                await dlq_service.record(envelope)
                print(
                    f"[dlq-service] ☠️  stored dead letter from "
                    f"{envelope.get('source_service')} "
                    f"(topic {envelope.get('source_topic')}, "
                    f"offset {envelope.get('kafka_offset')})"
                )
            except Exception as e:  # noqa: BLE001 — DLQ must not crash on bad input
                print(f"[dlq-service] could not store envelope: {e!r}")
    finally:
        await consumer.stop()
