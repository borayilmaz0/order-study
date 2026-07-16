"""
CONTROLLER / KAFKA / CONSUMER — listens to the 'orders' topic.
"""
import asyncio
import json

from aiokafka import AIOKafkaConsumer

from config import (
    DLQ_MAX_RETRIES,
    DLQ_RETRY_BACKOFF,
    KAFKA_BOOTSTRAP,
    ORDERS_TOPIC,
)
from controller.kafka.producer import dlq_producer, inventory_producer
from models.inventory import OrderCreatedEvent, StockReservedEvent
from service import inventory_service


async def _handle(raw: bytes) -> None:
    """Process a single raw message. Raises on any failure (parse/validate/process)."""
    event = json.loads(raw.decode("utf-8"))          # -> JSONDecodeError if not JSON
    if not isinstance(event, dict) or event.get("event_type") != "ORDER_CREATED":
        return  # not for us; silently ignore (not an error)

    order = OrderCreatedEvent(**event)               # -> ValidationError if malformed

    # From here on we cause side effects (stock decrement); validation already passed.
    result = await inventory_service.reserve(order.model_dump())
    await inventory_producer.publish_stock_result(result)

    if isinstance(result, StockReservedEvent):
        print(f"[inventory-service] Stock reserved: {result.order_id} ({result.product_id})")
    else:
        print(f"[inventory-service] Stock UNAVAILABLE: {result.order_id} ({result.product_id})")


async def _process_with_retries(raw: bytes) -> None:
    """Try _handle up to DLQ_MAX_RETRIES times; re-raise the last error if all fail."""
    last_error: Exception | None = None
    for attempt in range(1, DLQ_MAX_RETRIES + 1):
        try:
            await _handle(raw)
            return
        except Exception as e:  # noqa: BLE001 — we classify by dead-lettering, not by type
            last_error = e
            print(
                f"[inventory-service] processing failed "
                f"(attempt {attempt}/{DLQ_MAX_RETRIES}): {e!r}"
            )
            if attempt < DLQ_MAX_RETRIES:
                await asyncio.sleep(DLQ_RETRY_BACKOFF * attempt)
    assert last_error is not None
    raise last_error


async def run() -> None:
    consumer = AIOKafkaConsumer(
        ORDERS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="inventory-service",
        auto_offset_reset="earliest",
        # no value_deserializer on purpose -> msg.value is raw bytes
    )
    await consumer.start()
    print(f"[inventory-service] listening on '{ORDERS_TOPIC}'...")
    try:
        async for msg in consumer:
            try:
                await _process_with_retries(msg.value)
            except Exception as e:  # noqa: BLE001 — route anything unrecoverable to the DLQ
                await dlq_producer.publish_dead_letter(
                    source_topic=ORDERS_TOPIC,
                    partition=msg.partition,
                    offset=msg.offset,
                    error=repr(e),
                    payload=msg.value,
                    retry_count=DLQ_MAX_RETRIES,
                )
                print(
                    f"[inventory-service] ☠️  dead-lettered offset {msg.offset}: {e!r}"
                )
    finally:
        await consumer.stop()