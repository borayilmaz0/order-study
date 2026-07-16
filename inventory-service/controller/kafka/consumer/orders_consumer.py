"""
CONTROLLER / KAFKA / CONSUMER — listens to the 'orders' topic.

Failure handling, two distinct paths:
  * POISON (bad JSON / failed validation): the message will never succeed, so
    it goes STRAIGHT to the DLQ, and we commit past it. The breaker is untouched.
  * TRANSIENT (the DB dependency is down): the message is fine, so we do NOT
    dead-letter it. We record a breaker failure and seek back so the message is
    reprocessed later. Once CB_FAILURE_THRESHOLD failures pile up the breaker
    OPENs and this loop PAUSES (instead of dead-lettering healthy orders) until
    the dependency recovers via a HALF_OPEN probe.

Offsets are committed manually (enable_auto_commit=False) so an uncommitted
transient failure is safely reprocessed; a poison message is committed away.
"""
import asyncio
import json

from aiokafka import AIOKafkaConsumer, TopicPartition
from pydantic import ValidationError

from config import (
    CB_FAILURE_THRESHOLD,
    CB_POLL_INTERVAL,
    CB_RESET_TIMEOUT,
    DB_OP_TIMEOUT,
    KAFKA_BOOTSTRAP,
    ORDERS_TOPIC,
    TRANSIENT_BACKOFF,
)
from controller.kafka.consumer.circuit_breaker import CircuitBreaker
from controller.kafka.producer import dlq_producer, inventory_producer
from models.inventory import OrderCreatedEvent, StockReservedEvent
from service import inventory_service

# One breaker for this consumer's DB dependency.
_breaker = CircuitBreaker(
    failure_threshold=CB_FAILURE_THRESHOLD,
    reset_timeout=CB_RESET_TIMEOUT,
)


class PoisonError(Exception):
    """A message that can never be processed (bad JSON / failed validation)."""


async def _attempt(raw: bytes) -> str:
    """
    Process one raw message. Returns "handled" or "ignored".
    Raises PoisonError for bad input; lets transient (DB/Kafka) errors propagate.
    """
    # --- Phase 1: parse + validate. Failures here are POISON (message's fault). ---
    try:
        event = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise PoisonError(f"invalid JSON: {e}") from e

    if not isinstance(event, dict) or event.get("event_type") != "ORDER_CREATED":
        return "ignored"  # not for us — neither poison nor work

    try:
        order = OrderCreatedEvent(**event)
    except ValidationError as e:
        raise PoisonError(f"validation failed: {e}") from e

    # --- Phase 2: side effects. Failures here are TRANSIENT (dependency's fault). ---
    # NOTE: dual-write caveat — if the DB decrement succeeds but the Kafka publish
    # then fails transiently, reprocessing would decrement again. Out of scope for
    # this study (our outage test kills the DB, so reserve() fails before any write).
    #
    # wait_for makes a hung dependency fail FAST (TimeoutError -> transient), which
    # is what lets the breaker actually trip when the DB is unreachable.
    result = await asyncio.wait_for(
        inventory_service.reserve(order.model_dump()), timeout=DB_OP_TIMEOUT
    )
    await asyncio.wait_for(
        inventory_producer.publish_stock_result(result), timeout=DB_OP_TIMEOUT
    )

    if isinstance(result, StockReservedEvent):
        print(f"[inventory-service] Stock reserved: {result.order_id} ({result.product_id})")
    else:
        print(f"[inventory-service] Stock UNAVAILABLE: {result.order_id} ({result.product_id})")
    return "handled"


async def run() -> None:
    consumer = AIOKafkaConsumer(
        ORDERS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="inventory-service",
        auto_offset_reset="earliest",
        enable_auto_commit=False,   # we commit manually after success / DLQ
    )
    await consumer.start()
    print(f"[inventory-service] listening on '{ORDERS_TOPIC}'...")
    try:
        while True:
            # 1) If the breaker is OPEN, pause — do NOT pull or dead-letter.
            if not _breaker.allow():
                wait = _breaker.seconds_until_half_open()
                print(
                    f"[inventory-service] 🔌 breaker OPEN — pausing ~{wait:.0f}s "
                    f"(healthy orders are NOT dead-lettered)"
                )
                await asyncio.sleep(CB_POLL_INTERVAL)
                continue

            # 2) Fetch one message (breaker is CLOSED or HALF_OPEN probe).
            msg = await consumer.getone()

            try:
                await _attempt(msg.value)
            except PoisonError as e:
                # Bad message -> DLQ immediately, then commit past it.
                await dlq_producer.publish_dead_letter(
                    source_topic=ORDERS_TOPIC,
                    partition=msg.partition,
                    offset=msg.offset,
                    error=repr(e),
                    payload=msg.value,
                    retry_count=0,
                )
                await consumer.commit()
                print(f"[inventory-service] ☠️  poison at offset {msg.offset} -> DLQ: {e}")
                continue
            except Exception as e:  # noqa: BLE001 — transient: dependency is down
                _breaker.record_failure()
                # Rewind so this healthy message is reprocessed after recovery.
                # NOTE: seek() is synchronous in aiokafka — do NOT await it.
                consumer.seek(TopicPartition(msg.topic, msg.partition), msg.offset)
                print(
                    f"[inventory-service] ⚠️  transient failure "
                    f"(breaker={_breaker.state}, fails={_breaker.failures}) "
                    f"at offset {msg.offset}: {e!r}"
                )
                await asyncio.sleep(TRANSIENT_BACKOFF)
                continue

            # 3) Success -> close the breaker and commit.
            if _breaker.state != CircuitBreaker.CLOSED:
                print("[inventory-service] ✅ breaker recovered -> CLOSED")
            _breaker.record_success()
            await consumer.commit()
    finally:
        await consumer.stop()
