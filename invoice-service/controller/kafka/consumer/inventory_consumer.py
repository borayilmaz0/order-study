"""
CONTROLLER / KAFKA / CONSUMER — listens to the 'inventory' topic.

Reacts ONLY to STOCK_RESERVED (no invoice is issued if stock failed — makes
sense, right?). Asks the service to create the invoice; the service writes the
invoice AND its INVOICE_CREATED event to the outbox in one transaction. The
outbox relay does the actual Kafka publish — so this consumer does NOT publish.

Note: we don't produce the price here; it flowed in via events starting from
Order, through Inventory, all the way to here (event enrichment).
"""
import json

from aiokafka import AIOKafkaConsumer

from config import INVENTORY_TOPIC, KAFKA_BOOTSTRAP
from service import invoice_service


async def run() -> None:
    consumer = AIOKafkaConsumer(
        INVENTORY_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="invoice-service",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
    )
    await consumer.start()
    print(f"[invoice-service] listening on '{INVENTORY_TOPIC}' (STOCK_RESERVED only)...")
    try:
        async for msg in consumer:
            event = msg.value
            # We only invoice confirmed orders:
            if event.get("event_type") != "STOCK_RESERVED":
                continue

            invoice = await invoice_service.create_invoice(event)
            if invoice is None:
                continue  # already invoiced (idempotency)

            # No direct publish here — the invoice + outbox row were written
            # atomically; the relay will publish INVOICE_CREATED.
            print(
                f"[invoice-service] Invoice written (+outbox): {invoice.invoice_number} "
                f"(order {invoice.order_id}, total {invoice.total_amount} TL)"
            )
    finally:
        await consumer.stop()
