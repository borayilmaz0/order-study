"""
CONTROLLER / KAFKA / CONSUMER — listens to the 'inventory' topic.

Reacts ONLY to STOCK_RESERVED (no invoice is issued if stock failed — makes
sense, right?). Asks the service to build the invoice and, if one was created,
publishes INVOICE_CREATED via the producer.

Note: we don't produce the price here; it flowed in via events starting from
Order, through Inventory, all the way to here (event enrichment).
"""
import json

from aiokafka import AIOKafkaConsumer

from config import INVENTORY_TOPIC, KAFKA_BOOTSTRAP
from controller.kafka.producer import invoice_producer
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

            await invoice_producer.publish_invoice_created(invoice)
            print(
                f"[invoice-service] Invoice issued: {invoice.invoice_number} "
                f"(order {invoice.order_id}, total {invoice.total_amount} TL)"
            )
    finally:
        await consumer.stop()
