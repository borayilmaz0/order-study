"""
CONTROLLER / KAFKA / PRODUCER — publishes INVOICE_CREATED to 'invoices'.
"""
import json

from aiokafka import AIOKafkaProducer

from config import INVOICES_TOPIC, KAFKA_BOOTSTRAP
from models.invoice import Invoice

_producer: AIOKafkaProducer | None = None


async def start() -> None:
    global _producer
    _producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await _producer.start()


async def stop() -> None:
    if _producer is not None:
        await _producer.stop()


async def publish_invoice_created(invoice: Invoice) -> None:
    """Publish INVOICE_CREATED to the 'invoices' topic."""
    event = {"event_type": "INVOICE_CREATED", **invoice.model_dump()}
    await _producer.send_and_wait(INVOICES_TOPIC, json.dumps(event).encode("utf-8"))
