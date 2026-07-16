"""
=====================================================================
 INVOICE SERVICE  (FastAPI) — application entry / wiring
=====================================================================
Role:
  - CONSUMER -> listens to 'inventory', reacts to STOCK_RESERVED  (controller/kafka/consumer)
  - business  -> computes a VAT-inclusive invoice                  (service)
  - PRODUCER -> emits INVOICE_CREATED on 'invoices'               (controller/kafka/producer)
  - REST      -> a small API to view issued invoices              (controller/api)

This service knows about no other service — it just listens to a topic.
"""
import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI

from controller.api import router
from controller.kafka.consumer import inventory_consumer
from controller.kafka.producer import invoice_producer
from controller.outbox import relay as outbox_relay
from repository import db


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.connect()
    await invoice_producer.start()
    consumer_task = asyncio.create_task(inventory_consumer.run())
    relay_task = asyncio.create_task(outbox_relay.run())
    yield
    consumer_task.cancel()
    relay_task.cancel()
    await invoice_producer.stop()
    await db.disconnect()


app = FastAPI(title="Invoice Service", lifespan=lifespan)
app.include_router(router)
