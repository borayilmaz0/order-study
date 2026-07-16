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
from repository import invoice_repo


@asynccontextmanager
async def lifespan(app: FastAPI):
    await invoice_repo.connect()
    await invoice_producer.start()
    task = asyncio.create_task(inventory_consumer.run())
    yield
    task.cancel()
    await invoice_producer.stop()
    await invoice_repo.disconnect()


app = FastAPI(title="Invoice Service", lifespan=lifespan)
app.include_router(router)
