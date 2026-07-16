"""
=====================================================================
 INVENTORY SERVICE  (FastAPI) — application entry / wiring
=====================================================================
Role:
  - CONSUMER -> listens for ORDER_CREATED on 'orders'      (controller/kafka/consumer)
  - business  -> decides whether enough stock is available (service)
  - PRODUCER -> emits STOCK_RESERVED/FAILED on 'inventory' (controller/kafka/producer)

This service exposes no real HTTP work; it talks purely over events.
(FastAPI is still used for the health check + lifecycle management.)
"""
import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI

from controller.api import router
from controller.kafka.consumer import orders_consumer
from controller.kafka.producer import dlq_producer, inventory_producer
from repository import stock_repo


@asynccontextmanager
async def lifespan(app: FastAPI):
    await stock_repo.connect()
    await inventory_producer.start()
    await dlq_producer.start()
    task = asyncio.create_task(orders_consumer.run())
    yield
    task.cancel()
    await inventory_producer.stop()
    await dlq_producer.stop()
    await stock_repo.disconnect()


app = FastAPI(title="Inventory Service", lifespan=lifespan)
app.include_router(router)
