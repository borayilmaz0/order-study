"""
=====================================================================
 ORDER SERVICE  (FastAPI) — application entry / wiring
=====================================================================
Role:
  1) REST API  -> accepts orders via POST /orders        (controller/api)
  2) PRODUCER  -> emits ORDER_CREATED per new order       (controller/kafka/producer)
  3) CONSUMER  -> listens to the 'inventory' topic         (controller/kafka/consumer)

Layers:
  models/     -> data models (Pydantic)
  service/    -> business rules (unaware of Kafka)
  controller/ -> entry points (api + kafka/producer + kafka/consumer)

This file only wires the layers together and manages the lifecycle.
"""
import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI

from controller.api import router
from controller.kafka.consumer import inventory_consumer
from controller.kafka.producer import order_producer
from repository import order_repo


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    On startup: open the DB pool, start the producer, spin up the consumer task;
    on shutdown: clean up. FastAPI's modern lifecycle hook.
    """
    await order_repo.connect()
    await order_producer.start()
    consumer_task = asyncio.create_task(inventory_consumer.run())

    yield  # ---- the app runs here ----

    consumer_task.cancel()
    await order_producer.stop()
    await order_repo.disconnect()


app = FastAPI(title="Order Service", lifespan=lifespan)
app.include_router(router)
