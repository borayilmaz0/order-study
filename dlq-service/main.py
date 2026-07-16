"""
=====================================================================
 DLQ SERVICE  (FastAPI) — application entry / wiring
=====================================================================
Role:
  - CONSUMER -> listens to the shared 'dead-letters' topic  (controller/kafka/consumer)
  - store     -> persists poison messages to dlq_db          (repository)
  - REST      -> inspect + replay dead letters               (controller/api)
  - PRODUCER -> replays a payload to its source topic        (controller/kafka/producer)

A centralized dead-letter store any service can publish failures to.
"""
import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI

from controller.api import router
from controller.kafka.consumer import dead_letters_consumer
from controller.kafka.producer import retry_producer
from repository import dead_letter_repo


@asynccontextmanager
async def lifespan(app: FastAPI):
    await dead_letter_repo.connect()
    await retry_producer.start()
    task = asyncio.create_task(dead_letters_consumer.run())
    yield
    task.cancel()
    await retry_producer.stop()
    await dead_letter_repo.disconnect()


app = FastAPI(title="DLQ Service", lifespan=lifespan)
app.include_router(router)
