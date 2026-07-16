"""
MODEL layer — a stored dead letter (one poison message).

This is the shape returned by the API. The inbound Kafka envelope is a plain
dict (see dlq_service.record); it has no id/status yet because those are
assigned by the store.
"""
from pydantic import BaseModel


class DeadLetter(BaseModel):
    id: int
    source_service: str
    source_topic: str
    kafka_partition: int | None = None
    kafka_offset: int | None = None
    error: str
    payload: str
    retry_count: int
    status: str          # DEAD | RETRIED
    failed_at: str       # ISO date
