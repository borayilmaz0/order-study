"""
CONTROLLER / API layer — inspect and replay dead letters.

  GET  /dead-letters                list (optional ?status=DEAD|RETRIED)
  GET  /dead-letters/{id}           one dead letter
  POST /dead-letters/{id}/retry     republish the payload to its source topic
"""
from fastapi import APIRouter, HTTPException

from controller.kafka.producer import retry_producer
from models.dead_letter import DeadLetter
from service import dlq_service

router = APIRouter()


@router.get("/dead-letters", response_model=list[DeadLetter])
async def list_dead_letters(status: str | None = None):
    """List dead letters, most recent first. Optionally filter by status."""
    return await dlq_service.list_dead_letters(status)


@router.get("/dead-letters/{dead_letter_id}", response_model=DeadLetter)
async def get_dead_letter(dead_letter_id: int):
    dead_letter = await dlq_service.get_dead_letter(dead_letter_id)
    if dead_letter is None:
        raise HTTPException(status_code=404, detail="dead letter not found")
    return dead_letter


@router.post("/dead-letters/{dead_letter_id}/retry", response_model=DeadLetter)
async def retry_dead_letter(dead_letter_id: int):
    """
    Replay a dead letter: publish its original payload back onto the source
    topic so the owning service consumes it again, then mark it RETRIED.
    (If it's still poison, that service will simply dead-letter it anew.)
    """
    dead_letter = await dlq_service.get_dead_letter(dead_letter_id)
    if dead_letter is None:
        raise HTTPException(status_code=404, detail="dead letter not found")

    await retry_producer.republish(dead_letter.source_topic, dead_letter.payload)
    updated = await dlq_service.mark_retried(dead_letter_id)
    print(
        f"[dlq-service] replayed #{dead_letter_id} -> topic '{dead_letter.source_topic}'"
    )
    return updated


@router.get("/")
async def health():
    return {"service": "dlq-service", "status": "up"}
