"""
SERVICE layer — dead-letter business rules.

Pure: records inbound dead letters and reads/updates them. It does NOT know
about Kafka. Replaying a message back onto its source topic is orchestrated by
the API controller (which owns the producer).
"""
from models.dead_letter import DeadLetter
from repository import dead_letter_repo


async def record(envelope: dict) -> None:
    """Persist a poison message received on the dead-letters topic."""
    await dead_letter_repo.insert(envelope)


async def list_dead_letters(status: str | None = None) -> list[DeadLetter]:
    return await dead_letter_repo.list_all(status)


async def get_dead_letter(dead_letter_id: int) -> DeadLetter | None:
    return await dead_letter_repo.get(dead_letter_id)


async def mark_retried(dead_letter_id: int) -> DeadLetter | None:
    """Flag a dead letter as replayed (called after the controller republishes)."""
    return await dead_letter_repo.mark_retried(dead_letter_id)
