"""
CONTROLLER / API layer — this service exposes no real REST work; it talks
purely over events. There is only a health-check endpoint.
"""
from fastapi import APIRouter

from service import inventory_service

router = APIRouter()


@router.get("/")
async def health():
    return {
        "service": "inventory-service",
        "status": "up",
        "stock": await inventory_service.snapshot(),
    }
