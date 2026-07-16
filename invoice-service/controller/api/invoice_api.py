"""
CONTROLLER / API layer — a small REST surface to view issued invoices.
"""
from fastapi import APIRouter, HTTPException

from models.invoice import Invoice
from service import invoice_service

router = APIRouter()


@router.get("/invoices", response_model=list[Invoice])
async def list_invoices():
    """List all issued invoices."""
    return await invoice_service.list_invoices()


@router.get("/invoices/{order_id}", response_model=Invoice)
async def get_invoice(order_id: str):
    """Get the invoice belonging to an order."""
    invoice = await invoice_service.get_invoice(order_id)
    if invoice is None:
        raise HTTPException(status_code=404, detail="invoice not found")
    return invoice


@router.get("/")
async def health():
    return {
        "service": "invoice-service",
        "status": "up",
        "invoice_count": await invoice_service.count(),
    }
