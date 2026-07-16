"""
MODEL layer — Invoice service data models.
"""
from pydantic import BaseModel


class Invoice(BaseModel):
    """A single issued invoice record."""
    invoice_number: str    # e.g. INV-2025-000042
    order_id: str
    customer: str
    product_id: str
    quantity: int
    unit_price: float      # unit price (TL)
    net_amount: float      # amount excl. VAT = quantity * unit_price
    vat_amount: float      # VAT amount        = net * 0.20
    total_amount: float    # grand total       = net + VAT
    issued_at: str         # ISO date
