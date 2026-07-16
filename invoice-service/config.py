"""
Invoice Service settings (env + topic names + VAT rate).
"""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

INVENTORY_TOPIC = "inventory"   # topic we consume from
INVOICES_TOPIC = "invoices"     # topic we produce to (NEW topic)

VAT_RATE = 0.20   # VAT rate 20%

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://app:app@localhost:5432/invoice_db"
)
