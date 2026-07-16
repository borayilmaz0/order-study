"""
Invoice Service settings (env + topic names + VAT rate).
"""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

INVENTORY_TOPIC = "inventory"   # topic we consume from
INVOICES_TOPIC = "invoices"     # topic we produce to (NEW topic)

VAT_RATE = 0.20   # VAT rate 20%

# How often the outbox relay polls for unpublished events (seconds). A small
# delay is the normal cost of the outbox pattern: publishing is decoupled from
# the DB write, so it happens a beat later — but it is guaranteed to happen.
OUTBOX_POLL_INTERVAL = float(os.getenv("OUTBOX_POLL_INTERVAL", "2"))

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://app:app@localhost:5434/invoice_db"
)
