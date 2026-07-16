"""
Inventory Service settings (env + topic names).
"""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

ORDERS_TOPIC = "orders"            # topic we consume from
INVENTORY_TOPIC = "inventory"      # topic we produce to
DEAD_LETTERS_TOPIC = "dead-letters"  # where we route poison messages

# Retry a failing message this many times before dead-lettering it.
DLQ_MAX_RETRIES = 3
DLQ_RETRY_BACKOFF = 0.5   # seconds, multiplied by the attempt number

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://app:app@localhost:5433/inventory_db"
)
