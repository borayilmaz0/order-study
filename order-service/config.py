"""
Order Service settings (env + topic names) in one place.
"""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

ORDERS_TOPIC = "orders"        # topic we produce to
INVENTORY_TOPIC = "inventory"  # topic we consume from

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://app:app@localhost:5432/order_db"
)

# --- Rate limiting (token bucket) for POST /orders ---
# CAPACITY   = burst size: how many requests can fire back-to-back.
# REFILL     = steady-state rate: tokens added per second once the burst is spent.
RATE_LIMIT_CAPACITY = int(os.getenv("RATE_LIMIT_CAPACITY", "5"))
RATE_LIMIT_REFILL_PER_SEC = float(os.getenv("RATE_LIMIT_REFILL_PER_SEC", "1"))
