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
