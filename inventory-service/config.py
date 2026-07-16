"""
Inventory Service settings (env + topic names).
"""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

ORDERS_TOPIC = "orders"        # topic we consume from
INVENTORY_TOPIC = "inventory"  # topic we produce to

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://app:app@localhost:5432/inventory_db"
)
