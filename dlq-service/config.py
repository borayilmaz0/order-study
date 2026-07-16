"""
DLQ Service settings (env + topic names).
"""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

DEAD_LETTERS_TOPIC = "dead-letters"   # the shared topic we consume from

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://app:app@localhost:5432/dlq_db"
)
