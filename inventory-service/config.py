"""
Inventory Service settings (env + topic names).
"""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

ORDERS_TOPIC = "orders"            # topic we consume from
INVENTORY_TOPIC = "inventory"      # topic we produce to
DEAD_LETTERS_TOPIC = "dead-letters"  # where we route poison messages

# --- Failure handling ---
# Two very different failures need two very different responses:
#   * POISON (bad JSON / failed validation) -> the message will NEVER succeed,
#     so route it straight to the DLQ. No retries, no effect on the breaker.
#   * TRANSIENT (DB / Kafka is down) -> the message is fine, the DEPENDENCY is
#     not, so DON'T dead-letter it. Retry it, and if the dependency stays down,
#     the circuit breaker OPENs and the consumer pauses until it recovers.
TRANSIENT_BACKOFF = float(os.getenv("TRANSIENT_BACKOFF", "0.5"))   # wait between transient retries
# A circuit breaker only works if calls FAIL FAST. Without this, a stopped DB
# container makes asyncpg hang on connect and the breaker never trips.
DB_OP_TIMEOUT = float(os.getenv("DB_OP_TIMEOUT", "3"))   # seconds; a slower DB op is treated as transient

# Circuit breaker guarding the DB dependency.
CB_FAILURE_THRESHOLD = int(os.getenv("CB_FAILURE_THRESHOLD", "3"))   # consecutive fails -> OPEN
CB_RESET_TIMEOUT = float(os.getenv("CB_RESET_TIMEOUT", "10"))        # seconds OPEN before a HALF_OPEN probe
CB_POLL_INTERVAL = float(os.getenv("CB_POLL_INTERVAL", "1"))         # how often to re-check while OPEN

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://app:app@localhost:5433/inventory_db"
)
