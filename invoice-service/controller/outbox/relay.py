"""
CONTROLLER / OUTBOX — the relay (a.k.a. message relay / publisher).

A background loop that polls the outbox for unpublished rows, publishes each to
its Kafka topic, and stamps it published. This is the piece that turns a
transactional DB write into a reliably-published event.

Delivery is AT-LEAST-ONCE: if we publish but crash before mark_published, the
row is re-sent next cycle (a duplicate). Consumers of 'invoices' must tolerate
that — here notification-service just logs, so it's fine.
"""
import asyncio

from config import OUTBOX_POLL_INTERVAL
from controller.kafka.producer import invoice_producer
from repository import outbox_repo


async def run() -> None:
    print("[invoice-service] outbox relay started")
    while True:
        try:
            rows = await outbox_repo.fetch_unpublished(limit=100)
            for row in rows:
                # Publish first, then mark — never mark something we didn't send.
                await invoice_producer.publish(row["topic"], row["payload"])
                await outbox_repo.mark_published(row["id"])
                print(
                    f"[invoice-service] 📤 outbox relayed #{row['id']} "
                    f"-> {row['topic']} ({row['event_type']})"
                )
        except Exception as e:  # noqa: BLE001 — keep the relay alive; retry next cycle
            print(f"[invoice-service] outbox relay error (will retry): {e!r}")
        await asyncio.sleep(OUTBOX_POLL_INTERVAL)
