/**
 * SERVICE layer — business rules.
 *
 * Turns incoming events into human-readable notifications and keeps the last
 * 50 in memory. It does NOT know about Kafka or HTTP; the controllers call it.
 *
 * The key lesson: Kafka is LANGUAGE-AGNOSTIC. Order/Inventory are Python
 * (aiokafka), this service is Node.js (kafkajs). They exchange the same topics
 * with no trouble; the shared "language" is JSON + bytes.
 */
const { createNotification } = require("../models/notification");

const MAX = 50;
const _notifications = [];

function _store(text) {
  const entry = createNotification(text);
  _notifications.unshift(entry);
  if (_notifications.length > MAX) _notifications.pop();
  console.log(`[notification-service] 🔔 ${text}`);
}

/** Map a consumed event to a notification and store it. */
function handleEvent(topic, event) {
  switch (event.event_type) {
    case "ORDER_CREATED":
      _store(
        `New order received: ${event.order_id} ` +
          `(${event.customer} -> ${event.quantity}x ${event.product_id})`
      );
      break;
    case "STOCK_RESERVED":
      _store(
        `✅ Order CONFIRMED: ${event.order_id} ` +
          `(remaining stock: ${event.remaining_stock})`
      );
      break;
    case "STOCK_FAILED":
      _store(`❌ Order CANCELLED: ${event.order_id} — ${event.reason}`);
      break;
    case "INVOICE_CREATED":
      _store(
        `🧾 Your invoice is ready: ${event.invoice_number} ` +
          `(order ${event.order_id}, total ${event.total_amount} TL, VAT incl.)`
      );
      break;
    default:
      _store(`Unknown event (${topic}): ${JSON.stringify(event)}`);
  }
}

/** Most recent notifications first. */
function list() {
  return _notifications;
}

module.exports = { handleEvent, list };
