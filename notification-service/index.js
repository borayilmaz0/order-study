/**
 * =====================================================================
 *  NOTIFICATION SERVICE  (Express.js + kafkajs) — entry / wiring
 * =====================================================================
 * Role:
 *   - CONSUMER -> listens to 'orders', 'inventory' AND 'invoices'
 *   - On every important event it sends a "notification" (we just log it)
 *
 * Layers:
 *   models/     -> data shape of a notification
 *   service/    -> business rules (event -> notification, keep last 50)
 *   controller/ -> entry points (api + kafka/consumer)
 *
 * This file only wires the layers together.
 */
const express = require("express");
const { PORT } = require("./config");
const notificationApi = require("./controller/api/notificationApi");
const eventConsumer = require("./controller/kafka/consumer/eventConsumer");

// --- Small HTTP interface ---
const app = express();
app.use("/", notificationApi);

app.listen(PORT, () => {
  console.log(`[notification-service] HTTP ready: http://localhost:${PORT}`);
});

// --- Start consuming (with retry until Kafka is up) ---
eventConsumer.startWithRetry();
