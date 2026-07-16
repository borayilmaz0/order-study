/**
 * CONTROLLER / KAFKA / CONSUMER — subscribes to the topics and delegates.
 *
 * It listens to 'orders', 'inventory' and 'invoices', then hands each message
 * to the service layer, which decides what notification to store.
 */
const { Kafka } = require("kafkajs");
const { KAFKA_BROKERS, TOPICS } = require("../../../config");
const notificationService = require("../../../service/notificationService");

// --- Kafka client ---
const kafka = new Kafka({
  clientId: "notification-service",
  brokers: KAFKA_BROKERS,
});

// group.id -> consumers in the same group share the work (here, a single one)
const consumer = kafka.consumer({ groupId: "notification-service" });

async function start() {
  await consumer.connect();

  for (const topic of TOPICS) {
    await consumer.subscribe({ topic, fromBeginning: true });
  }

  console.log(
    `[notification-service] listening on ${TOPICS.join(", ")}...`
  );

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      // Kafka carries bytes -> string -> JSON parse
      const event = JSON.parse(message.value.toString());
      notificationService.handleEvent(topic, event);
    },
  });
}

// --- Start the consumer; if Kafka isn't ready yet, retry a few times ---
async function startWithRetry(retries = 10) {
  for (let i = 0; i < retries; i++) {
    try {
      await start();
      return;
    } catch (err) {
      console.log(
        `[notification-service] Could not connect to Kafka, retrying (${i + 1}/${retries})...`
      );
      await new Promise((r) => setTimeout(r, 3000));
    }
  }
  console.error("[notification-service] Could not connect to Kafka, exiting.");
  process.exit(1);
}

module.exports = { start, startWithRetry };
