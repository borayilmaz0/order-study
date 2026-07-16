/**
 * Notification Service settings (env + topics + port).
 */
// kafkajs wants an ARRAY of "host:port" entries, so split the comma-separated
// bootstrap string (e.g. "kafka1:29092,kafka2:29092,kafka3:29092").
const bootstrap = process.env.KAFKA_BOOTSTRAP_SERVERS || "localhost:9092";

module.exports = {
  KAFKA_BROKERS: bootstrap.split(",").map((s) => s.trim()),
  // We subscribe to all three topics
  TOPICS: ["orders", "inventory", "invoices"],
  PORT: 3000,
};
