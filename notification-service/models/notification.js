/**
 * MODEL layer — the shape of a stored notification.
 * No business logic here, just the data shape.
 */
function createNotification(text) {
  return { time: new Date().toISOString(), text };
}

module.exports = { createNotification };
