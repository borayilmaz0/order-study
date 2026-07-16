/**
 * CONTROLLER / API layer — a small Express router to view notifications.
 */
const express = require("express");
const notificationService = require("../../service/notificationService");

const router = express.Router();

router.get("/", (_req, res) => {
  res.json({ service: "notification-service", status: "up" });
});

router.get("/notifications", (_req, res) => {
  res.json(notificationService.list());
});

module.exports = router;
