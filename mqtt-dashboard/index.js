const express = require('express');
const mqtt = require('mqtt');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 3000;
const MQTT_BROKER = process.env.MQTT_BROKER || 'mqtt://mosquitto:1883';
const MQTT_TOPICS = (process.env.MQTT_TOPICS || '#').split(',');

// Store latest messages per topic (max 100 topics)
const messages = {};
const MAX_HISTORY = 50;

// SSE clients
const clients = new Set();

// Connect to MQTT broker
const client = mqtt.connect(MQTT_BROKER, {
  reconnectPeriod: 5000,
});

client.on('connect', () => {
  console.log(`Connected to MQTT broker: ${MQTT_BROKER}`);
  MQTT_TOPICS.forEach((topic) => {
    client.subscribe(topic.trim(), (err) => {
      if (err) console.error(`Failed to subscribe to ${topic}:`, err.message);
      else console.log(`Subscribed to topic: ${topic.trim()}`);
    });
  });
});

client.on('message', (topic, payload) => {
  let value = payload.toString();

  // Try to parse JSON payload
  try {
    value = JSON.parse(value);
  } catch (_) {}

  const entry = { topic, value, ts: new Date().toISOString() };

  if (!messages[topic]) messages[topic] = [];
  messages[topic].unshift(entry);
  if (messages[topic].length > MAX_HISTORY) messages[topic].pop();

  // Push to all SSE clients
  const data = `data: ${JSON.stringify(entry)}\n\n`;
  clients.forEach((res) => res.write(data));
});

client.on('error', (err) => {
  console.error('MQTT error:', err.message);
});

// Serve static files
app.use(express.static(path.join(__dirname, 'public')));

// SSE endpoint
app.get('/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  clients.add(res);
  req.on('close', () => clients.delete(res));
});

// REST: get all current messages
app.get('/api/messages', (req, res) => {
  res.json(messages);
});

app.listen(PORT, () => {
  console.log(`Server running at http://localhost:${PORT}`);
});
