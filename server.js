const { Kafka, CompressionTypes, CompressionCodecs } = require('kafkajs');
const { decompress } = require('fzstd');
CompressionCodecs[CompressionTypes.ZSTD] = () => ({
  compress: async () => { throw new Error('ZSTD compress not needed'); },
  decompress: async (encoder) => Buffer.from(decompress(encoder)),
});
const WebSocket = require('ws');
const express = require('express');
const path = require('path');

const KAFKA_BROKER = process.env.KAFKA_BROKER || 'kafka:9092';
const KAFKA_TOPIC = process.env.KAFKA_TOPIC || 'topic.OdeBsmJson';

const app = express();
app.use(express.static(path.join(__dirname, 'public')));

const server = app.listen(3000, () => {
  console.log('V2X Dashboard running on http://localhost:3000');
});

const wss = new WebSocket.Server({ server });

const kafka = new Kafka({
  clientId: 'v2x-dashboard',
  brokers: [KAFKA_BROKER],
});

const consumer = kafka.consumer({ groupId: 'v2x-dashboard-group' });

function broadcast(data) {
  const payload = JSON.stringify(data);
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  });
}

async function startConsumer() {
  await consumer.connect();
  console.log(`Connected to Kafka at ${KAFKA_BROKER}`);

  await consumer.subscribe({ topic: KAFKA_TOPIC, fromBeginning: true });
  console.log(`Subscribed to ${KAFKA_TOPIC}`);

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const bsm = JSON.parse(message.value.toString());
        const coreData = bsm?.payload?.data?.value?.BasicSafetyMessage?.coreData;
        if (!coreData || coreData.lat == null || coreData.long == null) {
          console.warn('BSM missing coreData, keys:', Object.keys(bsm?.payload?.data || {}));
          return;
        }

        console.log(`BSM id=${coreData.id} lat=${coreData.lat / 10_000_000} lng=${coreData.long / 10_000_000}`);
        broadcast({
          id: coreData.id,
          lat: coreData.lat / 10_000_000,
          lng: coreData.long / 10_000_000,
        });
      } catch (e) {
        console.error('Failed to process BSM:', e.message);
      }
    },
  });
}

startConsumer().catch(err => {
  console.error('Kafka consumer error:', err);
  process.exit(1);
});
