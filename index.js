const fs = require('fs');
const csv = require('csv-parser');
const { Kafka } = require('kafkajs');

const kafka = new Kafka({ clientId: 'ingest-producer', brokers: ['localhost:9092'] });
const producer = kafka.producer();

async function run() {
  await producer.connect();
  const filePath = './trades_data.csv';
  const stream = fs.createReadStream(filePath).pipe(csv());

  let count = 0;
  for await (const record of stream) {
    const msg = { ...record, ingested_at: new Date().toISOString() };
    await producer.send({
      topic: 'trade-data',
      messages: [{ key: msg.token_address || 'unknown', value: JSON.stringify(msg) }]
    });
    count++;
    await new Promise(r => setTimeout(r, 10));
  }
  console.log(`Published ${count} messages`);
  await producer.disconnect();
}
run();
