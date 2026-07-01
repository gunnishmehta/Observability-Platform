import { Kafka } from 'kafkajs';
import { config } from '../shared/config';
import { updateMetrics } from './aggregator';
import { LogEntry } from '../shared/types';

async function start(): Promise<void> {
  const kafka = new Kafka({
    clientId: 'metrics-worker',
    brokers: config.kafka.brokers,
  });

  const consumer = kafka.consumer({ groupId: config.kafka.groups.metricsWorker });

  await consumer.connect();
  await consumer.subscribe({ topic: config.kafka.topics.logs, fromBeginning: false });

  console.log(`Metrics worker consuming from topic: ${config.kafka.topics.logs}`);

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;

      let entry: LogEntry;
      try {
        entry = JSON.parse(message.value.toString()) as LogEntry;
      } catch (err) {
        console.error('Failed to parse metrics message:', err);
        return;
      }

      await updateMetrics(entry);
    },
  });
}

start().catch(err => {
  console.error('Metrics worker crashed:', err);
  process.exit(1);
});
