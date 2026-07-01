import { Kafka } from 'kafkajs';
import { config } from '../shared/config';
import { persistLog } from './storage';
import { runMigrations } from '../db/migrate';
import { LogEntry } from '../shared/types';

async function start(): Promise<void> {
  await runMigrations();

  const kafka = new Kafka({
    clientId: 'log-worker',
    brokers: config.kafka.brokers,
  });

  const consumer = kafka.consumer({ groupId: config.kafka.groups.logWorker });

  await consumer.connect();
  await consumer.subscribe({ topic: config.kafka.topics.logs, fromBeginning: false });

  console.log(`Log worker consuming from topic: ${config.kafka.topics.logs}`);

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;

      let entry: LogEntry;
      try {
        entry = JSON.parse(message.value.toString()) as LogEntry;
      } catch (err) {
        console.error('Failed to parse log message:', err);
        return;
      }

      await persistLog(entry);
    },
  });
}

start().catch(err => {
  console.error('Log worker crashed:', err);
  process.exit(1);
});
