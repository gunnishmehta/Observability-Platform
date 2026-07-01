import { Kafka, Producer } from 'kafkajs';
import { config } from '../shared/config';

let producer: Producer | null = null;

export async function createProducer(): Promise<Producer> {
  if (producer) return producer;

  const kafka = new Kafka({
    clientId: 'log-aggregator',
    brokers: config.kafka.brokers,
  });

  producer = kafka.producer();
  await producer.connect();
  return producer;
}
