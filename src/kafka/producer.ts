import { Kafka, Producer } from 'kafkajs';
import { config } from '../shared/config';

let producer: Producer | null = null;
let connectingPromise: Promise<Producer> | null = null;

export async function createProducer(): Promise<Producer> {
  if (producer) return producer;
  if (connectingPromise) return connectingPromise;

  connectingPromise = (async () => {
    const kafka = new Kafka({
      clientId: 'log-aggregator',
      brokers: config.kafka.brokers,
    });
    const p = kafka.producer();
    await p.connect();
    producer = p;
    return p;
  })();

  try {
    return await connectingPromise;
  } catch (err) {
    connectingPromise = null; // allow retry on next call
    throw err;
  }
}
