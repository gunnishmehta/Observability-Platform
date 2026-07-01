import { Router, Request, Response } from 'express';
import { createProducer } from '../../kafka/producer';
import { logsReceived } from '../metrics';
import { LogEntry, LogLevel } from '../../shared/types';
import { config } from '../../shared/config';

const VALID_LEVELS: readonly LogLevel[] = ['debug', 'info', 'warn', 'error'];

export const logsRouter = Router();

logsRouter.post('/', async (req: Request, res: Response) => {
  const { service, level, message, timestamp, traceId } = req.body as Partial<LogEntry>;

  if (!service || typeof service !== 'string') {
    res.status(400).json({ error: 'service is required and must be a string' });
    return;
  }
  if (!VALID_LEVELS.includes(level as LogLevel)) {
    res.status(400).json({ error: `level must be one of: ${VALID_LEVELS.join(', ')}` });
    return;
  }
  if (!message || typeof message !== 'string') {
    res.status(400).json({ error: 'message is required and must be a string' });
    return;
  }
  if (!timestamp || isNaN(Date.parse(timestamp))) {
    res.status(400).json({ error: 'timestamp must be a valid ISO 8601 string' });
    return;
  }

  const entry: LogEntry = { service, level: level as LogLevel, message, timestamp, traceId };

  try {
    const producer = await createProducer();
    await producer.send({
      topic: config.kafka.topics.logs,
      messages: [{ value: JSON.stringify(entry) }],
    });
  } catch (err) {
    console.error('Failed to publish log to Kafka:', err);
    res.status(503).json({ error: 'Log ingestion temporarily unavailable' });
    return;
  }

  logsReceived.inc({ service, level: level as string });

  res.status(201).json({ success: true });
});
