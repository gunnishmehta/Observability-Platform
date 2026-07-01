import express, { Express } from 'express';
import { logsRouter } from './routes/logs';
import { registry } from './metrics';

export async function createApp(): Promise<Express> {
  const app = express();
  app.use(express.json());

  app.use('/logs', logsRouter);

  app.get('/metrics', async (_req, res) => {
    res.set('Content-Type', registry.contentType);
    res.end(await registry.metrics());
  });

  app.get('/health', (_req, res) => {
    res.json({ status: 'ok' });
  });

  return app;
}
