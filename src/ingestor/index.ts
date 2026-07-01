import { createApp } from './server';
import { config } from '../shared/config';
import { runMigrations } from '../db/migrate';

async function start(): Promise<void> {
  await runMigrations();
  const app = await createApp();
  app.listen(config.ingestor.port, () => {
    console.log(`Ingestor listening on port ${config.ingestor.port}`);
  });
}

start().catch(err => {
  console.error('Failed to start ingestor:', err);
  process.exit(1);
});
