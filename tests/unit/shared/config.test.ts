import { describe, it, expect, beforeEach, afterEach, jest } from '@jest/globals';

describe('config', () => {
  const originalEnv = process.env;

  beforeEach(() => {
    jest.resetModules();
    // Start with a clean env (no dotenv values) so each test controls its own env vars
    process.env = {};
    // Mock dotenv/config so it doesn't load the .env file during tests
    jest.mock('dotenv/config', () => ({}));
  });

  afterEach(() => {
    process.env = originalEnv;
    jest.unmock('dotenv/config');
  });

  it('throws when KAFKA_BROKERS is missing', async () => {
    // KAFKA_BROKERS is not set in the clean env
    await expect(import('../../../src/shared/config')).rejects.toThrow(
      'Missing required env var: KAFKA_BROKERS'
    );
  });

  it('returns parsed config when all env vars are present', async () => {
    process.env['KAFKA_BROKERS'] = 'localhost:9092';
    process.env['KAFKA_TOPIC_LOGS'] = 'logs';
    process.env['KAFKA_TOPIC_ALERTS'] = 'alerts';
    process.env['KAFKA_GROUP_LOG_WORKER'] = 'log-worker';
    process.env['KAFKA_GROUP_METRICS_WORKER'] = 'metrics-worker';
    process.env['KAFKA_GROUP_ALERT_WORKER'] = 'alert-worker';
    process.env['POSTGRES_HOST'] = 'localhost';
    process.env['POSTGRES_PORT'] = '5432';
    process.env['POSTGRES_DB'] = 'logs';
    process.env['POSTGRES_USER'] = 'postgres';
    process.env['POSTGRES_PASSWORD'] = 'postgres';
    process.env['INGESTOR_PORT'] = '3000';
    process.env['PROMETHEUS_URL'] = 'http://localhost:9090';
    process.env['ALERT_CHECK_INTERVAL_MS'] = '30000';
    process.env['ERROR_RATE_THRESHOLD'] = '0.05';

    const { config } = await import('../../../src/shared/config');
    expect(config.kafka.brokers).toEqual(['localhost:9092']);
    expect(config.postgres.port).toBe(5432);
    expect(config.alerting.errorRateThreshold).toBe(0.05);
  });
});
