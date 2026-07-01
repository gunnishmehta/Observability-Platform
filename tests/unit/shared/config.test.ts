import { describe, it, expect, beforeEach, afterEach, jest } from '@jest/globals';

// Prevent the real .env file from being loaded during tests
jest.mock('dotenv/config', () => ({}));

describe('config', () => {
  const originalEnv = process.env;

  beforeEach(() => {
    jest.resetModules();
    process.env = { ...originalEnv };
  });

  afterEach(() => {
    process.env = originalEnv;
  });

  const allVars = {
    KAFKA_BROKERS: 'localhost:9092',
    KAFKA_TOPIC_LOGS: 'logs',
    KAFKA_TOPIC_ALERTS: 'alerts',
    KAFKA_GROUP_LOG_WORKER: 'log-worker',
    KAFKA_GROUP_METRICS_WORKER: 'metrics-worker',
    KAFKA_GROUP_ALERT_WORKER: 'alert-worker',
    POSTGRES_HOST: 'localhost',
    POSTGRES_PORT: '5432',
    POSTGRES_DB: 'logs',
    POSTGRES_USER: 'postgres',
    POSTGRES_PASSWORD: 'postgres',
    INGESTOR_PORT: '3000',
    PROMETHEUS_URL: 'http://localhost:9090',
    ALERT_CHECK_INTERVAL_MS: '30000',
    ERROR_RATE_THRESHOLD: '0.05',
  };

  it('throws when KAFKA_BROKERS is missing', async () => {
    Object.assign(process.env, allVars);
    delete process.env['KAFKA_BROKERS'];
    await expect(import('../../../src/shared/config')).rejects.toThrow(
      'Missing required env var: KAFKA_BROKERS'
    );
  });

  it('throws when POSTGRES_PORT is not a valid integer', async () => {
    Object.assign(process.env, { ...allVars, POSTGRES_PORT: 'abc' });
    await expect(import('../../../src/shared/config')).rejects.toThrow(
      'Env var POSTGRES_PORT must be an integer'
    );
  });

  it('throws when ERROR_RATE_THRESHOLD is not a valid number', async () => {
    Object.assign(process.env, { ...allVars, ERROR_RATE_THRESHOLD: 'not-a-number' });
    await expect(import('../../../src/shared/config')).rejects.toThrow(
      'Env var ERROR_RATE_THRESHOLD must be a number'
    );
  });

  it('returns parsed config when all env vars are present', async () => {
    Object.assign(process.env, allVars);
    const { config } = await import('../../../src/shared/config');
    expect(config.kafka.brokers).toEqual(['localhost:9092']);
    expect(config.postgres.port).toBe(5432);
    expect(config.alerting.errorRateThreshold).toBe(0.05);
  });
});
