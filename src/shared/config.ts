import 'dotenv/config';

function requireEnv(key: string): string {
  const value = process.env[key];
  if (value === undefined || value.trim() === '') {
    throw new Error(`Missing required env var: ${key}`);
  }
  return value.trim();
}

function requireEnvInt(key: string): number {
  const raw = requireEnv(key);
  const parsed = parseInt(raw, 10);
  if (Number.isNaN(parsed)) {
    throw new Error(`Env var ${key} must be an integer, got: "${raw}"`);
  }
  return parsed;
}

function requireEnvFloat(key: string): number {
  const raw = requireEnv(key);
  const parsed = parseFloat(raw);
  if (Number.isNaN(parsed)) {
    throw new Error(`Env var ${key} must be a number, got: "${raw}"`);
  }
  return parsed;
}

export const config = {
  kafka: {
    brokers: requireEnv('KAFKA_BROKERS').split(',').map(s => s.trim()).filter(Boolean),
    topics: {
      logs: requireEnv('KAFKA_TOPIC_LOGS'),
      alerts: requireEnv('KAFKA_TOPIC_ALERTS'),
    },
    groups: {
      logWorker: requireEnv('KAFKA_GROUP_LOG_WORKER'),
      metricsWorker: requireEnv('KAFKA_GROUP_METRICS_WORKER'),
      alertWorker: requireEnv('KAFKA_GROUP_ALERT_WORKER'),
    },
  },
  postgres: {
    host: requireEnv('POSTGRES_HOST'),
    port: requireEnvInt('POSTGRES_PORT'),
    database: requireEnv('POSTGRES_DB'),
    user: requireEnv('POSTGRES_USER'),
    password: requireEnv('POSTGRES_PASSWORD'),
  },
  ingestor: {
    port: requireEnvInt('INGESTOR_PORT'),
  },
  alerting: {
    prometheusUrl: requireEnv('PROMETHEUS_URL'),
    checkIntervalMs: requireEnvInt('ALERT_CHECK_INTERVAL_MS'),
    errorRateThreshold: requireEnvFloat('ERROR_RATE_THRESHOLD'),
  },
} as const;
