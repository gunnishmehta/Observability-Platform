import 'dotenv/config';

function requireEnv(key: string): string {
  const value = process.env[key];
  if (!value) throw new Error(`Missing required env var: ${key}`);
  return value;
}

export const config = {
  kafka: {
    brokers: requireEnv('KAFKA_BROKERS').split(','),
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
    port: parseInt(requireEnv('POSTGRES_PORT'), 10),
    database: requireEnv('POSTGRES_DB'),
    user: requireEnv('POSTGRES_USER'),
    password: requireEnv('POSTGRES_PASSWORD'),
  },
  ingestor: {
    port: parseInt(requireEnv('INGESTOR_PORT'), 10),
  },
  alerting: {
    prometheusUrl: requireEnv('PROMETHEUS_URL'),
    checkIntervalMs: parseInt(requireEnv('ALERT_CHECK_INTERVAL_MS'), 10),
    errorRateThreshold: parseFloat(requireEnv('ERROR_RATE_THRESHOLD')),
  },
};
