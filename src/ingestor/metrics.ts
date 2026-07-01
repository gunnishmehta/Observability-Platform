import { Registry, Counter, Histogram } from 'prom-client';

export const registry = new Registry();

export const logsReceived = new Counter({
  name: 'logs_received_total',
  help: 'Total number of log entries received',
  labelNames: ['service', 'level'] as const,
  registers: [registry],
});

export const requestDuration = new Histogram({
  name: 'http_request_duration_seconds',
  help: 'HTTP request duration in seconds',
  labelNames: ['method', 'route', 'status'] as const,
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
  registers: [registry],
});
