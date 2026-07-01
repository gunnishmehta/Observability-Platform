import { Counter, Registry } from 'prom-client';
import { LogEntry } from '../shared/types';

export const workerRegistry = new Registry();

export const logCount = new Counter({
  name: 'worker_logs_processed_total',
  help: 'Total logs processed by the worker',
  labelNames: ['service', 'level'] as const,
  registers: [workerRegistry],
});

export const errorCount = new Counter({
  name: 'worker_errors_total',
  help: 'Total error-level logs processed',
  labelNames: ['service'] as const,
  registers: [workerRegistry],
});

export async function updateMetrics(entry: LogEntry): Promise<void> {
  logCount.inc({ service: entry.service, level: entry.level });
  if (entry.level === 'error') {
    errorCount.inc({ service: entry.service });
  }
}
