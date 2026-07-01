import { describe, it, expect, beforeEach } from '@jest/globals';

describe('updateMetrics', () => {
  beforeEach(async () => {
    // Reset the registry between tests to avoid counter accumulation
    jest.resetModules();
  });

  it('increments logCount for every log entry', async () => {
    const { updateMetrics, logCount } = await import('../../../src/metrics-worker/aggregator');
    await updateMetrics({ service: 'auth', level: 'info', message: 'ok', timestamp: '2026-01-01T00:00:00.000Z' });
    const result = await logCount.get();
    expect(result.values.some(v => v.labels['service'] === 'auth' && v.labels['level'] === 'info' && v.value > 0)).toBe(true);
  });

  it('increments errorCount only for error-level logs', async () => {
    const { updateMetrics, errorCount } = await import('../../../src/metrics-worker/aggregator');
    await updateMetrics({ service: 'auth', level: 'error', message: 'fail', timestamp: '2026-01-01T00:00:00.000Z' });
    const result = await errorCount.get();
    expect(result.values.some(v => v.labels['service'] === 'auth' && v.value > 0)).toBe(true);
  });

  it('does not increment errorCount for non-error levels', async () => {
    const { updateMetrics, errorCount } = await import('../../../src/metrics-worker/aggregator');
    const before = (await errorCount.get()).values.find(v => v.labels['service'] === 'gateway');
    await updateMetrics({ service: 'gateway', level: 'info', message: 'ok', timestamp: '2026-01-01T00:00:00.000Z' });
    const after = (await errorCount.get()).values.find(v => v.labels['service'] === 'gateway');
    expect(before?.value ?? 0).toBe(after?.value ?? 0);
  });
});
