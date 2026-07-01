import { describe, it, expect } from '@jest/globals';

describe('metrics', () => {
  it('logsReceived counter exists and can be incremented', async () => {
    const { logsReceived } = await import('../../../src/ingestor/metrics');
    logsReceived.inc({ service: 'test-svc', level: 'info' });
    const metrics = await logsReceived.get();
    expect(metrics.values.some(v => v.value > 0)).toBe(true);
  });

  it('requestDuration histogram exists and can record a value', async () => {
    const { requestDuration } = await import('../../../src/ingestor/metrics');
    const end = requestDuration.startTimer({ method: 'POST', route: '/logs', status: '201' });
    end();
    const metrics = await requestDuration.get();
    expect(metrics.values.length).toBeGreaterThan(0);
  });

  it('registry exposes metrics in text format', async () => {
    const { registry } = await import('../../../src/ingestor/metrics');
    const output = await registry.metrics();
    expect(typeof output).toBe('string');
    expect(output.length).toBeGreaterThan(0);
  });
});
