import { describe, it, expect, jest, beforeEach } from '@jest/globals';

const mockFetch = jest.fn<typeof fetch>();
global.fetch = mockFetch as unknown as typeof fetch;

describe('evaluateRules', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  it('returns an alert when error rate exceeds threshold', async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({
        status: 'success',
        data: {
          result: [
            { metric: { service: 'auth' }, value: [Date.now() / 1000, '0.08'] }
          ]
        }
      }),
    } as unknown as Response);

    const { evaluateRules } = await import('../../../src/alert-worker/rule-engine');
    const alerts = await evaluateRules(0.05, 'http://localhost:9090');

    expect(alerts).toHaveLength(1);
    expect(alerts[0].service).toBe('auth');
    expect(alerts[0].value).toBeCloseTo(0.08);
    expect(alerts[0].metric).toBe('error_rate');
    expect(alerts[0].threshold).toBe(0.05);
  });

  it('returns no alerts when error rate is below threshold', async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({
        status: 'success',
        data: {
          result: [
            { metric: { service: 'auth' }, value: [Date.now() / 1000, '0.02'] }
          ]
        }
      }),
    } as unknown as Response);

    const { evaluateRules } = await import('../../../src/alert-worker/rule-engine');
    const alerts = await evaluateRules(0.05, 'http://localhost:9090');

    expect(alerts).toHaveLength(0);
  });

  it('throws when Prometheus returns a non-ok response', async () => {
    mockFetch.mockResolvedValueOnce({
      ok: false,
      status: 503,
    } as unknown as Response);

    const { evaluateRules } = await import('../../../src/alert-worker/rule-engine');

    await expect(evaluateRules(0.05, 'http://localhost:9090')).rejects.toThrow(
      'Prometheus query failed: 503'
    );
  });

  it('throws when Prometheus returns status error in body', async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({
        status: 'error',
      }),
    } as unknown as Response);

    const { evaluateRules } = await import('../../../src/alert-worker/rule-engine');

    await expect(evaluateRules(0.05, 'http://localhost:9090')).rejects.toThrow(
      'Prometheus query error: error'
    );
  });
});
