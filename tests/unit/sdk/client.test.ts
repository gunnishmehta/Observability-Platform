import { describe, it, expect, jest, beforeEach } from '@jest/globals';

const mockFetch = jest.fn();
global.fetch = mockFetch as unknown as typeof fetch;

describe('LogAggregatorClient', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  it('sends a POST request with correct payload and headers', async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({ success: true }),
    } as never);

    const { LogAggregatorClient } = await import('../../../src/sdk/index');
    const client = new LogAggregatorClient({ url: 'http://localhost:3000' });

    await client.send({
      service: 'my-service',
      level: 'info',
      message: 'hello',
      timestamp: '2026-01-01T00:00:00.000Z',
    });

    expect(mockFetch).toHaveBeenCalledWith(
      'http://localhost:3000/logs',
      expect.objectContaining({
        method: 'POST',
        headers: expect.objectContaining({ 'Content-Type': 'application/json' }),
        body: expect.stringContaining('"service":"my-service"'),
      })
    );
  });

  it('throws when the server returns a non-ok response', async () => {
    mockFetch.mockResolvedValueOnce({
      ok: false,
      status: 400,
      json: async () => ({ error: 'service is required' }),
    } as never);

    const { LogAggregatorClient } = await import('../../../src/sdk/index');
    const client = new LogAggregatorClient({ url: 'http://localhost:3000' });

    await expect(
      client.send({ service: '', level: 'info', message: 'bad', timestamp: '2026-01-01T00:00:00.000Z' })
    ).rejects.toThrow('Log send failed: 400');
  });

  it('includes traceId in the payload when provided', async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({ success: true }),
    } as never);

    const { LogAggregatorClient } = await import('../../../src/sdk/index');
    const client = new LogAggregatorClient({ url: 'http://localhost:3000' });

    await client.send({
      service: 'tracer',
      level: 'debug',
      message: 'span start',
      timestamp: '2026-01-01T00:00:00.000Z',
      traceId: 'trace-abc-123',
    });

    const body = JSON.parse((mockFetch.mock.calls[0] as [string, { body: string }])[1].body);
    expect(body.traceId).toBe('trace-abc-123');
  });
});
