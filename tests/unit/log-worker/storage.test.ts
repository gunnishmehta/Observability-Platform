import { describe, it, expect, jest, beforeEach } from '@jest/globals';

const mockQuery = jest.fn();

jest.mock('../../../src/db/connection', () => ({
  pool: { query: mockQuery },
}));

describe('persistLog', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    mockQuery.mockResolvedValue({ rows: [], rowCount: 0 } as never);
  });

  it('inserts a log entry with all fields', async () => {
    const { persistLog } = await import('../../../src/log-worker/storage');

    await persistLog({
      service: 'auth',
      level: 'error',
      message: 'Login failed',
      timestamp: '2026-01-01T00:00:00.000Z',
      traceId: 'trace-123',
    });

    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('INSERT INTO logs'),
      ['auth', 'error', 'Login failed', '2026-01-01T00:00:00.000Z', 'trace-123']
    );
  });

  it('inserts null for traceId when not provided', async () => {
    const { persistLog } = await import('../../../src/log-worker/storage');

    await persistLog({
      service: 'api',
      level: 'info',
      message: 'Request received',
      timestamp: '2026-01-01T00:00:00.000Z',
    });

    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('INSERT INTO logs'),
      ['api', 'info', 'Request received', '2026-01-01T00:00:00.000Z', null]
    );
  });

  it('propagates database errors', async () => {
    mockQuery.mockRejectedValueOnce(new Error('DB connection lost') as never);

    const { persistLog } = await import('../../../src/log-worker/storage');

    await expect(
      persistLog({
        service: 'api',
        level: 'warn',
        message: 'Slow query',
        timestamp: '2026-01-01T00:00:00.000Z',
      })
    ).rejects.toThrow('DB connection lost');
  });
});
