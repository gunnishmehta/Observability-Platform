import { describe, it, expect, jest, beforeEach } from '@jest/globals';
import request from 'supertest';

jest.mock('../../../src/kafka/producer', () => ({
  createProducer: (jest.fn() as jest.Mock<any>).mockResolvedValue({
    send: (jest.fn() as jest.Mock<any>).mockResolvedValue(undefined),
  }),
}));

jest.mock('../../../src/ingestor/metrics', () => ({
  logsReceived: { inc: jest.fn() },
  requestDuration: {
    startTimer: jest.fn().mockReturnValue(jest.fn()),
  },
  registry: {
    metrics: (jest.fn() as jest.Mock<any>).mockResolvedValue('# metrics'),
    contentType: 'text/plain; version=0.0.4',
  },
}));

describe('POST /logs', () => {
  let app: import('express').Express;

  beforeEach(async () => {
    jest.clearAllMocks();
    const { createApp } = await import('../../../src/ingestor/server');
    app = await createApp();
  });

  it('returns 201 for a valid log entry', async () => {
    const res = await request(app).post('/logs').send({
      service: 'auth',
      level: 'info',
      message: 'User logged in',
      timestamp: new Date().toISOString(),
    });
    expect(res.status).toBe(201);
    expect(res.body).toEqual({ success: true });
  });

  it('returns 400 when service is missing', async () => {
    const res = await request(app).post('/logs').send({
      level: 'info',
      message: 'Missing service',
      timestamp: new Date().toISOString(),
    });
    expect(res.status).toBe(400);
    expect(res.body.error).toMatch(/service/);
  });

  it('returns 400 for an invalid log level', async () => {
    const res = await request(app).post('/logs').send({
      service: 'auth',
      level: 'verbose',
      message: 'Bad level',
      timestamp: new Date().toISOString(),
    });
    expect(res.status).toBe(400);
    expect(res.body.error).toMatch(/level/);
  });

  it('returns 400 when timestamp is missing', async () => {
    const res = await request(app).post('/logs').send({
      service: 'auth',
      level: 'info',
      message: 'No timestamp',
    });
    expect(res.status).toBe(400);
    expect(res.body.error).toMatch(/timestamp/);
  });

  it('GET /health returns 200', async () => {
    const res = await request(app).get('/health');
    expect(res.status).toBe(200);
    expect(res.body.status).toBe('ok');
  });

  it('GET /metrics returns prometheus text', async () => {
    const res = await request(app).get('/metrics');
    expect(res.status).toBe(200);
  });

  it('returns 503 when Kafka is unavailable', async () => {
    const { createProducer } = await import('../../../src/kafka/producer');
    (createProducer as jest.MockedFunction<typeof createProducer>).mockRejectedValueOnce(
      new Error('Kafka connection refused') as never
    );

    const res = await request(app).post('/logs').send({
      service: 'auth',
      level: 'error',
      message: 'Login failed',
      timestamp: new Date().toISOString(),
    });
    expect(res.status).toBe(503);
    expect(res.body.error).toMatch(/unavailable/i);
  });
});
