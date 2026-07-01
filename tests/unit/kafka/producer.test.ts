import { describe, it, expect, jest, beforeEach } from '@jest/globals';

jest.mock('kafkajs', () => ({
  Kafka: jest.fn().mockImplementation(() => ({
    producer: jest.fn().mockReturnValue({
      connect: jest.fn().mockResolvedValue(undefined as never),
      send: jest.fn().mockResolvedValue(undefined as never),
      disconnect: jest.fn().mockResolvedValue(undefined as never),
    }),
  })),
}));

describe('createProducer', () => {
  beforeEach(() => {
    jest.resetModules();
  });

  it('connects and returns a producer that can send messages', async () => {
    const { createProducer } = await import('../../../src/kafka/producer');
    const producer = await createProducer();
    await expect(
      producer.send({ topic: 'logs', messages: [{ value: '{}' }] })
    ).resolves.toBeUndefined();
  });

  it('returns the same producer instance on second call (singleton)', async () => {
    const { createProducer } = await import('../../../src/kafka/producer');
    const p1 = await createProducer();
    const p2 = await createProducer();
    expect(p1).toBe(p2);
  });
});

describe('createProducer error handling', () => {
  it('allows retry after connect() fails', async () => {
    jest.resetModules();

    const mockConnect = jest.fn()
      .mockRejectedValueOnce(new Error('Kafka unavailable') as never)
      .mockResolvedValueOnce(undefined as never);
    const mockSend = jest.fn().mockResolvedValue(undefined as never);

    jest.mock('kafkajs', () => ({
      Kafka: jest.fn().mockImplementation(() => ({
        producer: jest.fn().mockReturnValue({
          connect: mockConnect,
          send: mockSend,
          disconnect: jest.fn().mockResolvedValue(undefined as never),
        }),
      })),
    }));

    const { createProducer } = await import('../../../src/kafka/producer');

    // First call should throw
    await expect(createProducer()).rejects.toThrow('Kafka unavailable');

    // Second call should succeed (retry is allowed)
    const producer = await createProducer();
    expect(producer).toBeDefined();
  });
});
