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
