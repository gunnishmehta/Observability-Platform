// tests/integration/ingestion.test.ts
// Requires: docker compose up -d (Kafka + TimescaleDB running)
import { describe, it, expect, beforeAll, afterAll } from '@jest/globals';
import request from 'supertest';
import type { Express } from 'express';
import { createApp } from '../../src/ingestor/server';
import { pool } from '../../src/db/connection';
import { runMigrations } from '../../src/db/migrate';

describe('POST /logs integration', () => {
  let app: Express;

  beforeAll(async () => {
    await runMigrations();
    app = await createApp();
  });

  afterAll(async () => {
    await pool.end();
  });

  it('accepts a valid log entry and returns 201', async () => {
    const res = await request(app).post('/logs').send({
      service: 'integration-test',
      level: 'info',
      message: 'integration test log',
      timestamp: new Date().toISOString(),
    });
    expect(res.status).toBe(201);
  });
});
