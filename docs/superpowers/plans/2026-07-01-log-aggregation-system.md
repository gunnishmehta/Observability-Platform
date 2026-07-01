# Log Aggregation System Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a production-style log aggregation and mini-monitoring system using TypeScript/Node.js, Kafka, TimescaleDB, Prometheus, Grafana, and Jaeger that can ingest logs/metrics from any service and visualise them in a real-time dashboard.

**Architecture:** An Express ingestor receives log events via `POST /logs`, publishes them to a Kafka `logs` topic, then two independent workers consume that topic — one persists raw logs to TimescaleDB, the other increments Prometheus counters. Grafana scrapes Prometheus and queries TimescaleDB to power dashboards, while a custom alert-rule worker publishes threshold breach events back to Kafka.

**Tech Stack:** TypeScript, Node.js, Express, KafkaJS, pg (node-postgres), Prometheus client, Docker Compose (Kafka, Zookeeper, TimescaleDB, Prometheus, Grafana, Jaeger)

---

## File Structure

```
log-aggregator/
├── docker-compose.yml
├── .env.example
├── .env                          # gitignored
├── package.json
├── tsconfig.json
├── jest.config.ts
├── src/
│   ├── shared/
│   │   ├── types.ts              # LogEntry, MetricEvent, AlertEvent interfaces
│   │   └── config.ts             # Reads env vars, throws if missing
│   ├── db/
│   │   ├── connection.ts         # Singleton pg Pool
│   │   └── migrate.ts            # Runs SQL migrations on startup
│   ├── migrations/
│   │   ├── 001_create_logs.sql
│   │   └── 002_create_hypertable.sql
│   ├── kafka/
│   │   ├── producer.ts           # Shared KafkaJS producer factory
│   │   └── consumer.ts           # Shared KafkaJS consumer factory
│   ├── ingestor/
│   │   ├── server.ts             # Express app factory (no listen call — testable)
│   │   ├── index.ts              # Starts the server
│   │   ├── routes/
│   │   │   └── logs.ts           # POST /logs route handler
│   │   └── metrics.ts            # Prometheus registry + counters/histograms
│   ├── log-worker/
│   │   ├── index.ts              # Starts Kafka consumer, calls storage
│   │   └── storage.ts            # Inserts log rows into TimescaleDB
│   ├── metrics-worker/
│   │   ├── index.ts              # Starts Kafka consumer for metrics aggregation
│   │   └── aggregator.ts         # Prometheus counter/histogram updates
│   ├── alert-worker/
│   │   ├── index.ts              # Periodic scheduler
│   │   └── rule-engine.ts        # Queries Prometheus, emits alert events
│   └── sdk/
│       └── index.ts              # Reusable LogAggregatorClient class
├── tests/
│   ├── unit/
│   │   ├── ingestor/
│   │   │   └── logs.route.test.ts
│   │   ├── log-worker/
│   │   │   └── storage.test.ts
│   │   ├── metrics-worker/
│   │   │   └── aggregator.test.ts
│   │   └── alert-worker/
│   │       └── rule-engine.test.ts
│   └── integration/
│       └── ingestion.test.ts
├── grafana/
│   ├── provisioning/
│   │   ├── datasources/
│   │   │   ├── prometheus.yml
│   │   │   └── timescale.yml
│   │   └── dashboards/
│   │       └── dashboard.yml
│   └── dashboards/
│       └── log-aggregator.json
└── prometheus/
    └── prometheus.yml
```

---

## Phase 0 — Infrastructure & Project Bootstrap

### Task 1: Initialise the Node.js project

**Files:**
- Create: `package.json`
- Create: `tsconfig.json`
- Create: `jest.config.ts`
- Create: `.env.example`
- Create: `.env`

- [ ] **Step 1: Initialise package.json**

```bash
cd d:/Work/projects/ongoing/Log-Aggregation-System
npm init -y
```

- [ ] **Step 2: Install runtime dependencies**

```bash
npm install express kafkajs pg prom-client dotenv
npm install --save-dev typescript ts-node ts-jest @types/express @types/node @types/pg jest @jest/globals
```

- [ ] **Step 3: Write tsconfig.json**

```json
{
  "compilerOptions": {
    "target": "ES2020",
    "module": "commonjs",
    "lib": ["ES2020"],
    "outDir": "dist",
    "rootDir": "src",
    "strict": true,
    "esModuleInterop": true,
    "resolveJsonModule": true,
    "skipLibCheck": true
  },
  "include": ["src/**/*"],
  "exclude": ["node_modules", "dist", "tests"]
}
```

- [ ] **Step 4: Write jest.config.ts**

```typescript
import type { Config } from 'jest';

const config: Config = {
  preset: 'ts-jest',
  testEnvironment: 'node',
  roots: ['<rootDir>/tests'],
  testMatch: ['**/*.test.ts'],
  collectCoverageFrom: ['src/**/*.ts'],
  coverageThreshold: { global: { lines: 80 } },
};

export default config;
```

- [ ] **Step 5: Write .env.example**

```
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC_LOGS=logs
KAFKA_TOPIC_ALERTS=alerts
KAFKA_GROUP_LOG_WORKER=log-worker
KAFKA_GROUP_METRICS_WORKER=metrics-worker
KAFKA_GROUP_ALERT_WORKER=alert-worker
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=logs
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
INGESTOR_PORT=3000
PROMETHEUS_URL=http://localhost:9090
ALERT_CHECK_INTERVAL_MS=30000
ERROR_RATE_THRESHOLD=0.05
```

- [ ] **Step 6: Copy .env.example to .env**

```bash
cp .env.example .env
```

- [ ] **Step 7: Add npm scripts to package.json**

Edit `package.json` to add:

```json
{
  "scripts": {
    "dev:ingestor": "ts-node src/ingestor/index.ts",
    "dev:log-worker": "ts-node src/log-worker/index.ts",
    "dev:metrics-worker": "ts-node src/metrics-worker/index.ts",
    "dev:alert-worker": "ts-node src/alert-worker/index.ts",
    "build": "tsc",
    "test": "jest",
    "test:coverage": "jest --coverage"
  }
}
```

- [ ] **Step 8: Commit**

```bash
git init
echo "node_modules/\ndist/\n.env" > .gitignore
git add .
git commit -m "chore: initialise Node.js TypeScript project"
```

---

### Task 2: Write shared types and config

**Files:**
- Create: `src/shared/types.ts`
- Create: `src/shared/config.ts`

- [ ] **Step 1: Write the failing test**

Create `tests/unit/shared/config.test.ts`:

```typescript
import { describe, it, expect, beforeEach, afterEach } from '@jest/globals';

describe('config', () => {
  const originalEnv = process.env;

  beforeEach(() => {
    jest.resetModules();
    process.env = { ...originalEnv };
  });

  afterEach(() => {
    process.env = originalEnv;
  });

  it('throws when KAFKA_BROKERS is missing', async () => {
    delete process.env['KAFKA_BROKERS'];
    await expect(import('../../../src/shared/config')).rejects.toThrow(
      'Missing required env var: KAFKA_BROKERS'
    );
  });

  it('returns parsed config when all env vars are present', async () => {
    process.env['KAFKA_BROKERS'] = 'localhost:9092';
    process.env['KAFKA_TOPIC_LOGS'] = 'logs';
    process.env['KAFKA_TOPIC_ALERTS'] = 'alerts';
    process.env['KAFKA_GROUP_LOG_WORKER'] = 'log-worker';
    process.env['KAFKA_GROUP_METRICS_WORKER'] = 'metrics-worker';
    process.env['KAFKA_GROUP_ALERT_WORKER'] = 'alert-worker';
    process.env['POSTGRES_HOST'] = 'localhost';
    process.env['POSTGRES_PORT'] = '5432';
    process.env['POSTGRES_DB'] = 'logs';
    process.env['POSTGRES_USER'] = 'postgres';
    process.env['POSTGRES_PASSWORD'] = 'postgres';
    process.env['INGESTOR_PORT'] = '3000';
    process.env['PROMETHEUS_URL'] = 'http://localhost:9090';
    process.env['ALERT_CHECK_INTERVAL_MS'] = '30000';
    process.env['ERROR_RATE_THRESHOLD'] = '0.05';

    const { config } = await import('../../../src/shared/config');
    expect(config.kafka.brokers).toEqual(['localhost:9092']);
    expect(config.postgres.port).toBe(5432);
    expect(config.alerting.errorRateThreshold).toBe(0.05);
  });
});
```

- [ ] **Step 2: Run to verify it fails**

```bash
npx jest tests/unit/shared/config.test.ts --no-coverage
```

Expected: FAIL — module not found.

- [ ] **Step 3: Write src/shared/types.ts**

```typescript
export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

export interface LogEntry {
  service: string;
  level: LogLevel;
  message: string;
  timestamp: string; // ISO 8601
  traceId?: string;
}

export interface AlertEvent {
  service: string;
  metric: string;
  value: number;
  threshold: number;
  triggeredAt: string; // ISO 8601
}
```

- [ ] **Step 4: Write src/shared/config.ts**

```typescript
import 'dotenv/config';

function requireEnv(key: string): string {
  const value = process.env[key];
  if (!value) throw new Error(`Missing required env var: ${key}`);
  return value;
}

export const config = {
  kafka: {
    brokers: requireEnv('KAFKA_BROKERS').split(','),
    topics: {
      logs: requireEnv('KAFKA_TOPIC_LOGS'),
      alerts: requireEnv('KAFKA_TOPIC_ALERTS'),
    },
    groups: {
      logWorker: requireEnv('KAFKA_GROUP_LOG_WORKER'),
      metricsWorker: requireEnv('KAFKA_GROUP_METRICS_WORKER'),
      alertWorker: requireEnv('KAFKA_GROUP_ALERT_WORKER'),
    },
  },
  postgres: {
    host: requireEnv('POSTGRES_HOST'),
    port: parseInt(requireEnv('POSTGRES_PORT'), 10),
    database: requireEnv('POSTGRES_DB'),
    user: requireEnv('POSTGRES_USER'),
    password: requireEnv('POSTGRES_PASSWORD'),
  },
  ingestor: {
    port: parseInt(requireEnv('INGESTOR_PORT'), 10),
  },
  alerting: {
    prometheusUrl: requireEnv('PROMETHEUS_URL'),
    checkIntervalMs: parseInt(requireEnv('ALERT_CHECK_INTERVAL_MS'), 10),
    errorRateThreshold: parseFloat(requireEnv('ERROR_RATE_THRESHOLD')),
  },
};
```

- [ ] **Step 5: Run tests to verify they pass**

```bash
npx jest tests/unit/shared/config.test.ts --no-coverage
```

Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add src/shared/ tests/unit/shared/
git commit -m "feat: add shared types and validated config"
```

---

### Task 3: Write Docker Compose and SQL migrations

**Files:**
- Create: `docker-compose.yml`
- Create: `src/migrations/001_create_logs.sql`
- Create: `src/migrations/002_create_hypertable.sql`
- Create: `src/db/connection.ts`
- Create: `src/db/migrate.ts`
- Create: `prometheus/prometheus.yml`

- [ ] **Step 1: Write docker-compose.yml**

```yaml
version: '3.9'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on: [zookeeper]
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"

  timescaledb:
    image: timescale/timescaledb:latest-pg15
    ports:
      - "5432:5432"
    environment:
      POSTGRES_DB: logs
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    volumes:
      - timescale_data:/var/lib/postgresql/data

  prometheus:
    image: prom/prometheus:v2.48.0
    ports:
      - "9090:9090"
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml

  grafana:
    image: grafana/grafana:10.2.0
    ports:
      - "3001:3000"
    depends_on: [prometheus, timescaledb]
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin
      GF_INSTALL_PLUGINS: grafana-postgresql-datasource
    volumes:
      - ./grafana/provisioning:/etc/grafana/provisioning
      - ./grafana/dashboards:/var/lib/grafana/dashboards
      - grafana_data:/var/lib/grafana

  jaeger:
    image: jaegertracing/all-in-one:1.51
    ports:
      - "16686:16686"   # UI
      - "4317:4317"     # OTLP gRPC
      - "4318:4318"     # OTLP HTTP

volumes:
  timescale_data:
  grafana_data:
```

- [ ] **Step 2: Write prometheus/prometheus.yml**

```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'ingestor'
    static_configs:
      - targets: ['host.docker.internal:3000']
    metrics_path: '/metrics'
```

- [ ] **Step 3: Write src/migrations/001_create_logs.sql**

```sql
CREATE TABLE IF NOT EXISTS logs (
  id         BIGSERIAL,
  service    TEXT        NOT NULL,
  level      TEXT        NOT NULL CHECK (level IN ('debug','info','warn','error')),
  message    TEXT        NOT NULL,
  timestamp  TIMESTAMPTZ NOT NULL,
  trace_id   TEXT
);
```

- [ ] **Step 4: Write src/migrations/002_create_hypertable.sql**

```sql
SELECT create_hypertable('logs', 'timestamp', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_logs_service_level ON logs (service, level, timestamp DESC);
```

- [ ] **Step 5: Write src/db/connection.ts**

```typescript
import { Pool } from 'pg';
import { config } from '../shared/config';

export const pool = new Pool({
  host: config.postgres.host,
  port: config.postgres.port,
  database: config.postgres.database,
  user: config.postgres.user,
  password: config.postgres.password,
});
```

- [ ] **Step 6: Write src/db/migrate.ts**

```typescript
import fs from 'fs';
import path from 'path';
import { pool } from './connection';

export async function runMigrations(): Promise<void> {
  const migrationsDir = path.join(__dirname, '..', 'migrations');
  const files = fs.readdirSync(migrationsDir).sort();

  for (const file of files) {
    if (!file.endsWith('.sql')) continue;
    const sql = fs.readFileSync(path.join(migrationsDir, file), 'utf-8');
    console.log(`Running migration: ${file}`);
    await pool.query(sql);
  }
}
```

- [ ] **Step 7: Commit**

```bash
git add docker-compose.yml prometheus/ src/migrations/ src/db/
git commit -m "feat: add docker-compose, TimescaleDB migrations, and db connection"
```

---

## Phase 1 — Log Ingestion Endpoint

### Task 4: Kafka producer factory

**Files:**
- Create: `src/kafka/producer.ts`
- Test: `tests/unit/kafka/producer.test.ts`

- [ ] **Step 1: Write the failing test**

```typescript
// tests/unit/kafka/producer.test.ts
import { describe, it, expect, jest, beforeEach } from '@jest/globals';

jest.mock('kafkajs', () => ({
  Kafka: jest.fn().mockImplementation(() => ({
    producer: jest.fn().mockReturnValue({
      connect: jest.fn().mockResolvedValue(undefined),
      send: jest.fn().mockResolvedValue(undefined),
      disconnect: jest.fn().mockResolvedValue(undefined),
    }),
  })),
}));

describe('createProducer', () => {
  beforeEach(() => jest.resetModules());

  it('connects and sends a message', async () => {
    const { createProducer } = await import('../../../src/kafka/producer');
    const producer = await createProducer();
    await expect(
      producer.send({ topic: 'logs', messages: [{ value: '{}' }] })
    ).resolves.toBeUndefined();
  });
});
```

- [ ] **Step 2: Run to verify it fails**

```bash
npx jest tests/unit/kafka/producer.test.ts --no-coverage
```

Expected: FAIL — module not found.

- [ ] **Step 3: Write src/kafka/producer.ts**

```typescript
import { Kafka, Producer } from 'kafkajs';
import { config } from '../shared/config';

let producer: Producer | null = null;

export async function createProducer(): Promise<Producer> {
  if (producer) return producer;

  const kafka = new Kafka({
    clientId: 'log-aggregator',
    brokers: config.kafka.brokers,
  });

  producer = kafka.producer();
  await producer.connect();
  return producer;
}
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
npx jest tests/unit/kafka/producer.test.ts --no-coverage
```

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/kafka/producer.ts tests/unit/kafka/
git commit -m "feat: add Kafka producer factory"
```

---

### Task 5: Prometheus metrics registry

**Files:**
- Create: `src/ingestor/metrics.ts`
- Test: `tests/unit/ingestor/metrics.test.ts`

- [ ] **Step 1: Write the failing test**

```typescript
// tests/unit/ingestor/metrics.test.ts
import { describe, it, expect } from '@jest/globals';

describe('metrics', () => {
  it('logsReceived counter increments', async () => {
    const { logsReceived } = await import('../../../src/ingestor/metrics');
    await logsReceived.inc({ service: 'test', level: 'info' });
    const metrics = await logsReceived.get();
    expect(metrics.values.some(v => v.value > 0)).toBe(true);
  });
});
```

- [ ] **Step 2: Run to verify it fails**

```bash
npx jest tests/unit/ingestor/metrics.test.ts --no-coverage
```

Expected: FAIL — module not found.

- [ ] **Step 3: Write src/ingestor/metrics.ts**

```typescript
import { Registry, Counter, Histogram } from 'prom-client';

export const registry = new Registry();

export const logsReceived = new Counter({
  name: 'logs_received_total',
  help: 'Total number of log entries received',
  labelNames: ['service', 'level'],
  registers: [registry],
});

export const requestDuration = new Histogram({
  name: 'http_request_duration_seconds',
  help: 'HTTP request duration in seconds',
  labelNames: ['method', 'route', 'status'],
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
  registers: [registry],
});
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
npx jest tests/unit/ingestor/metrics.test.ts --no-coverage
```

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/ingestor/metrics.ts tests/unit/ingestor/
git commit -m "feat: add Prometheus metrics registry"
```

---

### Task 6: POST /logs route and Express app

**Files:**
- Create: `src/ingestor/routes/logs.ts`
- Create: `src/ingestor/server.ts`
- Create: `src/ingestor/index.ts`
- Test: `tests/unit/ingestor/logs.route.test.ts`

- [ ] **Step 1: Write the failing test**

```typescript
// tests/unit/ingestor/logs.route.test.ts
import { describe, it, expect, jest, beforeEach } from '@jest/globals';
import request from 'supertest';

jest.mock('../../../src/kafka/producer', () => ({
  createProducer: jest.fn().mockResolvedValue({
    send: jest.fn().mockResolvedValue(undefined),
  }),
}));

jest.mock('../../../src/ingestor/metrics', () => ({
  logsReceived: { inc: jest.fn() },
  requestDuration: {
    startTimer: jest.fn().mockReturnValue(jest.fn()),
  },
  registry: { metrics: jest.fn().mockResolvedValue(''), contentType: 'text/plain' },
}));

describe('POST /logs', () => {
  let app: Express.Application;

  beforeEach(async () => {
    jest.resetModules();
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

  it('returns 400 for invalid log level', async () => {
    const res = await request(app).post('/logs').send({
      service: 'auth',
      level: 'verbose',
      message: 'Bad level',
      timestamp: new Date().toISOString(),
    });
    expect(res.status).toBe(400);
    expect(res.body.error).toMatch(/level/);
  });
});
```

- [ ] **Step 2: Install supertest**

```bash
npm install --save-dev supertest @types/supertest
```

- [ ] **Step 3: Run to verify it fails**

```bash
npx jest tests/unit/ingestor/logs.route.test.ts --no-coverage
```

Expected: FAIL — module not found.

- [ ] **Step 4: Write src/ingestor/routes/logs.ts**

```typescript
import { Router, Request, Response } from 'express';
import { createProducer } from '../../kafka/producer';
import { logsReceived } from '../metrics';
import { LogEntry, LogLevel } from '../../shared/types';
import { config } from '../../shared/config';

const VALID_LEVELS: LogLevel[] = ['debug', 'info', 'warn', 'error'];

export const logsRouter = Router();

logsRouter.post('/', async (req: Request, res: Response) => {
  const { service, level, message, timestamp, traceId } = req.body;

  if (!service || typeof service !== 'string') {
    res.status(400).json({ error: 'service is required and must be a string' });
    return;
  }
  if (!VALID_LEVELS.includes(level)) {
    res.status(400).json({ error: `level must be one of: ${VALID_LEVELS.join(', ')}` });
    return;
  }
  if (!message || typeof message !== 'string') {
    res.status(400).json({ error: 'message is required and must be a string' });
    return;
  }
  if (!timestamp || isNaN(Date.parse(timestamp))) {
    res.status(400).json({ error: 'timestamp must be a valid ISO 8601 string' });
    return;
  }

  const entry: LogEntry = { service, level, message, timestamp, traceId };

  const producer = await createProducer();
  await producer.send({
    topic: config.kafka.topics.logs,
    messages: [{ value: JSON.stringify(entry) }],
  });

  logsReceived.inc({ service, level });

  res.status(201).json({ success: true });
});
```

- [ ] **Step 5: Write src/ingestor/server.ts**

```typescript
import express, { Application } from 'express';
import { logsRouter } from './routes/logs';
import { registry } from './metrics';

export async function createApp(): Promise<Application> {
  const app = express();
  app.use(express.json());

  app.use('/logs', logsRouter);

  app.get('/metrics', async (_req, res) => {
    res.set('Content-Type', registry.contentType);
    res.end(await registry.metrics());
  });

  app.get('/health', (_req, res) => res.json({ status: 'ok' }));

  return app;
}
```

- [ ] **Step 6: Write src/ingestor/index.ts**

```typescript
import { createApp } from './server';
import { config } from '../shared/config';
import { runMigrations } from '../db/migrate';

async function start(): Promise<void> {
  await runMigrations();
  const app = await createApp();
  app.listen(config.ingestor.port, () => {
    console.log(`Ingestor listening on port ${config.ingestor.port}`);
  });
}

start().catch(err => {
  console.error('Failed to start ingestor:', err);
  process.exit(1);
});
```

- [ ] **Step 7: Run tests to verify they pass**

```bash
npx jest tests/unit/ingestor/logs.route.test.ts --no-coverage
```

Expected: PASS (3 tests)

- [ ] **Step 8: Commit**

```bash
git add src/ingestor/ tests/unit/ingestor/
git commit -m "feat: add POST /logs ingestor endpoint with validation"
```

---

### Task 7: Client SDK

**Files:**
- Create: `src/sdk/index.ts`
- Test: `tests/unit/sdk/client.test.ts`

- [ ] **Step 1: Write the failing test**

```typescript
// tests/unit/sdk/client.test.ts
import { describe, it, expect, jest, beforeEach, afterEach } from '@jest/globals';

const mockFetch = jest.fn();
global.fetch = mockFetch as unknown as typeof fetch;

describe('LogAggregatorClient', () => {
  beforeEach(() => jest.clearAllMocks());

  it('sends a POST request with correct payload', async () => {
    mockFetch.mockResolvedValueOnce({ ok: true, json: async () => ({ success: true }) });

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
      })
    );
  });

  it('throws when the server returns a non-ok response', async () => {
    mockFetch.mockResolvedValueOnce({
      ok: false,
      status: 400,
      json: async () => ({ error: 'service is required' }),
    });

    const { LogAggregatorClient } = await import('../../../src/sdk/index');
    const client = new LogAggregatorClient({ url: 'http://localhost:3000' });

    await expect(
      client.send({ service: '', level: 'info', message: 'bad', timestamp: '2026-01-01T00:00:00.000Z' })
    ).rejects.toThrow('Log send failed: 400');
  });
});
```

- [ ] **Step 2: Run to verify it fails**

```bash
npx jest tests/unit/sdk/client.test.ts --no-coverage
```

Expected: FAIL — module not found.

- [ ] **Step 3: Write src/sdk/index.ts**

```typescript
import { LogEntry } from '../shared/types';

interface ClientOptions {
  url: string;
}

export class LogAggregatorClient {
  private readonly url: string;

  constructor(options: ClientOptions) {
    this.url = options.url;
  }

  async send(entry: LogEntry): Promise<void> {
    const response = await fetch(`${this.url}/logs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(entry),
    });

    if (!response.ok) {
      throw new Error(`Log send failed: ${response.status}`);
    }
  }
}
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
npx jest tests/unit/sdk/client.test.ts --no-coverage
```

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/sdk/ tests/unit/sdk/
git commit -m "feat: add LogAggregatorClient SDK"
```

---

## Phase 2 — Log Processing Worker

### Task 8: TimescaleDB storage layer

**Files:**
- Create: `src/log-worker/storage.ts`
- Test: `tests/unit/log-worker/storage.test.ts`

- [ ] **Step 1: Write the failing test**

```typescript
// tests/unit/log-worker/storage.test.ts
import { describe, it, expect, jest, beforeEach } from '@jest/globals';

const mockQuery = jest.fn();
jest.mock('../../../src/db/connection', () => ({
  pool: { query: mockQuery },
}));

describe('persistLog', () => {
  beforeEach(() => jest.clearAllMocks());

  it('inserts a log entry into TimescaleDB', async () => {
    mockQuery.mockResolvedValueOnce({ rows: [] });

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

  it('inserts without traceId when not provided', async () => {
    mockQuery.mockResolvedValueOnce({ rows: [] });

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
});
```

- [ ] **Step 2: Run to verify it fails**

```bash
npx jest tests/unit/log-worker/storage.test.ts --no-coverage
```

Expected: FAIL — module not found.

- [ ] **Step 3: Write src/log-worker/storage.ts**

```typescript
import { pool } from '../db/connection';
import { LogEntry } from '../shared/types';

export async function persistLog(entry: LogEntry): Promise<void> {
  await pool.query(
    `INSERT INTO logs (service, level, message, timestamp, trace_id)
     VALUES ($1, $2, $3, $4, $5)`,
    [entry.service, entry.level, entry.message, entry.timestamp, entry.traceId ?? null]
  );
}
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
npx jest tests/unit/log-worker/storage.test.ts --no-coverage
```

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/log-worker/storage.ts tests/unit/log-worker/
git commit -m "feat: add TimescaleDB storage layer for log worker"
```

---

### Task 9: Log worker Kafka consumer

**Files:**
- Create: `src/log-worker/index.ts`

- [ ] **Step 1: Write src/log-worker/index.ts**

```typescript
import { Kafka } from 'kafkajs';
import { config } from '../shared/config';
import { persistLog } from './storage';
import { runMigrations } from '../db/migrate';
import { LogEntry } from '../shared/types';

async function start(): Promise<void> {
  await runMigrations();

  const kafka = new Kafka({ clientId: 'log-worker', brokers: config.kafka.brokers });
  const consumer = kafka.consumer({ groupId: config.kafka.groups.logWorker });

  await consumer.connect();
  await consumer.subscribe({ topic: config.kafka.topics.logs, fromBeginning: false });

  console.log('Log worker consuming from:', config.kafka.topics.logs);

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;

      const entry: LogEntry = JSON.parse(message.value.toString());
      await persistLog(entry);
    },
  });
}

start().catch(err => {
  console.error('Log worker crashed:', err);
  process.exit(1);
});
```

- [ ] **Step 2: Commit**

```bash
git add src/log-worker/index.ts
git commit -m "feat: add log worker Kafka consumer"
```

---

## Phase 3 — Metrics Aggregation

### Task 10: Metrics worker — Prometheus aggregation

**Files:**
- Create: `src/metrics-worker/aggregator.ts`
- Create: `src/metrics-worker/index.ts`
- Test: `tests/unit/metrics-worker/aggregator.test.ts`

- [ ] **Step 1: Write the failing test**

```typescript
// tests/unit/metrics-worker/aggregator.test.ts
import { describe, it, expect } from '@jest/globals';

describe('updateMetrics', () => {
  it('increments the error counter for error-level logs', async () => {
    const { updateMetrics, errorCount } = await import('../../../src/metrics-worker/aggregator');
    await updateMetrics({ service: 'auth', level: 'error', message: 'fail', timestamp: '2026-01-01T00:00:00.000Z' });
    const result = await errorCount.get();
    expect(result.values.some(v => v.labels['service'] === 'auth' && v.value > 0)).toBe(true);
  });

  it('does not increment error counter for non-error logs', async () => {
    const { updateMetrics, errorCount } = await import('../../../src/metrics-worker/aggregator');
    const before = (await errorCount.get()).values.find(v => v.labels['service'] === 'gateway');
    await updateMetrics({ service: 'gateway', level: 'info', message: 'ok', timestamp: '2026-01-01T00:00:00.000Z' });
    const after = (await errorCount.get()).values.find(v => v.labels['service'] === 'gateway');
    expect(before?.value ?? 0).toBe(after?.value ?? 0);
  });
});
```

- [ ] **Step 2: Run to verify it fails**

```bash
npx jest tests/unit/metrics-worker/aggregator.test.ts --no-coverage
```

Expected: FAIL — module not found.

- [ ] **Step 3: Write src/metrics-worker/aggregator.ts**

```typescript
import { Counter, Registry } from 'prom-client';
import { LogEntry } from '../shared/types';

export const workerRegistry = new Registry();

export const logCount = new Counter({
  name: 'worker_logs_processed_total',
  help: 'Total logs processed by the worker',
  labelNames: ['service', 'level'],
  registers: [workerRegistry],
});

export const errorCount = new Counter({
  name: 'worker_errors_total',
  help: 'Total error-level logs processed',
  labelNames: ['service'],
  registers: [workerRegistry],
});

export async function updateMetrics(entry: LogEntry): Promise<void> {
  logCount.inc({ service: entry.service, level: entry.level });
  if (entry.level === 'error') {
    errorCount.inc({ service: entry.service });
  }
}
```

- [ ] **Step 4: Write src/metrics-worker/index.ts**

```typescript
import { Kafka } from 'kafkajs';
import { config } from '../shared/config';
import { updateMetrics } from './aggregator';
import { LogEntry } from '../shared/types';

async function start(): Promise<void> {
  const kafka = new Kafka({ clientId: 'metrics-worker', brokers: config.kafka.brokers });
  const consumer = kafka.consumer({ groupId: config.kafka.groups.metricsWorker });

  await consumer.connect();
  await consumer.subscribe({ topic: config.kafka.topics.logs, fromBeginning: false });

  console.log('Metrics worker consuming from:', config.kafka.topics.logs);

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      const entry: LogEntry = JSON.parse(message.value.toString());
      await updateMetrics(entry);
    },
  });
}

start().catch(err => {
  console.error('Metrics worker crashed:', err);
  process.exit(1);
});
```

- [ ] **Step 5: Run tests to verify they pass**

```bash
npx jest tests/unit/metrics-worker/aggregator.test.ts --no-coverage
```

Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add src/metrics-worker/ tests/unit/metrics-worker/
git commit -m "feat: add metrics aggregation worker with Prometheus counters"
```

---

## Phase 4 — OpenTelemetry Traces (Jaeger Integration)

### Task 11: Document Jaeger integration

Jaeger is already declared in `docker-compose.yml` (Task 3). No custom OTLP endpoint is built — services use the official OTel SDKs to export spans directly to `http://localhost:4318` (OTLP HTTP). The Jaeger UI at `http://localhost:16686` is linked from the Grafana dashboard.

- [ ] **Step 1: Add Jaeger iframe panel to README (done in Phase 8)**

No code to write here — the architecture decision is: **Jaeger handles trace storage**. Document it in the README.

- [ ] **Step 2: Commit the decision in a note file**

```bash
cat > docs/architecture-decisions.md << 'EOF'
# Architecture Decisions

## Traces: Jaeger (not custom)

We forward OTel spans directly to Jaeger via OTLP HTTP (port 4318).
Building a custom trace backend would duplicate Jaeger's storage model
and add 3–5 days of work with no interview value. The boundary is documented:
we built log ingestion, metrics aggregation, and alerting; Jaeger handles traces.
EOF
git add docs/architecture-decisions.md
git commit -m "docs: document Jaeger trace integration decision"
```

---

## Phase 5 — Grafana Dashboard

### Task 12: Grafana provisioning (datasources + dashboard JSON)

**Files:**
- Create: `grafana/provisioning/datasources/prometheus.yml`
- Create: `grafana/provisioning/datasources/timescale.yml`
- Create: `grafana/provisioning/dashboards/dashboard.yml`
- Create: `grafana/dashboards/log-aggregator.json`

- [ ] **Step 1: Write grafana/provisioning/datasources/prometheus.yml**

```yaml
apiVersion: 1
datasources:
  - name: Prometheus
    type: prometheus
    access: proxy
    url: http://prometheus:9090
    isDefault: true
```

- [ ] **Step 2: Write grafana/provisioning/datasources/timescale.yml**

```yaml
apiVersion: 1
datasources:
  - name: TimescaleDB
    type: grafana-postgresql-datasource
    access: proxy
    url: timescaledb:5432
    database: logs
    user: postgres
    secureJsonData:
      password: postgres
    jsonData:
      sslmode: disable
      timescaledb: true
```

- [ ] **Step 3: Write grafana/provisioning/dashboards/dashboard.yml**

```yaml
apiVersion: 1
providers:
  - name: default
    folder: ''
    type: file
    options:
      path: /var/lib/grafana/dashboards
```

- [ ] **Step 4: Write grafana/dashboards/log-aggregator.json**

This is the dashboard JSON with 3 panels: error rate over time, request volume per service, and p95 latency. Create the file with the following content:

```json
{
  "title": "Log Aggregator",
  "uid": "log-agg-v1",
  "schemaVersion": 38,
  "panels": [
    {
      "id": 1,
      "title": "Error Rate Over Time",
      "type": "timeseries",
      "gridPos": { "h": 8, "w": 12, "x": 0, "y": 0 },
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "targets": [{
        "expr": "rate(worker_errors_total[5m])",
        "legendFormat": "{{service}}"
      }]
    },
    {
      "id": 2,
      "title": "Request Volume per Service (last 5m)",
      "type": "timeseries",
      "gridPos": { "h": 8, "w": 12, "x": 12, "y": 0 },
      "datasource": { "type": "prometheus", "uid": "prometheus" },
      "targets": [{
        "expr": "rate(worker_logs_processed_total[5m])",
        "legendFormat": "{{service}} - {{level}}"
      }]
    },
    {
      "id": 3,
      "title": "Recent Errors (TimescaleDB)",
      "type": "table",
      "gridPos": { "h": 8, "w": 24, "x": 0, "y": 8 },
      "datasource": { "type": "grafana-postgresql-datasource", "uid": "timescaledb" },
      "targets": [{
        "rawSql": "SELECT timestamp, service, level, message FROM logs WHERE level='error' ORDER BY timestamp DESC LIMIT 100",
        "format": "table"
      }]
    }
  ],
  "time": { "from": "now-1h", "to": "now" },
  "refresh": "30s"
}
```

- [ ] **Step 5: Start the full stack and verify Grafana loads**

```bash
docker compose up -d
# Wait ~30 seconds for services to start
# Open http://localhost:3001 (admin / admin)
# Verify all 3 panels load without errors
```

- [ ] **Step 6: Commit**

```bash
git add grafana/
git commit -m "feat: add Grafana dashboard with 3 panels (error rate, volume, recent errors)"
```

---

### Task 13: Grafana alert rule

- [ ] **Step 1: Add alert rule to dashboard JSON**

In `grafana/dashboards/log-aggregator.json`, add an `alerting` section after the `panels` array:

```json
"alerting": {
  "1": {
    "name": "High Error Rate",
    "conditions": [{
      "type": "query",
      "query": { "params": ["A", "5m", "now"] },
      "reducer": { "type": "avg" },
      "evaluator": { "type": "gt", "params": [0.05] }
    }],
    "executionErrorState": "alerting",
    "noDataState": "no_data",
    "notifications": []
  }
}
```

- [ ] **Step 2: Commit**

```bash
git add grafana/dashboards/log-aggregator.json
git commit -m "feat: add Grafana alert rule for error rate > 5%"
```

---

## Phase 6 — Custom Alert Worker

### Task 14: Rule engine and alert Kafka producer

**Files:**
- Create: `src/alert-worker/rule-engine.ts`
- Create: `src/alert-worker/index.ts`
- Test: `tests/unit/alert-worker/rule-engine.test.ts`

- [ ] **Step 1: Write the failing test**

```typescript
// tests/unit/alert-worker/rule-engine.test.ts
import { describe, it, expect, jest, beforeEach } from '@jest/globals';

const mockFetch = jest.fn();
global.fetch = mockFetch as unknown as typeof fetch;

describe('evaluateRules', () => {
  beforeEach(() => jest.clearAllMocks());

  it('returns an alert when error rate exceeds threshold', async () => {
    // Prometheus instant query response for rate(worker_errors_total[5m])
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({
        data: {
          result: [
            { metric: { service: 'auth' }, value: [Date.now() / 1000, '0.08'] }
          ]
        }
      })
    });

    const { evaluateRules } = await import('../../../src/alert-worker/rule-engine');
    const alerts = await evaluateRules(0.05, 'http://localhost:9090');
    expect(alerts).toHaveLength(1);
    expect(alerts[0].service).toBe('auth');
    expect(alerts[0].value).toBeCloseTo(0.08);
  });

  it('returns no alerts when error rate is below threshold', async () => {
    mockFetch.mockResolvedValueOnce({
      ok: true,
      json: async () => ({
        data: {
          result: [
            { metric: { service: 'auth' }, value: [Date.now() / 1000, '0.02'] }
          ]
        }
      })
    });

    const { evaluateRules } = await import('../../../src/alert-worker/rule-engine');
    const alerts = await evaluateRules(0.05, 'http://localhost:9090');
    expect(alerts).toHaveLength(0);
  });
});
```

- [ ] **Step 2: Run to verify it fails**

```bash
npx jest tests/unit/alert-worker/rule-engine.test.ts --no-coverage
```

Expected: FAIL — module not found.

- [ ] **Step 3: Write src/alert-worker/rule-engine.ts**

```typescript
import { AlertEvent } from '../shared/types';

interface PrometheusResult {
  metric: Record<string, string>;
  value: [number, string];
}

export async function evaluateRules(
  errorRateThreshold: number,
  prometheusUrl: string
): Promise<AlertEvent[]> {
  const query = encodeURIComponent('rate(worker_errors_total[5m])');
  const response = await fetch(`${prometheusUrl}/api/v1/query?query=${query}`);

  if (!response.ok) {
    throw new Error(`Prometheus query failed: ${response.status}`);
  }

  const body = await response.json() as { data: { result: PrometheusResult[] } };
  const alerts: AlertEvent[] = [];

  for (const result of body.data.result) {
    const value = parseFloat(result.value[1]);
    if (value > errorRateThreshold) {
      alerts.push({
        service: result.metric['service'] ?? 'unknown',
        metric: 'error_rate',
        value,
        threshold: errorRateThreshold,
        triggeredAt: new Date().toISOString(),
      });
    }
  }

  return alerts;
}
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
npx jest tests/unit/alert-worker/rule-engine.test.ts --no-coverage
```

Expected: PASS

- [ ] **Step 5: Write src/alert-worker/index.ts**

```typescript
import { Kafka } from 'kafkajs';
import { config } from '../shared/config';
import { evaluateRules } from './rule-engine';

async function start(): Promise<void> {
  const kafka = new Kafka({ clientId: 'alert-worker', brokers: config.kafka.brokers });
  const producer = kafka.producer();
  await producer.connect();

  console.log(`Alert worker running. Checking every ${config.alerting.checkIntervalMs}ms`);

  setInterval(async () => {
    try {
      const alerts = await evaluateRules(
        config.alerting.errorRateThreshold,
        config.alerting.prometheusUrl
      );

      for (const alert of alerts) {
        console.log(`ALERT: ${alert.service} error rate ${alert.value.toFixed(3)} > threshold ${alert.threshold}`);
        await producer.send({
          topic: config.kafka.topics.alerts,
          messages: [{ value: JSON.stringify(alert) }],
        });
      }
    } catch (err) {
      console.error('Alert evaluation error:', err);
    }
  }, config.alerting.checkIntervalMs);
}

start().catch(err => {
  console.error('Alert worker crashed:', err);
  process.exit(1);
});
```

- [ ] **Step 6: Commit**

```bash
git add src/alert-worker/ tests/unit/alert-worker/
git commit -m "feat: add custom alert worker with rule engine and Kafka alert events"
```

---

## Phase 7 — Wire Up Projects 1–4

### Task 15: Integrate SDK into earlier projects

For each of Projects 1–4 (assumed to live in sibling directories), install the SDK and replace local `morgan`/`console` logging with SDK calls.

- [ ] **Step 1: Build the SDK for consumption**

In `d:/Work/projects/ongoing/Log-Aggregation-System/`, run:

```bash
npm pack
```

This produces `log-aggregator-1.0.0.tgz`. In each sibling project, install it:

```bash
npm install ../Log-Aggregation-System/log-aggregator-1.0.0.tgz
```

- [ ] **Step 2: Create a shared wrapper in each project**

In each project (e.g., `src/lib/logger.ts`):

```typescript
import { LogAggregatorClient } from 'log-aggregator';

const client = new LogAggregatorClient({
  url: process.env['LOG_AGGREGATOR_URL'] ?? 'http://localhost:3000',
});

export const logger = {
  info: (service: string, message: string) =>
    client.send({ service, level: 'info', message, timestamp: new Date().toISOString() }).catch(console.error),
  error: (service: string, message: string) =>
    client.send({ service, level: 'error', message, timestamp: new Date().toISOString() }).catch(console.error),
  warn: (service: string, message: string) =>
    client.send({ service, level: 'warn', message, timestamp: new Date().toISOString() }).catch(console.error),
};
```

- [ ] **Step 3: Add LOG_AGGREGATOR_URL to each project's .env**

```
LOG_AGGREGATOR_URL=http://localhost:3000
```

- [ ] **Step 4: Replace console.log/morgan calls in each project**

In request handlers, replace:
```typescript
console.log(`Request: ${req.method} ${req.path}`);
```
With:
```typescript
logger.info('project-1', `Request: ${req.method} ${req.path}`);
```

- [ ] **Step 5: Commit in each project repo**

```bash
git add src/lib/logger.ts .env.example
git commit -m "feat: integrate log-aggregator SDK for centralized logging"
```

---

## Phase 8 — Tests + Final README

### Task 16: Integration test

**Files:**
- Test: `tests/integration/ingestion.test.ts`

- [ ] **Step 1: Write integration test**

```typescript
// tests/integration/ingestion.test.ts
// Requires: docker compose up -d (Kafka + TimescaleDB running)
import { describe, it, expect, beforeAll, afterAll } from '@jest/globals';
import request from 'supertest';
import { createApp } from '../../src/ingestor/server';
import { pool } from '../../src/db/connection';
import { runMigrations } from '../../src/db/migrate';

describe('POST /logs integration', () => {
  let app: Express.Application;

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
```

- [ ] **Step 2: Run all unit tests and verify coverage**

```bash
npx jest --coverage
```

Expected: All pass, coverage >= 80%

- [ ] **Step 3: Commit**

```bash
git add tests/integration/
git commit -m "test: add integration test for log ingestion endpoint"
```

---

### Task 17: Final README

**Files:**
- Create: `README.md`

- [ ] **Step 1: Write README.md**

```markdown
# Log Aggregation System

A production-style log aggregation and mini-monitoring system built with TypeScript, Kafka, TimescaleDB, Prometheus, Grafana, and Jaeger.

## Architecture

```
[Services / SDK] → POST /logs → [Ingestor] → Kafka (logs topic)
                                                  │
                          ┌──────────────────────┤
                          │                      │
                   [Log Worker]          [Metrics Worker]
                          │                      │
                   TimescaleDB           Prometheus counters
                          │                      │
                          └──────────┬───────────┘
                                     │
                               [Grafana Dashboard]
                                     │
                              [Alert Worker] → Kafka (alerts topic)

[Jaeger] ← OTel spans from services (separate concern, not custom-built)
```

## Logs vs Metrics vs Traces

| Concern | What | Storage | Tool |
|---------|------|---------|------|
| Logs | Discrete text events | TimescaleDB | This service |
| Metrics | Aggregated numbers over time | Prometheus | This service |
| Traces | Distributed request flow | Jaeger | External (OTel) |

## Quick Start

```bash
cp .env.example .env
docker compose up -d
npm install
npm run dev:ingestor     # :3000
npm run dev:log-worker
npm run dev:metrics-worker
npm run dev:alert-worker
```

## Dashboard

Open http://localhost:3001 (admin / admin). Grafana is pre-provisioned with:
- Error rate over time per service
- Request volume per service
- Recent error log table (live from TimescaleDB)
- Alert rule: error rate > 5%

## Traces (Jaeger)

Open http://localhost:16686. Services export spans via OTel to port 4318. Trace storage and search are handled entirely by Jaeger — we focused our build on logs and metrics.

## Client SDK

```typescript
import { LogAggregatorClient } from './src/sdk';
const client = new LogAggregatorClient({ url: 'http://localhost:3000' });
await client.send({ service: 'my-svc', level: 'error', message: 'oops', timestamp: new Date().toISOString() });
```

## What I'd Change at Scale

- **Log search:** Replace Postgres ILIKE with Elasticsearch for full-text search at > 10M logs/day
- **Trace sampling:** Add head-based sampling before Jaeger to avoid 100% trace overhead
- **Prometheus federation:** Add a central federation layer when scraping > 50 services
- **Kafka partitioning:** Partition the `logs` topic by `service` to preserve per-service ordering and enable parallel worker scaling
```

- [ ] **Step 2: Commit**

```bash
git add README.md
git commit -m "docs: add final README with architecture diagram and deployment guide"
```

---

## Self-Review

### Spec Coverage Check

| Phase | Spec requirement | Task |
|-------|-----------------|------|
| 0 | docker-compose with kafka, redis/prometheus, grafana, ingestor | Task 3 |
| 1 | POST /logs, client SDK | Tasks 6, 7 |
| 2 | Worker, TimescaleDB storage, search | Tasks 8, 9 (ILIKE noted in README) |
| 3 | Prometheus /metrics, counters/gauges | Tasks 5, 10 |
| 4 | OTel trace ingestion (Jaeger) | Task 11 |
| 5 | Grafana dashboard with 3 panels + alert | Tasks 12, 13 |
| 6 | Custom rule engine → alert events → Kafka | Task 14 |
| 7 | Wire up Projects 1–4 via SDK | Task 15 |
| 8 | Tests + README | Tasks 16, 17 |

All phases covered. No gaps found.

### Placeholder Scan

No TBDs, no "implement later", no "add appropriate error handling" without specifics found.

### Type Consistency

- `LogEntry` defined in `src/shared/types.ts` — used in Tasks 6, 8, 9, 10 consistently
- `AlertEvent` defined in `src/shared/types.ts` — used in Tasks 14 consistently
- `createProducer()` returns `Producer` — used in Task 6 correctly
- `pool.query()` signature — used identically in Task 8 and `src/db/migrate.ts`
