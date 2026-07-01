# Project 5: Log Aggregation / Mini-Monitoring System — Build Roadmap
 
This is where Kafka, OpenTelemetry, and dashboarding finally combine — and it can literally monitor Projects 1–4 if you wire it up that way.
 
---
 
## Phase 0: Setup
 
- [ ] Create repo `log-aggregator`
- [ ] Install: `express kafkajs ioredis dotenv`, plus a time-series-friendly store — either keep using Redis for short-term aggregates, or add a proper time-series DB (Prometheus, or TimescaleDB on top of Postgres) for this project specifically
- [ ] `docker-compose.yml` with: `kafka`, `redis` (or `prometheus`), `grafana`, `ingestor` (your service), and optionally re-point Projects 1–4's containers to send logs here (stretch goal, do it last)
**Goal:** the most infra-heavy setup so far — budget extra time here.
 
---
 
## Phase 1: Log ingestion endpoint
 
- [ ] `POST /logs` — accepts `{ service, level, message, timestamp, traceId? }`, produces to a `logs` Kafka topic
- [ ] Build a tiny client library/SDK (`logAggregatorClient.send(...)`) that other services (your earlier projects) can import to push logs here instead of hand-crafting HTTP calls each time
**Goal:** ingestion path proven, plus a reusable client for later integration.
 
---
 
## Phase 2: Log processing worker
 
- [ ] Worker consumes from the `logs` topic
- [ ] Parses and stores logs — simplest: write to Postgres/Timescale table indexed by `service`, `level`, `timestamp`
- [ ] Add basic full-text or pattern search capability (Postgres `ILIKE` is fine to start; mention Elasticsearch as the "real" production answer in README without necessarily building it)
**Goal:** durable, queryable log storage.
 
---
 
## Phase 3: Metrics aggregation
 
- [ ] Separate from raw logs: track counters/gauges (e.g., request count, error count, latency histogram) per service
- [ ] If using Prometheus: expose a `/metrics` endpoint in Prometheus format from each service (including your earlier projects, if you circle back) and let Prometheus scrape it
- [ ] If using Redis-only approach: aggregate counts into Redis (e.g., `INCR` per service+metric+time-bucket) and build your own query endpoint
**Goal:** distinguish "logs" (discrete events) from "metrics" (aggregated numbers) — a real distinction worth explaining in interviews.
 
---
 
## Phase 4: OpenTelemetry trace ingestion
 
- [ ] Accept trace spans (OTel already has exporters that can send to a custom collector, or simplest: just forward to Jaeger directly and link it from your dashboard rather than reimplementing trace storage)
- [ ] If you want to go deeper: build a minimal OTLP-compatible endpoint that receives spans and stores them, instead of relying purely on Jaeger
- [ ] Document the decision you made here either way — building a full trace backend is a big lift, and it's fine to say "I used Jaeger for trace storage and focused my own build on logs/metrics aggregation"
**Goal:** know the boundary of what you built vs. what you integrated — interviewers respect this distinction.
 
---
 
## Phase 5: Dashboard (Grafana)
 
- [ ] Connect Grafana to your data source (Prometheus, or Postgres/Timescale if that's what you used)
- [ ] Build at least 3 panels: error rate over time, request volume per service, p95 latency per service
- [ ] Add a simple alert rule (e.g., error rate > 5% triggers a Grafana alert) — even if the notification channel is just a webhook to a dummy endpoint, having an alert rule defined is a good talking point
**Goal:** visual, demoable output — this is the project you'll actually screen-share in an interview.
 
---
 
## Phase 6: Alerting logic (custom, optional depth)
 
- [ ] Beyond Grafana's built-in alerting, build a small rule engine of your own: e.g., a worker that periodically checks aggregated metrics against thresholds and produces an "alert" event to a Kafka topic
- [ ] Consume alert events and log them / send to a webhook
- [ ] Document why real systems (PagerDuty, Opsgenie) exist — you're building a toy version to understand the concept, not replacing them
**Goal:** shows you understand alerting as a system, not just a Grafana checkbox.
 
---
 
## Phase 7: Wire up Projects 1–4 to report here (stretch, do last)
 
- [ ] Go back to Projects 1–4, add the log aggregator client SDK from Phase 1
- [ ] Have each project's services push logs/metrics here instead of (or in addition to) local `morgan`/console logging
- [ ] This turns your 5 projects into one connected portfolio narrative: "I built monitoring infrastructure and then used it to observe my other systems" — this is a genuinely strong interview story
**Goal:** the payoff for sequencing all these projects together instead of building them in isolation.
 
---
 
## Phase 8: Tests + final README
 
- [ ] Tests for ingestion endpoint, aggregation correctness, alert rule evaluation
- [ ] README must include:
  - Architecture diagram (ingestion → Kafka → workers → storage → Grafana, plus client SDK feeding in from other services)
  - Logs vs. metrics vs. traces distinction explained
  - Screenshot of your Grafana dashboard
  - Alert rule example
  - Note on what's hand-built vs. what's integrated (Jaeger, Grafana)
  - What you'd change at scale (Elasticsearch for log search, Prometheus federation, sampling strategies for high-volume tracing)
---