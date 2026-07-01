# Architecture Decisions

## Traces: Jaeger (not a custom OTLP endpoint)

**Decision:** OTel spans are forwarded directly to Jaeger via OTLP HTTP (port 4318).
We do not build a custom trace storage backend.

**Why:** Building a full trace backend would duplicate Jaeger's storage model (span indexing,
dependency graph, sampling) and add significant scope with minimal interview value. The
meaningful engineering work in this project is log ingestion, metrics aggregation, and
custom alerting — all of which we built. Jaeger is an external integration, not an internal
implementation.

**How to use:**
- Jaeger UI: http://localhost:16686
- OTLP HTTP endpoint: http://localhost:4318 (for services exporting spans)
- OTLP gRPC endpoint: http://localhost:4317

**What we built vs. what we integrated:**

| Concern | Built here | Integrated |
|---------|-----------|------------|
| Log ingestion | ✅ POST /logs → Kafka → TimescaleDB | |
| Metrics aggregation | ✅ Prometheus counters via worker | |
| Custom alerting | ✅ Rule engine → Kafka alerts topic | |
| Distributed traces | | ✅ Jaeger (OTel OTLP export) |
| Dashboards | | ✅ Grafana (connected to our data) |

**At scale:** A production trace pipeline would add head-based sampling before the collector
to avoid 100% trace overhead, and potentially replace Jaeger with Tempo (Grafana-native) for
tighter dashboard integration.
