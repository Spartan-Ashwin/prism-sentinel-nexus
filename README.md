# 🌐 Prism × Sentinel Nexus Ecosystem

**Industrial-Grade Distributed Architecture for High-Concurrency Ticketing & Discovery**

The **Nexus Ecosystem** is a high-scale, production-oriented distributed system designed to address **real-time seat reservation** and **sub-millisecond data discovery** at scale.

It leverages **CQRS (Command Query Responsibility Segregation)**, **event-driven architecture**, and **Change Data Capture (CDC)** to ensure scalability, consistency, and resilience under extreme load.

---

## 🏗️ Architectural Overview

The system decouples write-heavy transactional workflows from read-optimized discovery pipelines.

### 🔄 System Flow

1. **Write Path – Sentinel**
    - Handles high-velocity seat reservations
    - Uses **Redisson Distributed Locks** and JPA `@Version` to prevent race conditions during flash sales
    - Persists events atomically using a **Polling Transactional Outbox** (`outbox_events`)

2. **Event Backbone – Kafka**
    - Outbox publisher emits domain events with broker acknowledgment
    - `prism-command-service` deduplicates redeliveries atomically via `processed_events` (`ON CONFLICT DO NOTHING`)

3. **Synchronization – Debezium CDC**
    - Monitors PostgreSQL **Write-Ahead Logs (WAL)**
    - Streams row-level changes in near real time

4. **Read Path – Prism**
    - Consumes CDC events
    - Projects data into **Elasticsearch** for fast, flexible discovery
    - Supports fuzzy search and result highlighting

---

## 🚀 Technology Stack

| Category | Technology |
|---|---|
| **Backend & Runtime** | Java 21 (Virtual Threads / Project Loom), Spring Boot 3.4.2 |
| **Source of Truth** | PostgreSQL 16 |
| **Caching & Locking** | Redis (Distributed Locking) |
| **Messaging** | Apache Kafka |
| **Change Data Capture** | Debezium |
| **Search & Discovery** | Elasticsearch 8.11 (full-text search, highlighting) |
| **Observability** | Prometheus, Grafana, Micrometer |
| **API Documentation** | OpenAPI 3.0 (Swagger UI) |

---

## 🛠️ Key Features

- **Flash Sale Resilience**
    - Prevents over-selling using Redis-based distributed locks + JPA `@Version`

- **Transactional Integrity**
    - Seat reservation and `outbox_events` commit in the same Postgres transaction before releasing the Redis lock
    - Ensures HikariCP connections are released before network I/O

- **Advanced Discovery**
    - Native Elasticsearch Query DSL
    - Fuzzy matching (e.g., `Resrvation` → `Reservation`)
    - Match highlighting using `<em>` tags

- **Fault Tolerance**
    - Exponential-backoff retries (`0.5s`, `1s`, `2s`, `4s`) for transient failures
    - Dead Letter Topics (`sentinel.public.ticketing.DLT`, `prism-cdc.public.events.DLT`) for poison messages
    - Idempotent consumer deduplication via `processed_events`

- **Industrial Hygiene**
    - Monorepo with centralized dependency management
    - Auto-generated Swagger documentation
    - Clean separation of write and read responsibilities

---

## 📊 Single-Hot-Seat Stress Benchmark

**Script:** [`Stress10K.java`](./Stress10K.java) (Java 21 virtual threads + `HttpClient`, keep-alive enabled).

### How to Run

```bash
# Warm up once on an unreserved seat, then hammer a fresh seat
curl -i -X POST http://localhost:8080/api/v1/bookings/reserve/17
java Stress10K.java 18 10000 200
```

### Results (10,000 requests, 200 in flight — Windows 11, 8 cores)

| Metric | Baseline (lock on all requests, emit inside lock) | Optimized (pre-lock fast path, emit after unlock) |
|---|---|---|
| **Total time** | 120.43 s | 24.96 s |
| **Throughput** | 83.0 req/s | 400.6 req/s |
| **p50 / p95 / p99** | 2,142 / 3,959 / 4,502 ms | 395 / 1,167 / 2,802 ms |
| **Max latency** | 5,036 ms | 5,917 ms |
| **HTTP 201 / 409 / 503 / 500** | 1 / 9,937 / 62 / 0 | 1 / 9,996 / 3 / 0 |

### Verification Summary

- **Source-of-truth verification:** `sentinel_core.seats` recorded exactly one 201 per contested seat (Seat 16 and Seat 18), each with `is_reserved = true` and `version = 1`.
- **Lock-off verification (@Version alone):** Disabling the Redisson lock under 50 concurrent requests (Seat 13) still yielded 1 × 201, 49 × 409, 0 × 500, with `version = 1`.
- **Resilience & outbox checks:**
    - Poison messages routed to `.DLT` without blocking partitions
    - Stopping Elasticsearch triggered exponential-backoff retries (8.29s across 4 retries) before DLT routing
    - Stopping Kafka verified the outbox holds `PENDING` events (Seat 21) across 15+ failed attempts and delivers them end-to-end to Elasticsearch after recovery

---

## 🚦 Getting Started

### Prerequisites

- Java 21 JDK
- Maven 3.9+
- Docker & Docker Compose

### 🧱 Infrastructure Startup

Spin up Kafka, PostgreSQL, Redis, Elasticsearch, and Debezium:

```bash
docker-compose up -d
```

### 🔁 Debezium Connector Registration (CDC)

```bash
curl -X POST http://localhost:8083/connectors/ \
  -H "Content-Type: application/json" \
  -d @infrastructure/debezium-config.json
```

### 📊 Observability & Access Points

- **Grafana Dashboard (auto-provisioned):** http://localhost:3000 (`admin` / `admin` → folder **Nexus** → *Prism x Sentinel Nexus - System Health*)
- **Prometheus Targets & Alerts:** http://localhost:9090/targets and http://localhost:9090/alerts
- **Swagger UI (Search Service):** http://localhost:8082/swagger-ui/index.html
- **Search API Endpoint:** `POST /api/v1/discovery/search`

---

## 🛡️ CI/CD, Alerting & Operational Runbooks

- **GitHub Actions CI:** [`.github/workflows/ci.yml`](./.github/workflows/ci.yml) — compiles all modules on JDK 21, runs `BookingServiceTest` (JUnit 5 + Mockito), packages JAR artifacts, and validates Bash/Python scripts, Grafana JSON, Docker Compose, and Prometheus alert rules via `promtool`.
- **Prometheus Alert Rules:** [`infrastructure/alerts.yml`](./infrastructure/alerts.yml) — alerts for service downtime, HTTP 5xx rate (>5%), booking p95 latency (>1.5s), JVM heap (>85%), and HikariCP pool saturation.
- **Grafana Provisioning:** [`infrastructure/grafana/`](./infrastructure/grafana/) — auto-provisions the Prometheus datasource and system health dashboard on `docker compose up -d`.
- **Ops Scripts:**
  - [`scripts/health-check.sh`](./scripts/health-check.sh) — checks `/actuator/health`, infra TCP/HTTP endpoints, and host disk/memory snapshot.
  - [`scripts/log-error-summary.py`](./scripts/log-error-summary.py) — parses logs for `ERROR`/`WARN`/exceptions/HTTP `5xx` with `--json` and `--fail-on-error` modes.
- **Runbooks (`docs/runbooks/`):**
  - [`kafka-dlt-spike.md`](./docs/runbooks/kafka-dlt-spike.md) — Kafka lag, `.DLT` inspection, outbox backlog triage, and safe replay.
  - [`high-latency-or-dependency-down.md`](./docs/runbooks/high-latency-or-dependency-down.md) — latency spikes, Redis lock timeouts, HikariCP/Postgres, and Elasticsearch recovery.
  - [`deploy-and-rollback.md`](./docs/runbooks/deploy-and-rollback.md) — pre-flight checks, rollout, smoke test, and rollback steps.

---

## 👤 Lead Architect

**Spartan-Ashwin**
Java Backend Engineer | Distributed Systems | Event-Driven Architectures
