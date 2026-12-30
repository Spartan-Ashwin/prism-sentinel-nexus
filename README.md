# Prism Sentinel Nexus

High-concurrency ticket reservation and event discovery platform built with Java 21, Spring Boot 3.4, PostgreSQL 18, Redis, Kafka 4.0, Debezium CDC, and Elasticsearch 8.11.

## 1. Problem Statement

### The Problem
During a flash sale, thousands of users attempt to reserve the same small pool of seats at the exact same moment. A naive web service backed by a relational database fails in three distinct ways:
1. **Overselling under concurrency:** Check-then-update logic allows multiple concurrent requests to read a seat as available and create conflicting reservations.
2. **Stalled write paths:** Coupling full-text search updates or synchronous message publishing to the reservation transaction holds database connections open during network I/O and turns transient downstream outages into failed ticket sales.
3. **Silent drift after partial failures:** Expired seat holds, duplicate Kafka deliveries, and late payment confirmations can leave the booking database, payment ledger, and search index out of sync.

### How I Arrived at This Problem Statement
The first version of this project proved basic locking and outbox publishing against a single hardcoded event (`Grand Central Concert 2025`), and `prism-search-service` only indexed strings like `Seat Reservation: 17`. When I reviewed the system from an end-user and senior-reviewer perspective, the core engineering gap was clear: there was no real event catalog, no booking ownership or hold-expiry lifecycle, no idempotency key on retries, no proof of how each locking layer behaves when another layer fails, and no safe way to demonstrate failure recovery. I redesigned the system around explicit concurrency invariants, a two-step hold/confirm lifecycle tied to the payment pipeline, and a live verification harness that measures every claim against real containers.

---

## 2. Tech Stack and Rationale

| Layer | Choice | Why Selected (and Trade-offs) |
|---|---|---|
| Runtime & API | Java 21 (Virtual Threads), Spring Boot 3.4.2 | High I/O concurrency with simple blocking JDBC/HTTP code; avoids reactive complexity while keeping thread overhead low. |
| Write Store | PostgreSQL 16/18 (`wal_level=logical`) | Strong ACID semantics, row-level `SELECT ... FOR UPDATE`, partial unique indexes, sequences for monotonic fencing tokens, and native logical decoding via `pgoutput`. |
| Distributed Lock | Redis 7 + Redisson | Fast mutex on contested seat keys to shed contention before hammering the database. Treated strictly as an efficiency optimization, never as the sole correctness guarantee. |
| Event Backbone | Apache Kafka 4.0 (KRaft) | Durable, partitioned event log decoupling reservation writes from downstream ingestion. KRaft removes the Zookeeper operational footprint and lowers RAM usage. |
| CDC Pipeline | Debezium Connect `2.7.3.Final` (`pgoutput`) | Streams committed row changes directly from PostgreSQL WAL instead of polling application tables, cutting capture latency and eliminating read amplification. |
| Read / Search Store | Elasticsearch 8.11.1 | Purpose-built inverted index for typo-tolerant fuzzy discovery (`Concrt` -> `Concert`) and term highlighting. Kept strictly as a derived, rebuildable projection. |
| Observability & CI | Prometheus, Grafana, Micrometer, Testcontainers 2.0.3, GitHub Actions | Exposes latency histograms and failure signals; Testcontainers validates SQL concurrency invariants against real PostgreSQL rather than H2 mocks. |

---

## 3. High-Level Design

The platform separates the strongly consistent **write path** (Sentinel) from the eventually consistent **read/discovery path** (Prism), connected by a transactional outbox, Kafka, and Debezium CDC.

```mermaid
flowchart LR
    Client["Client / Demo Console (5173)"] --> GW["Demo Gateway BFF (8090)"]
    GW --> Booking["sentinel-booking-service (8080)"]
    Booking --> Redis["Redis 7 (Redisson Lock)"]
    Booking --> PG1["PostgreSQL (sentinel_core)\nevents, seats, bookings, outbox_events, drift_incidents"]
    Booking -. "Payment Saga / Refund" .-> Pay["Payment Pipeline (8091-8094)"]
    PG1 -- "Outbox Publisher" --> Kafka["Apache Kafka 4.0"]
    Kafka --> Cmd["prism-command-service (8081)\nprocessed_events dedupe + DLT"]
    Cmd --> PG2["PostgreSQL (prism_core, wal_level=logical)\nevents"]
    PG2 -- "WAL (pgoutput)" --> Deb["Debezium Connect (8085)"]
    Deb --> KafkaCDC["Kafka Topic\nprism-cdc.public.events"]
    KafkaCDC --> Search["prism-search-service (8082)"]
    Search --> ES["Elasticsearch 8.11.1"]
    Search -. "Tier-1 Safe Reindex" .-> Booking
```

### How This Solves the Problem
- **Correctness stays inside PostgreSQL:** Even if Redis stalls, restarts, or drops a lock lease, PostgreSQL enforces seat state transitions, monotonic fencing tokens, `@Version`, and partial unique indexes inside short transactions.
- **No network I/O inside DB transactions:** Outbox events commit atomically alongside seat and booking changes, releasing HikariCP connections before talking to Kafka or the payment service.
- **Eventual consistency without silent financial corruption:** Elasticsearch lag is treated as a Tier-1 derived projection drift (safe to rebuild from PostgreSQL). Booking-vs-Payment mismatches are never silently overwritten; they follow an explicit idempotent confirmation or conflict/auto-refund workflow.

---

## 4. Demo (GIF / Video)

- **Recorded walkthrough:** `[ADD_DEMO_GIF_OR_VIDEO_URL_AFTER_RECORDING]`
- **Local interactive console:** Start the unified stack from `F:\projects\README.md`, then open `http://localhost:5173` (tabs: Dashboard, Events & Checkout Saga, Race Lab, Reliability & Pipeline, Security Lab, Provider & Messaging).
- **Recommended 10-minute walkthrough:** Show Events & fuzzy search (`Concrt`), run Race Lab (`NO_GUARDS` vs `FENCING_ONLY` vs `FULL_PROTECTION`), hold/confirm a seat and send a duplicate webhook (`0` refunds), pause outbox/inject consumer failure, and inspect a booking pipeline trace.

---

## 5. Low-Level Design

### 5.1 Database Schema and Invariants (`sentinel-booking-service/src/main/resources/db/schema-contract.sql`)

| Table / Object | Key Columns & Constraints | Purpose |
|---|---|---|
| `seat_fencing_seq` | PostgreSQL `SEQUENCE` | Strictly monotonic fencing token source that survives Redis restarts. |
| `public.events` | `id`, `name`, `venue`, `event_date`, `category`, `total_seats` | Real event catalog replacing hardcoded event strings. |
| `public.seats` | `id`, `event_id`, `seat_number`, `price`, `status`, `current_booking_id`, `last_fencing_token BIGINT NOT NULL DEFAULT 0`, `version BIGINT NOT NULL DEFAULT 0` | Row-level seat state guarded by both fencing token and optimistic version. |
| `public.bookings` | `id`, `seat_id`, `user_email`, `status` (`HELD`/`CONFIRMED`/`CANCELLED`/`EXPIRED`), `idempotency_key UNIQUE`, `payment_tx_ref`, `expires_at`, `confirmed_at`, `release_reason`, `version` | Full booking lifecycle with retry idempotency and expiry contract. |
| `uq_active_booking_per_seat` | Partial `UNIQUE INDEX` on `bookings(seat_id) WHERE status IN ('HELD', 'CONFIRMED')` | Blocks duplicate active `INSERT`s while keeping `EXPIRED`/`CANCELLED` history. |
| `uq_booking_payment_tx_ref` | Partial `UNIQUE INDEX` on `bookings(payment_tx_ref) WHERE payment_tx_ref IS NOT NULL` | Prevents a single payment from confirming two bookings. |
| `public.drift_incidents` | `UNIQUE(booking_id, payment_tx_ref, incident_type)`, `status` (`OPEN`/`AUTO_REFUNDED`/`MANUAL_REVIEW`) | Deduplicates late/conflicting webhook incidents and tracks compensation outcome. |
| `demo_unguarded.*` | Separate schema without partial unique index | Isolates `NO_GUARDS` and `FENCING_ONLY` Race Lab runs without weakening `public`. |

### 5.2 Strict Lock Ordering and Concurrency Flows

Every flow (**Hold**, **Expired Hold Re-Acquire**, **Confirm**, **Cancel**, **Background Expiry**) locks rows in the exact same order to prevent AB-BA deadlocks:
1. If starting from `booking_id`, read the immutable `seat_id` first.
2. Lock `public.seats` row (`SELECT ... FOR UPDATE`).
3. Lock `public.bookings` row(s) (`SELECT ... FOR UPDATE`).
4. Batch expiry sorts due rows by `ORDER BY seat_id ASC` so concurrent expiry workers cannot deadlock.

```mermaid
sequenceDiagram
    participant C as Client / Webhook
    participant S as HoldConfirmService
    participant PG as PostgreSQL
    participant P as Payment Service

    C->>S: confirmBooking(bookingId, paymentTxRef)
    S->>PG: SELECT seat_id FROM bookings WHERE id = ?
    Note over S,PG: Short transaction (no HTTP calls inside)
    S->>PG: SELECT id FROM seats WHERE id = ? FOR UPDATE
    S->>PG: SELECT id, status, payment_tx_ref, expires_at FROM bookings WHERE id = ? FOR UPDATE
    S->>PG: UPDATE bookings SET status='CONFIRMED', payment_tx_ref=?, confirmed_at=clock_timestamp()<br/>WHERE id=? AND status='HELD' AND expires_at > clock_timestamp()
    alt 1 row updated
        S->>PG: UPDATE seats SET status='CONFIRMED' WHERE id=? AND current_booking_id=?
        S->>PG: INSERT outbox_events ('BOOKING_CONFIRMED')
        S-->>C: 200 CONFIRMED
    else 0 rows updated
        S->>PG: Re-read locked booking (status, payment_tx_ref)
        alt CONFIRMED with same payment_tx_ref
            S-->>C: 200 ALREADY_CONFIRMED_SAME_PAYMENT (no refund)
        else EXPIRED / CANCELLED / different payment_tx_ref
            S->>PG: INSERT drift_incidents ON CONFLICT DO NOTHING
            S->>P: POST /api/payments/{ref}/refund (Idempotency-Key: refund:{txRef})
            S-->>C: 409 CONFLICT (AUTO_REFUNDED or MANUAL_REVIEW)
        end
    end
```

### 5.3 Key API Endpoints

- `GET /api/v1/events`, `GET /api/v1/events/{id}`, `POST /api/v1/events`
- `POST /api/v1/bookings/hold/{seatId}` (`Idempotency-Key` supported)
- `POST /api/v1/bookings/{bookingId}/confirm`
- `POST /api/v1/bookings/{bookingId}/cancel`
- `GET /api/v1/bookings/{bookingId}/trace`
- `POST /api/v1/discovery/search`, `GET /api/v1/discovery/activity`, `POST /api/v1/discovery/reindex`
- `DEMO_MODE=true` controls: `/api/v1/demo/outbox`, `/api/v1/demo/toggles`, `/api/v1/demo/unguarded/*`, `/api/v1/demo/drift-incidents`, `/api/v1/demo/expire-now`, `/api/v1/demo/reset`

### 5.4 Measured Benchmarks

#### Prior Single-Hot-Seat Stress Benchmark (`Stress10K.java`, 10,000 req, 200 in flight)
| Metric | Baseline | Optimized (pre-lock fast reject, emit after unlock) |
|---|---|---|
| Throughput | 83.0 req/s | 400.6 req/s |
| p50 / p95 / p99 | 2,142 / 3,959 / 4,502 ms | 395 / 1,167 / 2,802 ms |
| HTTP 201 / 409 / 503 / 500 | 1 / 9,937 / 62 / 0 | 1 / 9,996 / 3 / 0 |

#### Live Docker PostgreSQL 18 Race Lab (`2026-12-31`, 200 req, 40 threads, `linux/aarch64`, 8 GB RAM)
| Mode | Schema | Pattern | 201 | 409 | Err | DB Rows | Double Booked | p50 | p95 | p99 | RPS |
|---|---|---|---:|---:|---:|---:|---|---:|---:|---:|---:|
| `NO_GUARDS` | `demo_unguarded` | `HOT` | 11 | 189 | 0 | 11 | Yes | 166 ms | 310 ms | 342 ms | 202.8 |
| `FENCING_ONLY` | `demo_unguarded` | `HOT` | 27 | 173 | 0 | 27 | Yes* | 317 ms | 488 ms | 612 ms | 132.0 |
| `FULL_PROTECTION` | `public` | `HOT` | 1 | 199 | 0 | 1 | No | 179 ms | 249 ms | 255 ms | 205.8 |
| `FULL_PROTECTION` | `public` | `SPREAD` (20 seats) | 20 | 180 | 0 | 20 | No | 122 ms | 166 ms | 193 ms | 311.0 |

\*See Challenge 1 below for why `FENCING_ONLY` produced 27 rows.

#### Outbox Polling (1s fixedDelay) vs PostgreSQL Logical WAL Decoding (20 samples)
| Mechanism | Min | p50 | p95 | Max |
|---|---:|---:|---:|---:|
| `LOGICAL_WAL_CDC` (`pg_logical_slot_get_changes`) | 17 ms | 23 ms | 57 ms | 57 ms |
| `OUTBOX_POLL_1000` (1s fixed-delay polling) | 183 ms | 624 ms | 1,085 ms | 1,085 ms |

#### Live Verification Summary (`2026-12-31`)
- Unit tests: `sentinel-booking-service` **6/6 passed**.
- Testcontainers integration suite (`BookingContractIT` on `quay.io/debezium/postgres:18`, Testcontainers `2.0.3`): **5/5 passed, 0 skipped**.
- Live Gateway HTTP Race Lab (`50 req / 20 conc`, `FULL_PROTECTION HOT`): `1 x 201`, `49 x 409`, `0` errors, `doubleBooked=false`, `p50=382 ms`, `p95=933 ms`, `35.0 RPS`.
- Live Debezium `2.7.3.Final` (`pgoutput`, `prism-events-connector` `RUNNING`): captured `DEBEZIUM_LIVE_386438813` (`txId=819`, `lsn=30784832`) on `prism-cdc.public.events` (`19` messages processed).
- Live Elasticsearch `8.11.1`: Postgres -> ES reindex succeeded (`reindexed=1`); typo search `"Concrt"` returned `"Live Test Concert"` with highlight `Live Test <em>Concert</em>`.

---

## 6. Challenges and How I Overcame Them

1. **Why a monotonic fencing token alone still double-booked 27 times:**
   When I ran the `FENCING_ONLY` benchmark against `demo_unguarded` with 200 concurrent requests, I expected at most one winner and instead got 27 bookings. Tracing the SQL made it obvious: `WHERE last_fencing_token < :token` rejects a *stale lower* token (`10` arriving after `11` updates 0 rows), but it happily lets *newer increasing* tokens (`1 -> 2 -> ... -> 27`) overwrite an already-held seat when `status = 'AVAILABLE'` and the partial unique index are absent. That forced a clear mental model and documentation split: fencing tokens prevent out-of-order lock regression, `@Version` / status predicates prevent overwriting a claimed row, and the partial unique index enforces the active-row invariant at the storage layer.

2. **PostgreSQL `NOW()` and `EvalPlanQual` during late confirmation:**
   My first draft used a single `UPDATE bookings ... WHERE id = ? AND status = 'HELD' AND expires_at > NOW()`. Two subtle PostgreSQL behaviors break that under contention: `NOW()` is frozen at transaction start (so a transaction waiting on a lock past `expires_at` still sees the old timestamp), and even with `clock_timestamp()`, re-evaluation after a row-lock wait where the holder rolls back without modifying the tuple is subtle. The fix was two-step inside a short transaction: acquire `SELECT ... FOR UPDATE` on `seats` then `bookings` first, and only then run the separate `UPDATE` statement checking `expires_at > clock_timestamp()`.

3. **Expired holds blocking the partial unique index (`23505`) when the background job lags:**
   Adding `uq_active_booking_per_seat` immediately created a new edge case: if a hold's `expires_at` passed before the scheduled expiry job ran, a new user trying to hold the same seat hit a `23505` unique violation. I solved it by expiring stale `HELD` rows and releasing the corresponding `seats` row (`WHERE id = ? AND status = 'HELD' AND current_booking_id = :expiredId`) inside the same short transaction before inserting the new hold.

4. **Preventing false refunds on duplicate payment success webhooks:**
   Initially, a `0`-row confirm update looked identical to a conflict and would have triggered an auto-refund even when the booking was already confirmed by the same payment. Setting `payment_tx_ref` atomically inside the confirm `UPDATE` and re-reading the locked row when `updated == 0` cleanly separates idempotent duplicate webhooks (`200`, zero refund) from genuine conflicts (unique `drift_incidents` row + idempotent auto-refund).

5. **Real tooling friction on Windows ARM64:**
   Running `BookingContractIT` initially skipped all 5 tests because Spring Boot 3.4.2's BOM pulled Testcontainers `1.20.4`, which returned HTTP `400` against Docker Engine `29.10.2`. Bumping `<testcontainers.version>` to `2.0.3` resolved it cleanly and booted `quay.io/debezium/postgres:18` in `1.84s`. I also hit low disk space on `C:` (truncated Maven POM cache) and switched local Maven/npm work to `F:\m2\repository` and `F:\npm-cache` without deleting existing files. Finally, `prism-events-connector` showed schema mismatches during my first manual test insert (`version`/`created_at` columns do not exist on `prism_core.public.events`), which inspecting `\d public.events` caught right away before verifying the live CDC envelope.

---

## Operational Runbooks & CI
- CI workflow: [`.github/workflows/ci.yml`](./.github/workflows/ci.yml)
- Runbooks: [`docs/runbooks/`](./docs/runbooks/)
- Alerts & Grafana: [`infrastructure/alerts.yml`](./infrastructure/alerts.yml), [`infrastructure/grafana/`](./infrastructure/grafana/)
