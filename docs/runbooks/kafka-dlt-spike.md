# Runbook: Kafka DLT Spike & Outbox Backlog

## Scope
Applies to the asynchronous event pipeline across:
- `sentinel-booking-service` (`OutboxPublisher`, `outbox_events` table, topic `sentinel.public.ticketing`)
- `prism-command-service` (`SentinelIngestor`, group `prism-ingest-group`, DLT `sentinel.public.ticketing.DLT`)
- `prism-search-service` (`EventProjector`, group `prism-search-group`, topic `prism-cdc.public.events`, DLT `prism-cdc.public.events.DLT`)

## Symptoms
- Messages appearing in `*.DLT` topics
- `PENDING` or `FAILED` rows accumulating in `sentinel_core.outbox_events`
- Booking succeeds (`HTTP 201`) but events do not appear in `prism-elasticsearch` search results

## Step 1: Verify Service & Infrastructure Health
```bash
bash scripts/health-check.sh
```
Check Debezium connector state:
```bash
curl -s http://localhost:8083/connectors?expand=status | python3 -m json.tool
```

## Step 2: Check Consumer Group Lag & DLT Counts
```bash
# Inspect lag for both consumer groups
docker exec -it nexus-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 --describe --group prism-ingest-group

docker exec -it nexus-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 --describe --group prism-search-group

# Peek messages in DLT topics without modifying offsets
docker exec -it nexus-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic sentinel.public.ticketing.DLT --from-beginning --timeout-ms 5000

docker exec -it nexus-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic prism-cdc.public.events.DLT --from-beginning --timeout-ms 5000
```

## Step 3: Check Outbox Table (If Kafka Was Unavailable)
```bash
docker exec -it sentinel-postgres psql -U sentinel_user -d sentinel_core \
  -c "SELECT status, COUNT(*), MAX(attempts) FROM outbox_events GROUP BY status;"
```
- `OutboxPublisher` retries up to `8` times with exponential backoff (`5s` to `60s`).
- Once Kafka recovers, `PENDING` events automatically drain.
- For `FAILED` rows after root cause is fixed, reset carefully:
  ```sql
  UPDATE outbox_events
  SET status = 'PENDING', attempts = 0, next_retry_at = NOW()
  WHERE status = 'FAILED';
  ```

## Step 4: Root Cause Triage & Recovery
- **Non-retryable exceptions** (`JsonProcessingException`, `IllegalArgumentException`) skip retries and go straight to `.DLT`. Inspect payload schema before replaying.
- **Transient downstream failure** (e.g., Elasticsearch down): restore the service first, verify via `scripts/health-check.sh`, then replay valid `.DLT` records back onto the source topic.
- **Duplicate safety:** Replaying events to `sentinel.public.ticketing` is safe because `prism-command-service` deduplicates atomically via `processed_events` (`ON CONFLICT DO NOTHING`).
