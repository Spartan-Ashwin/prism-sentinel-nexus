# Runbook: Build, Deployment & Rollback

## Pre-Flight Checklist
1. Confirm CI is green on the target commit (`.github/workflows/ci.yml`: compile, `BookingServiceTest`, package, script/config validation).
2. Avoid relying on mutable `:latest` tags for production deployments — always tag releases with an immutable identifier (Git SHA or semver, e.g., `v1.2.0-<short-sha>`).
3. Verify target environment context before pushing or restarting services.

## Local / Staging Rollout
1. Start or update infrastructure and observability stack:
   ```bash
   docker compose up -d
   ```
2. Build artifacts:
   ```bash
   mvn -B clean test-compile
   mvn -B -pl sentinel-booking-service -Dtest=BookingServiceTest test
   mvn -B package -DskipTests
   ```
3. Start services (`sentinel-booking-service:8080`, `prism-command-service:8081`, `prism-search-service:8082`) using graceful shutdown (`server.shutdown: graceful` is enabled on all three).
4. Validate health and Prometheus targets:
   ```bash
   bash scripts/health-check.sh
   ```
   Confirm all targets show `UP` at `http://localhost:9090/targets`.

## Post-Deployment Verification
- Run a smoke booking check on an unused test seat and confirm it indexes into Elasticsearch:
  ```bash
  curl -i -X POST http://localhost:8080/api/v1/bookings/reserve/17
  ```
- Inspect error counts after rollout:
  ```bash
  python3 scripts/log-error-summary.py --fail-on-error /path/to/service.log
  ```

## Rollback Procedure
If `NexusServiceDown` or `NexusHigh5xxErrorRate` fires after rollout:
1. Stop traffic to the faulty revision / process.
2. Restore the previous known-good JAR or immutable container image tag.
3. Re-run `bash scripts/health-check.sh` and confirm `http://localhost:9090/alerts` clears.
4. Check `outbox_events` and `.DLT` topics (see [kafka-dlt-spike.md](./kafka-dlt-spike.md)) for any events stalled during the bad window.
