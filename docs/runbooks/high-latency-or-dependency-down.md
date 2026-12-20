# Runbook: High Latency, 5xx Spikes, or Dependency Down

## Triggering Alerts
- `NexusServiceDown` (critical)
- `NexusHigh5xxErrorRate` (critical)
- `NexusHighBookingLatencyP95` (warning — p95 > 1.5s for 2m)
- `NexusHighJvmHeapUsage` (warning — heap > 85% for 2m)
- `NexusHikariPoolSaturation` (warning — pending DB connections > 0 for 1m)

## Step 1: Triage Scope
```bash
bash scripts/health-check.sh
```
Open Grafana (`http://localhost:3000`, dashboard **Prism x Sentinel Nexus - System Health**) and Prometheus Alerts (`http://localhost:9090/alerts`) to confirm which service and metric spiked.

## Step 2: Check Logs & Error Signatures
```bash
# Summarize recent container or redirected app logs
python3 scripts/log-error-summary.py --top 5 /path/to/service.log
```
On Linux hosts, inspect ports, CPU/memory, and open processes:
```bash
ss -tulnp | grep -E '8080|8081|8082|5432|5433|6379|9092|9200'
free -h
df -h
```

## Step 3: Dependency-Specific Checks
- **Redis down / lock acquisition timeouts (`HTTP 503`):**
  - Check `docker ps --filter name=sentinel-redis` and `docker exec sentinel-redis redis-cli ping`.
  - Look for `Acquisition timeout for SeatID` warnings in `sentinel-booking-service` logs (wait time is `5s`, lease `10s`).
- **PostgreSQL / HikariCP saturation:**
  - Check active sessions in `sentinel_core`:
    ```bash
    docker exec -it sentinel-postgres psql -U sentinel_user -d sentinel_core \
      -c "SELECT state, COUNT(*) FROM pg_stat_activity GROUP BY state;"
    ```
  - Remember: `SentinelHikariPool` and `prism-command-hikari-pool` are capped at `20` connections.
- **Elasticsearch down (`prism-search-service` errors / DLT growth):**
  - `curl -s http://localhost:9200/_cluster/health?pretty`
  - Restart container if unhealthy: `docker compose restart prism-elastic`.

## Step 4: Verify Recovery
1. Confirm alerting rules return to green on `http://localhost:9090/alerts`.
2. Re-run `bash scripts/health-check.sh` and verify exit code `0`.
3. Capture root cause, timeline, and follow-up action items in a post-incident note.
