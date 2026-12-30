#!/usr/bin/env bash
set -euo pipefail

# Health check for Prism x Sentinel Nexus local services and core infrastructure.
# Exits with code 0 if all checked endpoints are healthy, or 1 if any check fails.

FAILURES=0

check_http() {
  local name="$1"
  local url="$2"
  local expect="${3:-200}"
  local code

  code="$(curl -s -o /dev/null -w "%{http_code}" --max-time 3 "$url" || true)"
  if [[ "$code" == "$expect" ]]; then
    printf "[OK]   %-28s %s (HTTP %s)\n" "$name" "$url" "$code"
  else
    printf "[FAIL] %-28s %s (HTTP %s, expected %s)\n" "$name" "$url" "${code:-ERR}" "$expect"
    FAILURES=$((FAILURES + 1))
  fi
}

check_tcp() {
  local name="$1"
  local host="$2"
  local port="$3"

  if (echo >"/dev/tcp/${host}/${port}") >/dev/null 2>&1; then
    printf "[OK]   %-28s %s:%s (TCP reachable)\n" "$name" "$host" "$port"
  else
    printf "[FAIL] %-28s %s:%s (TCP unreachable)\n" "$name" "$host" "$port"
    FAILURES=$((FAILURES + 1))
  fi
}

echo "=== Nexus Application Health ==="
check_http "sentinel-booking-service" "http://localhost:8080/actuator/health"
check_http "prism-command-service"    "http://localhost:8081/actuator/health"
check_http "prism-search-service"     "http://localhost:8082/actuator/health"

echo ""
echo "=== Infrastructure & Observability ==="
check_tcp  "sentinel-postgres"        "localhost" "5432"
check_tcp  "prism-postgres"           "localhost" "5433"
check_tcp  "sentinel-redis"           "localhost" "6379"
check_tcp  "nexus-kafka"              "localhost" "9092"
check_http "prism-debezium"           "http://localhost:8083/connectors"
check_http "prism-elasticsearch"      "http://localhost:9200/_cluster/health"
check_http "nexus-prometheus"         "http://localhost:9090/-/healthy"
check_http "nexus-grafana"            "http://localhost:3000/api/health"

echo ""
echo "=== Host Snapshot ==="
if command -v df >/dev/null 2>&1; then
  df -h / | awk 'NR==2 {printf "Disk (/): %s used of %s (%s)\n", $3, $2, $5}'
fi
if command -v free >/dev/null 2>&1; then
  free -h | awk '/^Mem:/ {printf "Memory:   %s used of %s (available: %s)\n", $3, $2, $7}'
fi

echo ""
if [[ "$FAILURES" -gt 0 ]]; then
  echo "Result: ${FAILURES} check(s) FAILED."
  exit 1
fi

echo "Result: All checks PASSED."
