#!/usr/bin/env bash
set -Eeuo pipefail
# Git Bash on Windows rewrites container paths such as /mqtt-secrets; harmless elsewhere.
export MSYS_NO_PATHCONV=1
COMPOSE_FILE="${COMPOSE_FILE:-compose.product.yaml}"
COMPOSE=(docker compose -f "$COMPOSE_FILE")
STATE_DIR="${HEALTHCHECK_STATE_DIR:-runs/healthcheck}"
MIN_DISK_PERCENT="${HEALTHCHECK_MIN_DISK_PERCENT:-15}"
MAX_LOAD_MULTIPLIER="${HEALTHCHECK_MAX_LOAD_MULTIPLIER:-4}"
MAX_DB_GROWTH_BYTES="${HEALTHCHECK_MAX_DB_GROWTH_BYTES:-1073741824}"
mkdir -p "$STATE_DIR"
failures=0
pass() { printf 'PASS: %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; failures=$((failures + 1)); }

if "${COMPOSE[@]}" ps --status running --services | grep -qx api; then pass "api container is running"; else fail "api container is not running"; fi
if curl --fail --silent --show-error --max-time 5 "${FLEETCORE_HEALTH_URL:-http://127.0.0.1:${FLEETCORE_HTTP_PORT:-8080}/health/ready}" >/dev/null; then pass "HTTP readiness"; else fail "HTTP readiness"; fi

disk_available="$(df -P . | awk 'NR==2 {gsub("%", "", $5); print 100-$5}')"
if [ "${disk_available:-0}" -ge "$MIN_DISK_PERCENT" ]; then pass "disk space (${disk_available}% available)"; else fail "disk space (${disk_available}% available, need ${MIN_DISK_PERCENT}%)"; fi
mem_available=""
if [ -r /proc/meminfo ]; then mem_available="$(awk '/MemAvailable:/ {print int($2/1024)}' /proc/meminfo)"; fi
if [[ "$mem_available" =~ ^[0-9]+$ ]]; then
  if [ "$mem_available" -gt 128 ]; then pass "memory (${mem_available} MiB available)"; else fail "memory (${mem_available} MiB available)"; fi
else pass "memory (host metrics unavailable)"; fi
if [ -r /proc/loadavg ]; then
  load="$(awk '{print $1}' /proc/loadavg)"; cpus="$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 1)"
  if awk -v l="$load" -v c="$cpus" -v m="$MAX_LOAD_MULTIPLIER" 'BEGIN { exit !(l <= c*m) }'; then pass "CPU load (${load} on ${cpus} CPUs)"; else fail "CPU load (${load} on ${cpus} CPUs)"; fi
else pass "CPU load (host metrics unavailable)"; fi
if "${COMPOSE[@]}" exec -T db pg_isready -U fleetcore -d fleetcore >/dev/null 2>&1; then pass "Postgres reachability"; else fail "Postgres reachability"; fi
db_bytes="$("${COMPOSE[@]}" exec -T db psql -U fleetcore -d fleetcore -Atc "SELECT pg_database_size(current_database());" 2>/dev/null | tr -d '\r' | tail -n 1 || true)"
if [[ "$db_bytes" =~ ^[0-9]+$ ]]; then
  previous="$STATE_DIR/postgres-size.bytes"
  if [ -f "$previous" ]; then
    old="$(tr -dc '0-9' < "$previous")"; growth=$((db_bytes - old))
    if [ "$growth" -le "$MAX_DB_GROWTH_BYTES" ]; then pass "Postgres size ${db_bytes} bytes (growth ${growth})"; else fail "Postgres grew ${growth} bytes since last check"; fi
  else pass "Postgres size ${db_bytes} bytes (baseline recorded)"; fi
  printf '%s\n' "$db_bytes" > "$previous"
else fail "could not read Postgres database size"; fi
if "${COMPOSE[@]}" exec -T broker mosquitto_pub -h 127.0.0.1 -u fleetcore-health -P "$("${COMPOSE[@]}" exec -T broker cat /mqtt-secrets/service | tr -d '\r\n')" -t fleetcore/healthcheck -q 1 -n >/dev/null 2>&1; then pass "MQTT broker reachability"; else fail "MQTT broker reachability"; fi
if [ -n "${HEALTHCHECK_DEVICE_ID:-}" ] && [ -n "${HEALTHCHECK_DEVICE_TOKEN:-}" ]; then
  if python3 scripts/healthcheck_receipt.py "${FLEETCORE_HEALTH_URL:-http://127.0.0.1:${FLEETCORE_HTTP_PORT:-8080}}" "$HEALTHCHECK_DEVICE_ID" "$HEALTHCHECK_DEVICE_TOKEN"; then pass "telemetry receipt round-trip"; else fail "telemetry receipt round-trip"; fi
else fail "telemetry receipt round-trip (set HEALTHCHECK_DEVICE_ID and HEALTHCHECK_DEVICE_TOKEN)"; fi
if [ "$failures" -eq 0 ]; then printf 'HEALTHY: all checks passed\n'; else printf 'UNHEALTHY: %s check(s) failed\n' "$failures" >&2; exit 1; fi
