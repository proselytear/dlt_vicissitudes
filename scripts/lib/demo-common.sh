#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_LIB_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "$SCRIPT_LIB_DIR/../.." && pwd)"

ORDER_PRODUCER_URL="${ORDER_PRODUCER_URL:-http://localhost:8080}"
PAYMENT_CONSUMER_URL="${PAYMENT_CONSUMER_URL:-http://localhost:8081}"
DLT_OPERATIONS_URL="${DLT_OPERATIONS_URL:-http://localhost:8082}"
PROVIDER_URL="${PROVIDER_URL:-http://localhost:8083}"
GRAFANA_URL="${GRAFANA_URL:-http://localhost:3000}"
MIMIR_URL="${MIMIR_URL:-http://localhost:9009}"
LOKI_URL="${LOKI_URL:-http://localhost:3100}"
TEMPO_URL="${TEMPO_URL:-http://localhost:3200}"
ALLOY_URL="${ALLOY_URL:-http://localhost:12345}"

log() {
    printf '[dlt-demo] %s\n' "$*"
}

die() {
    printf '[dlt-demo] ERROR: %s\n' "$*" >&2
    exit 1
}

require_command() {
    command -v "$1" >/dev/null 2>&1 || die "Required command is missing: $1"
}

compose() {
    docker compose --project-directory "$PROJECT_ROOT" "$@"
}

wait_for_url() {
    local label="$1"
    local url="$2"
    local timeout_seconds="${3:-180}"
    local started
    local now
    started="$(date +%s)"
    while true; do
        if curl -fsS --max-time 5 "$url" >/dev/null 2>&1; then
            log "$label is ready"
            return 0
        fi
        now="$(date +%s)"
        if (( now - started >= timeout_seconds )); then
            die "$label did not become ready in ${timeout_seconds}s: $url"
        fi
        sleep 2
    done
}

post_empty() {
    local url="$1"
    curl -fsS --max-time 15 -X POST "$url"
}

post_json() {
    local url="$1"
    local body="$2"
    curl -fsS --max-time 15 -X POST -H 'Content-Type: application/json' --data "$body" "$url"
}

json_number() {
    local json="$1"
    local field="$2"
    printf '%s' "$json" | tr -d '\n' | sed -nE "s/.*\"${field}\":([0-9]+).*/\1/p"
}

assert_number_at_least() {
    local actual="$1"
    local expected="$2"
    local label="$3"
    [[ "$actual" =~ ^[0-9]+$ ]] || die "$label is not numeric: '$actual'"
    (( actual >= expected )) || die "$label expected >= $expected, got $actual"
}
