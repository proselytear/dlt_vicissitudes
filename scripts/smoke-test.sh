#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/demo-common.sh
source "$SCRIPT_DIR/lib/demo-common.sh"

require_command curl
require_command docker

cleanup() {
    if [[ "${SMOKE_KEEP_DATA:-false}" != 'true' ]]; then
        "$SCRIPT_DIR/reset-demo.sh" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

assert_contains() {
    local value="$1"
    local expected="$2"
    local label="$3"
    [[ "$value" == *"$expected"* ]] || die "$label does not contain '$expected'"
    log "$label passed"
}

wait_for_body() {
    local label="$1"
    local expected="$2"
    local timeout_seconds="$3"
    shift 3
    local started
    local now
    local body=''
    started="$(date +%s)"
    while true; do
        body="$(curl -fsS --max-time 10 "$@" 2>/dev/null || true)"
        if [[ "$body" == *"$expected"* ]]; then
            log "$label passed"
            printf '%s' "$body"
            return 0
        fi
        now="$(date +%s)"
        if (( now - started >= timeout_seconds )); then
            die "$label did not contain '$expected' in ${timeout_seconds}s; last response: ${body:0:500}"
        fi
        sleep 2
    done
}

"$SCRIPT_DIR/wait-for-stack.sh"
"$SCRIPT_DIR/reset-demo.sh"

log 'Checking Kafka topics'
topics="$(compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list)"
for topic in order-events order-events-retry-1000 order-events-retry-5000 order-events-dlt \
    order-events-replay order-events-business-rejections payment-processing-incidents; do
    assert_contains "$topics" "$topic" "Kafka topic $topic"
done

log 'Checking PostgreSQL and Flyway-created schema'
compose exec -T postgres pg_isready -U dlt -d dlt_lab >/dev/null
tables="$(compose exec -T postgres psql -U dlt -d dlt_lab -Atc \
    "select count(*) from pg_tables where schemaname='public' and tablename in ('payments','dlt_incidents','dlt_replay_attempts');")"
assert_number_at_least "$tables" 3 'required PostgreSQL table count'

log 'Checking Grafana provisioning'
datasources="$(curl -fsS --max-time 10 -u admin:admin "$GRAFANA_URL/api/datasources")"
assert_contains "$datasources" '"uid":"mimir"' 'Grafana Mimir datasource'
assert_contains "$datasources" '"uid":"loki"' 'Grafana Loki datasource'
assert_contains "$datasources" '"uid":"tempo"' 'Grafana Tempo datasource'
dashboards="$(curl -fsS --max-time 10 -u admin:admin "$GRAFANA_URL/api/search?type=dash-db")"
assert_contains "$dashboards" '"uid":"dlt-01-system"' 'Grafana system dashboard'
assert_contains "$dashboards" '"uid":"dlt-12-reference"' 'Grafana final-reference dashboard'
assert_contains "$dashboards" '"uid":"dlt-13-correlation"' 'Grafana correlation dashboard'

log 'Executing a real happy-path event for telemetry smoke checks'
post_empty "$ORDER_PRODUCER_URL/api/demo/events/valid" >/dev/null
started="$(date +%s)"
while true; do
    payment_state="$(curl -fsS --max-time 5 "$PAYMENT_CONSUMER_URL/api/payments/state")"
    captured="$(json_number "$payment_state" captured)"
    if [[ "$captured" =~ ^[0-9]+$ ]] && (( captured >= 1 )); then
        break
    fi
    now="$(date +%s)"
    if (( now - started >= 45 )); then
        die "Happy-path payment did not complete: $payment_state"
    fi
    sleep 1
done
log 'Happy-path business completion passed'

payment_metrics="$(curl -fsS --max-time 10 "$PAYMENT_CONSUMER_URL/actuator/prometheus")"
assert_contains "$payment_metrics" 'payment_events_received_total' 'payment custom metrics'
assert_contains "$payment_metrics" 'business_events_completed_total' 'business completion metric'
provider_metrics="$(curl -fsS --max-time 10 "$PROVIDER_URL/actuator/prometheus")"
assert_contains "$provider_metrics" 'provider_captures_total' 'provider custom metrics'
dlt_metrics="$(curl -fsS --max-time 10 "$DLT_OPERATIONS_URL/actuator/prometheus")"
assert_contains "$dlt_metrics" 'dlt_unresolved_records' 'DLT custom metrics'

wait_for_body 'Mimir metrics query' '"result":[{' 60 -G \
    --data-urlencode 'query=sum(business_events_completed_total)' \
    "$MIMIR_URL/prometheus/api/v1/query" >/dev/null
wait_for_body 'Loki logs query' '"result":[{' 60 -G \
    --data-urlencode 'query={service_name=~"order-producer|payment-consumer|dlt-operations|provider-simulator"}' \
    --data-urlencode 'limit=20' \
    "$LOKI_URL/loki/api/v1/query_range" >/dev/null
wait_for_body 'Loki trace correlation fields' 'traceId' 60 -G \
    --data-urlencode 'query={service_name=~"order-producer|payment-consumer"} |= "traceId"' \
    --data-urlencode 'limit=20' \
    "$LOKI_URL/loki/api/v1/query_range" >/dev/null
wait_for_body 'Tempo trace search' '"traces":[{' 60 "$TEMPO_URL/api/search?limit=20" >/dev/null

log 'Smoke test passed: stack, data path, provisioning, metrics, logs, and traces are operational'
