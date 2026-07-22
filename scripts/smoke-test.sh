#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/demo-common.sh
source "$SCRIPT_DIR/lib/demo-common.sh"

require_command curl
require_command docker
require_command jq
require_command python3

cleanup() {
    local status=$?
    if [[ "${SMOKE_KEEP_DATA:-false}" != 'true' ]]; then
        if ! "$SCRIPT_DIR/reset-demo.sh" >/dev/null; then
            printf '%s\n' '[dlt-demo] ERROR: smoke cleanup could not reset demo state' >&2
            status=1
        fi
    fi
    trap - EXIT
    exit "$status"
}
trap cleanup EXIT

metric_total() {
    local url="$1"
    local metric="$2"
    curl -fsS --max-time 10 "$url" | awk -v metric="$metric" '
        $1 == metric || index($1, metric "{") == 1 { total += $2; found = 1 }
        END { if (!found) exit 2; print total + 0 }
    '
}

assert_metric_present() {
    local url="$1"
    local metric="$2"
    local label="$3"
    curl -fsS --max-time 10 "$url" | awk -v metric="$metric" '
        $1 == metric || index($1, metric "{") == 1 { found = 1 }
        END { exit found ? 0 : 1 }
    ' || die "$label does not export exact metric '$metric'"
    log "$label exports $metric"
}

wait_for_mimir_fresh_metric() {
    local metric="$1"
    local not_before="$2"
    local timeout_seconds="${3:-60}"
    local started
    local response=''
    started="$(date +%s)"
    while true; do
        response="$(curl -fsS --max-time 10 -G \
            --data-urlencode "query=max(timestamp($metric))" \
            "$MIMIR_URL/prometheus/api/v1/query" 2>/dev/null || true)"
        if python3 - "$response" "$not_before" <<'PY' >/dev/null 2>&1
import json
import sys

payload = json.loads(sys.argv[1])
result = payload.get('data', {}).get('result', [])
assert payload.get('status') == 'success' and result
assert float(result[0]['value'][1]) >= float(sys.argv[2])
PY
        then
            log "Mimir has a current $metric sample"
            return 0
        fi
        if (( $(date +%s) - started >= timeout_seconds )); then
            die "Mimir did not ingest a current $metric sample; last response: ${response:0:500}"
        fi
        sleep 2
    done
}

wait_for_rules_healthy() {
    local timeout_seconds="${1:-60}"
    local started
    local response=''
    started="$(date +%s)"
    while true; do
        response="$(curl -fsS --max-time 10 "$MIMIR_URL/prometheus/api/v1/rules" 2>/dev/null || true)"
        if python3 - "$response" \
            "$PROJECT_ROOT/infrastructure/mimir/rules/anonymous/dlt-alerts.yml" <<'PY' >/dev/null 2>&1
import json
import re
import sys
from pathlib import Path

rules_text = Path(sys.argv[2]).read_text(encoding='utf-8')
expected = set(re.findall(r'^      - alert: ([A-Za-z][A-Za-z0-9]+)\s*$', rules_text, re.MULTILINE))
assert expected
payload = json.loads(sys.argv[1])
assert payload.get('status') == 'success'
rules = [rule for group in payload.get('data', {}).get('groups', []) for rule in group.get('rules', [])]
alerts = {rule.get('name') for rule in rules if rule.get('type') == 'alerting'}
assert alerts == expected, (alerts, expected)
assert rules and all(rule.get('health') == 'ok' for rule in rules)
PY
        then
            log 'All Mimir recording and alerting rules are loaded and healthy'
            return 0
        fi
        if (( $(date +%s) - started >= timeout_seconds )); then
            die "Mimir rules did not become healthy; last response: ${response:0:500}"
        fi
        sleep 2
    done
}

"$SCRIPT_DIR/wait-for-stack.sh"
"$SCRIPT_DIR/reset-demo.sh"

log 'Checking exact Kafka topic names'
topics="$(compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list)"
for topic in order-events order-events-retry-1000 order-events-retry-5000 order-events-dlt \
    order-events-replay order-events-business-rejections payment-processing-incidents dlt-indexer-quarantine; do
    grep -Fxq -- "$topic" <<<"$topics" || die "Kafka topic is missing: $topic"
    log "Kafka topic $topic exists"
done

log 'Checking PostgreSQL and Flyway-created schema'
compose exec -T postgres pg_isready -U dlt -d dlt_lab >/dev/null
tables="$(compose exec -T postgres psql -U dlt -d dlt_lab -Atc \
    "select count(*) from pg_tables where schemaname='public' and tablename in ('payments','inbox_events','processed_events','business_rejections','processing_incidents','dlt_incidents','dlt_replay_attempts','business_rejection_outbox');")"
[[ "$tables" == '8' ]] || die "Expected all eight required PostgreSQL tables, got $tables"
reliability_columns="$(compose exec -T postgres psql -U dlt -d dlt_lab -Atc \
    "select count(*) from information_schema.columns where table_schema='public' and (table_name,column_name) in (('inbox_events','payload_fingerprint'),('inbox_events','active_lock_token'),('dlt_incidents','original_key'),('dlt_incidents','active_replay_id'),('dlt_incidents','payload_fingerprint'),('business_rejections','publication_state'),('business_rejection_outbox','active_lock_token'),('business_rejection_outbox','payload'));")"
[[ "$reliability_columns" == '8' ]] || die \
    "Expected all eight V4-V6 reliability columns, got $reliability_columns"
flyway_version="$(compose exec -T postgres psql -U dlt -d dlt_lab -Atc \
    "select version from flyway_schema_history where success order by installed_rank desc limit 1;")"
[[ "$flyway_version" == '6' ]] || die "Expected Flyway schema version 6, got $flyway_version"

log 'Checking Grafana datasources and all 14 dashboards'
datasources="$(curl -fsS --max-time 10 -u admin:admin "$GRAFANA_URL/api/datasources")"
for datasource in mimir loki tempo; do
    jq -e --arg uid "$datasource" 'any(.[]; .uid == $uid)' <<<"$datasources" >/dev/null \
        || die "Grafana datasource is missing: $datasource"
    curl -fsS --max-time 10 -u admin:admin "$GRAFANA_URL/api/datasources/uid/$datasource/health" >/dev/null
done
dashboards="$(curl -fsS --max-time 10 -u admin:admin "$GRAFANA_URL/api/search?type=dash-db")"
dashboard_uids=(
    dlt-01-system dlt-02-kafka-health dlt-03-retry dlt-04-partition dlt-05-false-victory
    dlt-06-business-gap dlt-07-classification dlt-08-deserialization dlt-09-provider dlt-10-replay
    dlt-11-sla dlt-12-reference dlt-13-correlation
    dlt-14-alerts
)
for uid in "${dashboard_uids[@]}"; do
    jq -e --arg uid "$uid" 'any(.[]; .uid == $uid)' <<<"$dashboards" >/dev/null \
        || die "Grafana dashboard is missing: $uid"
done
alert_dashboard="$(curl -fsS --max-time 10 -u admin:admin \
    "$GRAFANA_URL/api/dashboards/uid/dlt-14-alerts")"
jq -e '
    [.dashboard.panels[] | select(.type == "alertlist")] as $lists
    | ($lists | length) == 1
      and $lists[0].datasource.uid == "mimir"
      and $lists[0].options.datasource == "mimir"
      and $lists[0].options.dashboardAlerts == false
      and $lists[0].options.showAlertsWithZeroInstances == true
' <<<"$alert_dashboard" >/dev/null || die 'Grafana alert overview contract is not provisioned'
log 'Grafana provisioned all expected datasources and dashboards'

wait_for_rules_healthy 60
python3 "$SCRIPT_DIR/verify-dashboard-contract.py" \
    "$PROJECT_ROOT/infrastructure/grafana/dashboards" \
    --mimir-url "$MIMIR_URL" --loki-url "$LOKI_URL" --tempo-url "$TEMPO_URL"

producer_metrics_url="$ORDER_PRODUCER_URL/actuator/prometheus"
payment_metrics_url="$PAYMENT_CONSUMER_URL/actuator/prometheus"
provider_metrics_url="$PROVIDER_URL/actuator/prometheus"
dlt_metrics_url="$DLT_OPERATIONS_URL/actuator/prometheus"

assert_metric_present "$producer_metrics_url" business_events_received_total 'order-producer'
assert_metric_present "$payment_metrics_url" payment_events_received_total 'payment-consumer'
assert_metric_present "$payment_metrics_url" payment_events_completed_total 'payment-consumer'
assert_metric_present "$payment_metrics_url" business_events_completed_total 'payment-consumer'
assert_metric_present "$payment_metrics_url" payment_processing_inflight 'payment-consumer'
assert_metric_present "$payment_metrics_url" business_rejection_published_total 'payment-consumer rejection outbox'
assert_metric_present "$payment_metrics_url" business_rejection_publish_failures_total 'payment-consumer rejection outbox'
assert_metric_present "$payment_metrics_url" business_rejection_publish_state_uncertain_total 'payment-consumer rejection outbox'
assert_metric_present "$payment_metrics_url" business_rejection_outbox_pending 'payment-consumer rejection outbox'
assert_metric_present "$payment_metrics_url" kafka_consumer_coordinator_rebalance_total 'payment-consumer Kafka client'
assert_metric_present "$payment_metrics_url" kafka_consumer_coordinator_failed_rebalance_total 'payment-consumer Kafka client'
assert_metric_present "$payment_metrics_url" kafka_consumer_fetch_manager_records_consumed_total 'payment-consumer Kafka client'
assert_metric_present "$provider_metrics_url" provider_requests_total 'provider-simulator'
assert_metric_present "$provider_metrics_url" provider_captures_total 'provider-simulator'
assert_metric_present "$dlt_metrics_url" dlt_unresolved_records 'dlt-operations'
assert_metric_present "$dlt_metrics_url" dlt_oldest_unresolved_age_seconds 'dlt-operations'
assert_metric_present "$dlt_metrics_url" dlt_replay_audit_failures_total 'dlt-operations replay audit'
assert_metric_present "$dlt_metrics_url" dlt_index_quarantined_total 'dlt-operations indexer quarantine'
assert_metric_present "$dlt_metrics_url" dlt_index_quarantine_publish_failures_total \
    'dlt-operations indexer quarantine publisher'

producer_before="$(metric_total "$producer_metrics_url" business_events_received_total)"
payment_before="$(metric_total "$payment_metrics_url" business_events_completed_total)"
provider_before="$(metric_total "$provider_metrics_url" provider_captures_total)"

log 'Executing one real happy-path event and proving counter deltas'
telemetry_started="$(date +%s)"
published="$(post_empty "$ORDER_PRODUCER_URL/api/demo/events/valid")"
event_id="$(jq -er '.eventId' <<<"$published")"
started="$(date +%s)"
while true; do
    payment_state="$(curl -fsS --max-time 5 "$PAYMENT_CONSUMER_URL/api/payments/state")"
    provider_state="$(curl -fsS --max-time 5 "$PROVIDER_URL/api/admin/stats")"
    captured="$(json_number "$payment_state" captured)"
    provider_captures="$(json_number "$provider_state" captures)"
    producer_after="$(metric_total "$producer_metrics_url" business_events_received_total)"
    payment_after="$(metric_total "$payment_metrics_url" business_events_completed_total)"
    provider_after="$(metric_total "$provider_metrics_url" provider_captures_total)"
    if [[ "$captured" == '1' && "$provider_captures" == '1' ]] \
        && awk -v before="$producer_before" -v after="$producer_after" 'BEGIN { exit !(after >= before + 1) }' \
        && awk -v before="$payment_before" -v after="$payment_after" 'BEGIN { exit !(after >= before + 1) }' \
        && awk -v before="$provider_before" -v after="$provider_after" 'BEGIN { exit !(after >= before + 1) }'; then
        break
    fi
    if (( $(date +%s) - started >= 45 )); then
        die "Happy-path state or metric deltas did not converge: payment=$payment_state provider=$provider_state"
    fi
    sleep 1
done
log "Happy-path event $event_id completed exactly once"
assert_metric_present "$payment_metrics_url" spring_kafka_listener_seconds_count 'payment-consumer Kafka listener'

wait_for_mimir_fresh_metric business_events_completed_total "$telemetry_started" 60
wait_for_mimir_fresh_metric provider_captures_total "$telemetry_started" 60

log 'Checking current log-to-trace correlation for the same event'
loki_started_ns="${telemetry_started}000000000"
trace_id=''
started="$(date +%s)"
while [[ -z "$trace_id" ]]; do
    loki_response="$(curl -fsS --max-time 10 -G \
        --data-urlencode "query={service_name=\"payment-consumer\"} |= \"$event_id\"" \
        --data-urlencode "start=$loki_started_ns" \
        --data-urlencode 'limit=100' \
        "$LOKI_URL/loki/api/v1/query_range" 2>/dev/null || true)"
    trace_id="$(python3 - "$loki_response" "$event_id" <<'PY' 2>/dev/null || true
import json
import re
import sys

payload = json.loads(sys.argv[1])
event_id = sys.argv[2]
for stream in payload.get('data', {}).get('result', []):
    for _, line in stream.get('values', []):
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        trace_id = item.get('traceId')
        if item.get('eventId') == event_id and isinstance(trace_id, str) and re.fullmatch(r'[0-9a-f]{32}', trace_id):
            print(trace_id)
            raise SystemExit(0)
PY
)"
    if (( $(date +%s) - started >= 60 )); then
        die "Loki did not ingest a current structured log with eventId=$event_id and traceId"
    fi
    [[ -n "$trace_id" ]] || sleep 2
done

started="$(date +%s)"
while ! curl -fsS --max-time 10 "$TEMPO_URL/api/traces/$trace_id" >/dev/null 2>&1; do
    if (( $(date +%s) - started >= 60 )); then
        die "Tempo did not return current trace $trace_id linked from Loki"
    fi
    sleep 2
done
log "Current event $event_id correlates to Tempo trace $trace_id"

log 'Checking a current Tempo span-metrics exemplar'
started="$(date +%s)"
while true; do
    exemplar_response="$(curl -fsS --max-time 10 -G \
        --data-urlencode 'query=traces_spanmetrics_latency_bucket' \
        --data-urlencode "start=$telemetry_started" \
        --data-urlencode "end=$(date +%s)" \
        "$MIMIR_URL/prometheus/api/v1/query_exemplars" 2>/dev/null || true)"
    if python3 - "$exemplar_response" "$trace_id" <<'PY' >/dev/null 2>&1
import json
import sys

payload = json.loads(sys.argv[1])
assert payload.get('status') == 'success'
expected_trace = sys.argv[2]
assert any(
    exemplar.get('labels', {}).get('traceID') == expected_trace
    for series in payload.get('data', [])
    for exemplar in series.get('exemplars', [])
)
PY
    then
        break
    fi
    if (( $(date +%s) - started >= 60 )); then
        die "Mimir returned no current Tempo span-metrics exemplar for trace $trace_id"
    fi
    sleep 2
done
log "Mimir span-metrics exemplar links telemetry to trace $trace_id"

log 'Smoke test passed: stack, exact infrastructure contracts, live business telemetry, logs, and traces are operational'
