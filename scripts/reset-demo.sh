#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/demo-common.sh
source "$SCRIPT_DIR/lib/demo-common.sh"

require_command curl
require_command docker
require_loopback_url 'ORDER_PRODUCER_URL' "$ORDER_PRODUCER_URL"
require_loopback_url 'PAYMENT_CONSUMER_URL' "$PAYMENT_CONSUMER_URL"
require_loopback_url 'DLT_OPERATIONS_URL' "$DLT_OPERATIONS_URL"
require_loopback_url 'PROVIDER_URL' "$PROVIDER_URL"
wait_for_url 'order-producer' "$ORDER_PRODUCER_URL/actuator/health/readiness" 30
wait_for_url 'payment-consumer' "$PAYMENT_CONSUMER_URL/actuator/health/readiness" 30
wait_for_url 'dlt-operations' "$DLT_OPERATIONS_URL/actuator/health/readiness" 30
wait_for_url 'provider-simulator' "$PROVIDER_URL/actuator/health/readiness" 30

kafka_total_lag() {
    compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server kafka:29092 --all-groups --describe 2>/dev/null \
        | awk '
            $3 ~ /^[0-9]+$/ {
                if ($6 ~ /^[0-9]+$/) total += $6;
                else if ($4 == "-" && $5 ~ /^[0-9]+$/) total += $5;
            }
            END { print total + 0 }
        '
}

payment_inflight() {
    curl -fsS --max-time 5 "$PAYMENT_CONSUMER_URL/actuator/prometheus" \
        | awk '$1 ~ /^payment_processing_inflight(\{|$)/ { total += $2 } END { print total + 0 }'
}

rejection_outbox_pending() {
    compose exec -T postgres psql -U dlt -d dlt_lab -Atc \
        "SELECT count(*) FROM business_rejection_outbox WHERE status <> 'PUBLISHED';"
}

log 'Draining Kafka deliveries before destructive demo-state reset'
started="$(date +%s)"
quiet_checks=0
while (( quiet_checks < 3 )); do
    lag="$(kafka_total_lag)"
    inflight="$(payment_inflight)"
    outbox_pending="$(rejection_outbox_pending)"
    provider_state="$(curl -fsS --max-time 5 "$PROVIDER_URL/api/admin/stats")"
    provider_inflight="$(json_number "$provider_state" inflight)"
    if [[ "$lag" == "0" && "$inflight" == "0" && "$outbox_pending" == "0" \
        && "$provider_inflight" == "0" ]]; then
        quiet_checks=$((quiet_checks + 1))
    else
        quiet_checks=0
    fi
    now="$(date +%s)"
    if (( now - started >= 120 )); then
        die "Demo work did not drain before reset: lag=$lag payment_inflight=$inflight" \
            "rejection_outbox_pending=$outbox_pending provider_inflight=${provider_inflight:-unknown}"
    fi
    sleep 1
done

log 'Resetting producer and provider demo state'
post_empty "$ORDER_PRODUCER_URL/api/demo/reset" >/dev/null
post_empty "$PROVIDER_URL/api/admin/reset" >/dev/null
post_empty "$PROVIDER_URL/api/admin/mode/healthy" >/dev/null

log 'Resetting payment, incident, and replay data'
post_empty "$DLT_OPERATIONS_URL/api/dlt/admin/reset" >/dev/null

started="$(date +%s)"
while true; do
    payment_state="$(curl -fsS --max-time 5 "$PAYMENT_CONSUMER_URL/api/payments/state")"
    dlt_state="$(curl -fsS --max-time 5 "$DLT_OPERATIONS_URL/api/dlt/incidents/summary")"
    payments="$(json_number "$payment_state" payments)"
    unresolved="$(json_number "$dlt_state" unresolved)"
    if [[ "$payments" == "0" && "$unresolved" == "0" ]]; then
        break
    fi
    now="$(date +%s)"
    if (( now - started >= 30 )); then
        die "Demo data did not reset: payment=$payment_state dlt=$dlt_state"
    fi
    sleep 1
done

sleep 1
log 'Demo state reset complete'
