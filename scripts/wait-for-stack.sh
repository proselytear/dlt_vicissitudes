#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/demo-common.sh
source "$SCRIPT_DIR/lib/demo-common.sh"

require_command curl
require_command docker
docker compose version >/dev/null 2>&1 || die "Docker Compose v2 is required"

timeout_seconds="${STACK_WAIT_TIMEOUT:-240}"
services=(
    kafka postgres kafka-exporter postgres-exporter mimir loki tempo alloy
    provider-simulator order-producer payment-consumer dlt-operations grafana
)

wait_for_service() {
    local service="$1"
    local started
    local now
    local container_id
    local state
    started="$(date +%s)"
    while true; do
        container_id="$(compose ps -q "$service" 2>/dev/null || true)"
        if [[ -n "$container_id" ]]; then
            state="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' \
                "$container_id" 2>/dev/null || true)"
            if [[ "$state" == "healthy" || "$state" == "running" ]]; then
                log "$service container is $state"
                return 0
            fi
        fi
        now="$(date +%s)"
        if (( now - started >= timeout_seconds )); then
            compose ps || true
            die "$service did not become healthy in ${timeout_seconds}s"
        fi
        sleep 2
    done
}

for service in "${services[@]}"; do
    wait_for_service "$service"
done

wait_for_url 'order-producer' "$ORDER_PRODUCER_URL/actuator/health/readiness" "$timeout_seconds"
wait_for_url 'payment-consumer' "$PAYMENT_CONSUMER_URL/actuator/health/readiness" "$timeout_seconds"
wait_for_url 'dlt-operations' "$DLT_OPERATIONS_URL/actuator/health/readiness" "$timeout_seconds"
wait_for_url 'provider-simulator' "$PROVIDER_URL/actuator/health/readiness" "$timeout_seconds"
wait_for_url 'Mimir' "$MIMIR_URL/ready" "$timeout_seconds"
wait_for_url 'Loki' "$LOKI_URL/ready" "$timeout_seconds"
wait_for_url 'Tempo' "$TEMPO_URL/ready" "$timeout_seconds"
wait_for_url 'Alloy' "$ALLOY_URL/-/ready" "$timeout_seconds"
wait_for_url 'Grafana' "$GRAFANA_URL/api/health" "$timeout_seconds"

log 'All required services are ready'
