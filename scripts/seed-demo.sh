#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/demo-common.sh
source "$SCRIPT_DIR/lib/demo-common.sh"

require_command curl
seed_count="${1:-${SEED_COUNT:-3}}"
[[ "$seed_count" =~ ^[1-9][0-9]*$ ]] || die "Seed count must be a positive integer"

if [[ "${SEED_SKIP_RESET:-false}" != "true" ]]; then
    "$SCRIPT_DIR/reset-demo.sh"
fi

log "Publishing $seed_count deterministic happy-path event(s) through order-producer HTTP API"
for ((index = 1; index <= seed_count; index += 1)); do
    post_empty "$ORDER_PRODUCER_URL/api/demo/events/valid" >/dev/null
done

started="$(date +%s)"
while true; do
    state="$(curl -fsS --max-time 5 "$PAYMENT_CONSUMER_URL/api/payments/state")"
    captured="$(json_number "$state" captured)"
    if [[ "$captured" =~ ^[0-9]+$ ]] && (( captured >= seed_count )); then
        break
    fi
    now="$(date +%s)"
    if (( now - started >= 45 )); then
        die "Seeded payments did not complete in time: $state"
    fi
    sleep 1
done

log "Seed complete: $captured payment(s) captured"
