#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/demo-common.sh
source "$SCRIPT_DIR/lib/demo-common.sh"

stage="${1:-}"
[[ -n "$stage" ]] || die "Usage: $0 <00..13>"

case "$stage" in
    00) k6_file='00-happy-path.js'; expected='A valid order completes; provider captures once; DLT ingress stays zero.' ;;
    01) k6_file='01-transient-retry-success.js'; expected='Two provider timeouts are followed by a successful third delivery.' ;;
    02) k6_file='02-permanent-error-useless-retry.js'; expected='A negative amount consumes retry budget but cannot become valid.' ;;
    03) k6_file='03-poison-pill-blocks-partition.js'; expected='One key blocks records behind it until blocking retries exhaust.' ;;
    04) k6_file='04-non-blocking-retry-ordering.js'; expected='Main consumption continues through retry topics, trading away strict completion order.' ;;
    05) k6_file='05-dlt-main-consumer-recovers.js'; expected='The failed record enters DLT and a following valid record completes.' ;;
    06) k6_file='06-dlt-cemetery.js'; expected='Main processing is healthy while unowned unresolved DLT incidents accumulate.' ;;
    07) k6_file='07-error-classification.js'; expected='Transient, technical, business, and partial-side-effect failures use distinct paths.' ;;
    08) k6_file='08-deserialization-before-listener.js'; expected='Broken JSON and unknown enum preserve raw bytes and bypass listener code.' ;;
    09) k6_file='09-naive-replay-duplicates.js'; expected='Naive replay with provider idempotency disabled creates a duplicate capture.' ;;
    10) k6_file='10-replay-loop.js'; expected='An unfixed payload returns to DLT and increments replay-loop telemetry.' ;;
    11) k6_file='11-safe-replay.js'; expected='Dry-run and guarded replay complete one business effect without duplicate capture.' ;;
    12) k6_file='12-dlt-sla.js'; expected='Replay is blocked without an owner; a short assigned SLA visibly breaches.' ;;
    13) k6_file='13-final-reference.js'; expected='Classification, DLT incident management, idempotency, and controlled replay work together.' ;;
    *) die "Unknown demo stage '$stage'; expected 00..13" ;;
esac

"$SCRIPT_DIR/assert-current-branch.sh" "$stage"
"$SCRIPT_DIR/wait-for-stack.sh"
runtime_state="$(curl -fsS --max-time 5 "$PAYMENT_CONSUMER_URL/api/payments/state")"
runtime_stage="$(json_number "$runtime_state" demoStage)"
expected_stage="$((10#$stage))"
[[ "$runtime_stage" == "$expected_stage" ]] || die \
    "Stage $stage branch is active, but payment-consumer runs demoStage=${runtime_stage:-unknown}; run 'make up' after git switch"
"$SCRIPT_DIR/reset-demo.sh"

if [[ "$stage" == '09' ]]; then
    post_empty "$PROVIDER_URL/api/admin/idempotency/disabled" >/dev/null
    log 'Provider Simulator configured with idempotency disabled'
else
    post_empty "$PROVIDER_URL/api/admin/idempotency/enabled" >/dev/null
    log 'Provider Simulator configured with idempotency enabled'
fi
post_empty "$PROVIDER_URL/api/admin/mode/healthy" >/dev/null

log "Running k6 scenario $k6_file"
compose run --rm k6 run -o "${K6_OUTPUT:-experimental-prometheus-rw}" "/scripts/$k6_file"

cat <<EOF

Expected result:
  $expected

Manual verification:
  curl -sS $ORDER_PRODUCER_URL/api/demo/state
  curl -sS $PAYMENT_CONSUMER_URL/api/payments/state
  curl -sS $DLT_OPERATIONS_URL/api/dlt/incidents/summary
  curl -sS $PROVIDER_URL/api/admin/stats

EOF
"$SCRIPT_DIR/print-demo-links.sh" "$stage"
