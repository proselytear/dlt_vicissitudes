#!/usr/bin/env bash

set -Eeuo pipefail

usage() {
    cat <<'EOF'
Usage: scripts/verify-all-branches.sh --confirm-destroy-demo-volumes

Runs stages 00..13 sequentially on their existing demo branches and verifies
the maintained `main` head as the final stage alias. Every branch starts from
fresh Kafka/PostgreSQL/observability volumes. The script never creates, deletes,
or rewrites Git refs, and restores the original branch on exit.
EOF
}

confirmed=false
while (( $# > 0 )); do
    case "$1" in
        --confirm-destroy-demo-volumes)
            confirmed=true
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            printf 'Unknown argument: %s\n' "$1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

[[ "$confirmed" == true ]] || {
    printf '%s\n' 'WARNING: this matrix destroys all dlt-vicissitudes Compose volumes before every stage.' >&2
    printf '%s\n' 'Re-run with --confirm-destroy-demo-volumes to acknowledge the data loss.' >&2
    exit 2
}

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/demo-common.sh
source "$SCRIPT_DIR/lib/demo-common.sh"

# This command destroys volumes and resets application state. Do not inherit
# caller-provided Compose targets or HTTP endpoints.
readonly MATRIX_COMPOSE_FILE="$PROJECT_ROOT/docker-compose.yml"
readonly MATRIX_COMPOSE_PROJECT='dlt-vicissitudes'
ORDER_PRODUCER_URL='http://localhost:8080'
PAYMENT_CONSUMER_URL='http://localhost:8081'
DLT_OPERATIONS_URL='http://localhost:8082'
PROVIDER_URL='http://localhost:8083'
GRAFANA_URL='http://localhost:3000'
MIMIR_URL='http://localhost:9009'
LOKI_URL='http://localhost:3100'
TEMPO_URL='http://localhost:3200'
ALLOY_URL='http://localhost:12345'
K6_OUTPUT='experimental-prometheus-rw'
readonly ORDER_PRODUCER_URL PAYMENT_CONSUMER_URL DLT_OPERATIONS_URL PROVIDER_URL
readonly GRAFANA_URL MIMIR_URL LOKI_URL TEMPO_URL ALLOY_URL
readonly K6_OUTPUT

require_command curl
require_command docker
require_command git
require_command python3
docker compose version >/dev/null 2>&1 || die 'Docker Compose v2 is required'
matrix_docker_context="$(docker context show)"
matrix_docker_endpoint="$(docker context inspect "$matrix_docker_context" --format '{{.Endpoints.docker.Host}}')"
case "$matrix_docker_endpoint" in
    unix://*) ;;
    *) die "All-branch verification requires a local unix-socket Docker context; '$matrix_docker_context' uses $matrix_docker_endpoint" ;;
esac
readonly matrix_docker_context matrix_docker_endpoint

# The matrix invokes helper scripts in child processes. Pin their target too;
# sanitizing only the compose() wrapper below would leave run-demo.sh and
# wait-for-stack.sh exposed to inherited caller settings.
export COMPOSE_FILE="$MATRIX_COMPOSE_FILE"
export COMPOSE_PROJECT_NAME="$MATRIX_COMPOSE_PROJECT"
export DOCKER_CONTEXT="$matrix_docker_context"
unset COMPOSE_PROJECT_DIRECTORY COMPOSE_ENV_FILES DOCKER_HOST
export ORDER_PRODUCER_URL PAYMENT_CONSUMER_URL DLT_OPERATIONS_URL PROVIDER_URL
export GRAFANA_URL MIMIR_URL LOKI_URL TEMPO_URL ALLOY_URL
export K6_OUTPUT

compose() {
    env -u COMPOSE_FILE -u COMPOSE_PROJECT_NAME -u COMPOSE_PROJECT_DIRECTORY \
        -u COMPOSE_ENV_FILES -u DOCKER_HOST -u DOCKER_CONTEXT \
        docker --context "$matrix_docker_context" compose \
        --file "$MATRIX_COMPOSE_FILE" \
        --project-name "$MATRIX_COMPOSE_PROJECT" \
        --project-directory "$PROJECT_ROOT" "$@"
}

resolved_project="$(compose config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["name"])')"
[[ "$resolved_project" == "$MATRIX_COMPOSE_PROJECT" ]] || die \
    "Compose target mismatch: expected $MATRIX_COMPOSE_PROJECT, got $resolved_project"
log 'Destructive volume reset explicitly confirmed; every stage will start from empty demo volumes'

[[ -z "$(git -C "$PROJECT_ROOT" status --porcelain)" ]] || die 'All-branch verification requires a clean worktree'
original_branch="$(git -C "$PROJECT_ROOT" branch --show-current)"
[[ -n "$original_branch" ]] || die 'All-branch verification requires an attached original branch'

branches=(
    demo/00-happy-path
    demo/01-transient-retry-success
    demo/02-permanent-error-useless-retry
    demo/03-blocking-retry-partition-lag
    demo/04-non-blocking-retry-ordering-tradeoff
    demo/05-dlt-main-consumer-recovers
    demo/06-dlt-cemetery-business-gap
    demo/07-error-classification
    demo/08-deserialization-before-listener
    demo/09-naive-replay-duplicate-side-effect
    demo/10-replay-loop
    demo/11-safe-replay-inbox-idempotency
    demo/12-dlt-incident-owner-sla
    demo/13-final-reference
    main
)
stages=(0 1 2 3 4 5 6 7 8 9 10 11 12 13 13)

for index in "${!branches[@]}"; do
    branch="${branches[$index]}"
    expected_stage="${stages[$index]}"
    expected_retry_mode=blocking
    expected_blocking_retries=2
    expected_provider_idempotency=true
    expected_provider_required=true
    if (( expected_stage == 3 )); then expected_blocking_retries=8; fi
    if (( expected_stage == 4 )); then expected_retry_mode=non-blocking; fi
    if (( expected_stage == 9 || expected_stage == 10 )); then
        expected_provider_idempotency=false
        expected_provider_required=false
    fi
    git -C "$PROJECT_ROOT" show-ref --verify --quiet "refs/heads/$branch" || die "Missing local branch: $branch"
    branch_config="$(git -C "$PROJECT_ROOT" show "$branch:demo-stage.env")"
    configured_stage="$(sed -nE 's/^DEMO_STAGE=([0-9]+)$/\1/p' <<<"$branch_config")"
    [[ "$configured_stage" == "$expected_stage" ]] || die \
        "$branch has DEMO_STAGE=${configured_stage:-missing}; expected $expected_stage"
    grep -Fxq "DEMO_RETRY_MODE=$expected_retry_mode" <<<"$branch_config" \
        || die "$branch has the wrong DEMO_RETRY_MODE"
    grep -Fxq "DEMO_BLOCKING_RETRIES=$expected_blocking_retries" <<<"$branch_config" \
        || die "$branch has the wrong DEMO_BLOCKING_RETRIES"
    grep -Fxq "DEMO_PROVIDER_IDEMPOTENCY=$expected_provider_idempotency" <<<"$branch_config" \
        || die "$branch has the wrong DEMO_PROVIDER_IDEMPOTENCY"
    grep -Fxq "DLT_PROVIDER_IDEMPOTENCY_REQUIRED=$expected_provider_required" <<<"$branch_config" \
        || die "$branch has the wrong DLT_PROVIDER_IDEMPOTENCY_REQUIRED"
done

cleanup() {
    local status=$?
    trap - EXIT INT TERM
    if ! compose down --volumes --remove-orphans >/dev/null 2>&1; then
        printf '[dlt-demo] ERROR: final cleanup could not remove %s volumes\n' "$MATRIX_COMPOSE_PROJECT" >&2
        status=1
    fi
    git -C "$PROJECT_ROOT" switch --quiet "$original_branch" >/dev/null 2>&1 || {
        printf '[dlt-demo] ERROR: failed to restore original branch %s\n' "$original_branch" >&2
        status=1
    }
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

verify_junit_reports() {
    python3 - "$PROJECT_ROOT" <<'PY'
import glob
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

reports = glob.glob(str(Path(sys.argv[1]) / '**/build/test-results/test/TEST-*.xml'), recursive=True)
if not reports:
    raise SystemExit('No JUnit reports were produced on this branch')
totals = {'tests': 0, 'skipped': 0, 'failures': 0, 'errors': 0}
for report in reports:
    suite = ET.parse(report).getroot()
    for name in totals:
        totals[name] += int(suite.attrib.get(name, 0))
if totals['tests'] == 0 or totals['skipped'] or totals['failures'] or totals['errors']:
    raise SystemExit(f'Unacceptable JUnit totals: {totals}')
print(f"Branch tests: {totals['tests']} run, zero skipped/failed/errored")
PY
}

assert_runtime_stage() {
    local expected="$1"
    local state
    local actual
    state="$(curl -fsS --max-time 10 "$PAYMENT_CONSUMER_URL/api/payments/state")"
    actual="$(json_number "$state" demoStage)"
    [[ "$actual" == "$expected" ]] || die "runtime demoStage=${actual:-unknown}; expected $expected"
}

assert_live_telemetry() {
    local started_epoch="$1"
    local started
    local response=''
    started="$(date +%s)"
    while true; do
        response="$(curl -fsS --max-time 15 -G \
            --data-urlencode 'query=max(timestamp(business_events_received_total{service="order-producer"}))' \
            "$MIMIR_URL/prometheus/api/v1/query" 2>/dev/null || true)"
        if python3 - "$response" "$started_epoch" <<'PY' >/dev/null 2>&1
import json
import sys

payload = json.loads(sys.argv[1])
result = payload.get('data', {}).get('result', [])
if payload.get('status') != 'success' or not result:
    raise SystemExit('Mimir has no current spring-apps telemetry')
sample_epoch = float(result[0]['value'][1])
if sample_epoch < float(sys.argv[2]):
    raise SystemExit(f'Mimir sample is stale: {sample_epoch} < {sys.argv[2]}')
PY
        then
            return 0
        fi
        if (( $(date +%s) - started >= 60 )); then
            die "Mimir did not ingest current order-producer business telemetry; last response: ${response:0:500}"
        fi
        sleep 2
    done
}

for index in "${!branches[@]}"; do
    expected_stage="${stages[$index]}"
    stage="$(printf '%02d' "$expected_stage")"
    branch="${branches[$index]}"
    log "Matrix stage $stage: $branch"
    git -C "$PROJECT_ROOT" switch --quiet "$branch"
    [[ "$(git -C "$PROJECT_ROOT" branch --show-current)" == "$branch" ]] || die "Failed to switch to $branch"

    compose down --volumes --remove-orphans
    "$PROJECT_ROOT/gradlew" --no-daemon clean test --rerun-tasks
    verify_junit_reports
    compose up --build --detach
    "$PROJECT_ROOT/scripts/wait-for-stack.sh"
    assert_runtime_stage "$expected_stage"

    stage_started="$(date +%s)"
    "$PROJECT_ROOT/scripts/run-demo.sh" "$stage"
    curl -fsS --max-time 10 "$ORDER_PRODUCER_URL/api/demo/state" >/dev/null
    curl -fsS --max-time 10 "$PAYMENT_CONSUMER_URL/api/payments/state" >/dev/null
    curl -fsS --max-time 10 "$DLT_OPERATIONS_URL/api/dlt/incidents/summary" >/dev/null
    curl -fsS --max-time 10 "$PROVIDER_URL/api/admin/stats" >/dev/null
    assert_live_telemetry "$stage_started"
    log "Matrix stage $stage passed branch, runtime, API, scenario, and telemetry checks"
done

log 'All 14 demo branches and the maintained main head passed'
