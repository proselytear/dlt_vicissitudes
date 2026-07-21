#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/demo-common.sh
source "$SCRIPT_DIR/lib/demo-common.sh"

stage="${1:-}"
[[ -n "$stage" ]] || die "Usage: $0 <00..13>"

case "$stage" in
    00) expected='demo/00-happy-path' ;;
    01) expected='demo/01-transient-retry-success' ;;
    02) expected='demo/02-permanent-error-useless-retry' ;;
    03) expected='demo/03-blocking-retry-partition-lag' ;;
    04) expected='demo/04-non-blocking-retry-ordering-tradeoff' ;;
    05) expected='demo/05-dlt-main-consumer-recovers' ;;
    06) expected='demo/06-dlt-cemetery-business-gap' ;;
    07) expected='demo/07-error-classification' ;;
    08) expected='demo/08-deserialization-before-listener' ;;
    09) expected='demo/09-naive-replay-duplicate-side-effect' ;;
    10) expected='demo/10-replay-loop' ;;
    11) expected='demo/11-safe-replay-inbox-idempotency' ;;
    12) expected='demo/12-dlt-incident-owner-sla' ;;
    13) expected='demo/13-final-reference' ;;
    *) die "Unknown demo stage '$stage'; expected 00..13" ;;
esac

if [[ "${SKIP_BRANCH_CHECK:-false}" == "true" ]]; then
    log "Branch check explicitly skipped; expected $expected"
    exit 0
fi

current="$(git -C "$PROJECT_ROOT" branch --show-current)"
[[ -n "$current" ]] || die "Detached HEAD is not supported for live demos; expected $expected"

if [[ "$stage" == '13' && "$current" == 'main' ]]; then
    log "Branch main matches final stage 13"
    exit 0
fi

[[ "$current" == "$expected" ]] || die "Stage $stage requires branch '$expected', current branch is '$current'"
log "Branch $current matches demo stage $stage"
