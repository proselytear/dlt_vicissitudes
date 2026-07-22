#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/demo-common.sh
source "$SCRIPT_DIR/lib/demo-common.sh"

stage="${1:-$(active_demo_stage)}"
case "$stage" in
    00) dashboard='dlt-01-system' ;;
    01|02) dashboard='dlt-03-retry' ;;
    03) dashboard='dlt-04-partition' ;;
    04) dashboard='dlt-04-partition' ;;
    05) dashboard='dlt-05-false-victory' ;;
    06) dashboard='dlt-06-business-gap' ;;
    07) dashboard='dlt-07-classification' ;;
    08) dashboard='dlt-08-deserialization' ;;
    09) dashboard='dlt-09-provider' ;;
    10|11) dashboard='dlt-10-replay' ;;
    12) dashboard='dlt-11-sla' ;;
    13) dashboard='dlt-12-reference' ;;
    *) die "Unknown demo stage '$stage'; expected 00..13" ;;
esac

cat <<EOF
Demo stage: $stage

Applications:
  Order Producer:          $ORDER_PRODUCER_URL
  Payment Consumer state: $PAYMENT_CONSUMER_URL/api/payments/state
  DLT Operations API:     $DLT_OPERATIONS_URL/api/dlt/incidents
  DLT Backoffice:         $DLT_OPERATIONS_URL/dlt
  Provider Simulator:     $PROVIDER_URL/api/admin/stats

Observability:
  Stage dashboard:        $GRAFANA_URL/d/$dashboard
  Trace/log correlation:  $GRAFANA_URL/d/dlt-13-correlation
  Alert overview:         $GRAFANA_URL/d/dlt-14-alerts
  Grafana Alerting:       $GRAFANA_URL/alerting/list
  Grafana:                $GRAFANA_URL  (admin / admin)
  Alloy:                  $ALLOY_URL
EOF
