#!/usr/bin/env python3
"""Validate provisioned Grafana dashboards and optionally execute datasource queries."""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


EXPECTED_UIDS = {
    "01-system-overview-red-use.json": "dlt-01-system",
    "02-kafka-consumer-health.json": "dlt-02-kafka-health",
    "03-retry-behavior.json": "dlt-03-retry",
    "04-partition-blocking.json": "dlt-04-partition",
    "05-dlt-false-victory.json": "dlt-05-false-victory",
    "06-dlt-cemetery-business-gap.json": "dlt-06-business-gap",
    "07-error-classification.json": "dlt-07-classification",
    "08-deserialization-poison-pill.json": "dlt-08-deserialization",
    "09-provider-side-effects.json": "dlt-09-provider",
    "10-replay-and-idempotency.json": "dlt-10-replay",
    "11-dlt-incidents-sla.json": "dlt-11-sla",
    "12-final-reference.json": "dlt-12-reference",
    "13-trace-log-correlation.json": "dlt-13-correlation",
    "14-alert-overview.json": "dlt-14-alerts",
}

# Dashboard PromQL is checked against an explicit contract instead of treating a
# successful empty Mimir response as proof that a metric exists. Dynamic meters
# are intentionally allowed here even when a clean demo has not emitted them yet.
PROMQL_METRIC_ALLOWLIST = frozenset({
    "ALERTS",
    "business_events_completed_total",
    "business_events_received_total",
    "business_events_rejected_total",
    "business_events_unresolved",
    "business_recovery_confirmed_total",
    "business_rejection_outbox_pending",
    "business_rejection_publish_failures_total",
    "business_rejection_publish_state_uncertain_total",
    "business_rejection_published_total",
    "business_time_to_recovery_seconds_count",
    "business_time_to_recovery_seconds_sum",
    "dlt_header_bytes_bucket",
    "dlt_header_bytes_count",
    "dlt_header_bytes_max",
    "dlt_header_bytes_sum",
    "dlt_incidents_age_band",
    "dlt_incidents_by_category",
    "dlt_incidents_sla_breached",
    "dlt_ingress_total",
    "dlt_index_quarantined_total",
    "dlt_index_quarantine_publish_failures_total",
    "dlt_oldest_unresolved_age_seconds",
    "dlt_publish_failures_total",
    "dlt_published_total",
    "dlt_replay_attempts_total",
    "dlt_replay_audit_failures_total",
    "dlt_replay_duration_seconds_count",
    "dlt_replay_duration_seconds_max",
    "dlt_replay_duration_seconds_sum",
    "dlt_replay_failures_total",
    "dlt_replay_loop_detected_total",
    "dlt_replay_published_total",
    "dlt_replay_readiness",
    "dlt_replay_skipped_total",
    "dlt_replay_success_total",
    "dlt_unresolved_records",
    "dlt:business_completion_ratio:5m",
    "hikaricp_connections_active",
    "hikaricp_connections_idle",
    "hikaricp_connections_pending",
    "http_server_requests_seconds_bucket",
    "http_server_requests_seconds_count",
    "inbox_duplicates_total",
    "jvm_gc_pause_seconds_count",
    "jvm_gc_pause_seconds_sum",
    "jvm_memory_max_bytes",
    "jvm_memory_used_bytes",
    "jvm_threads_live_threads",
    "kafka_brokers",
    "kafka_consumer_coordinator_failed_rebalance_total",
    "kafka_consumer_coordinator_rebalance_total",
    "kafka_consumer_fetch_manager_records_consumed_total",
    "kafka_consumergroup_current_offset",
    "kafka_consumergroup_lag",
    "kafka_consumergroup_members",
    "kafka_deserialization_failures_total",
    "kafka_invalid_payload_total",
    "kafka_listener_not_invoked_total",
    "kafka_raw_payload_dlt_total",
    "kafka_topic_partition_current_offset",
    "orders_pending_payment",
    "payment_completion_duration_seconds_bucket",
    "payment_events_completed_total",
    "payment_events_failed_total",
    "payment_events_received_total",
    "payment_inbox_unresolved_records",
    "payment_listener_attempts_total",
    "payment_out_of_order_detected_total",
    "payment_partition_blocked_seconds",
    "payment_partition_blocking_events_total",
    "payment_processing_duration_seconds_bucket",
    "payment_processing_failed_attempts_total",
    "payment_processing_inflight",
    "payment_recovery_immediate_total",
    "payment_retry_duration_seconds_bucket",
    "payment_retry_exhausted_total",
    "payment_retry_inflight",
    "payment_retry_success_after_attempt_total",
    "payment_retry_topic_records_total",
    "pg_stat_database_numbackends",
    "pg_up",
    "process_cpu_usage",
    "provider_captures_total",
    "provider_duplicate_captures_total",
    "provider_failures_total",
    "provider_idempotency_hits_total",
    "provider_inflight_requests",
    "provider_request_duration_seconds_bucket",
    "provider_requests_total",
    "provider_timeouts_total",
    "spring_kafka_listener_seconds_count",
    "spring_kafka_listener_seconds_sum",
    "traces_service_graph_request_total",
    "traces_spanmetrics_latency_bucket",
    "up",
})

PROMQL_GROUPING = re.compile(
    r"\b(?:by|without|on|ignoring|group_left|group_right)\s*\([^)]*\)"
)
PROMQL_IDENTIFIER = re.compile(r"(?<![A-Za-z0-9_:])[A-Za-z_:][A-Za-z0-9_:]*(?![A-Za-z0-9_:])")
PROMQL_KEYWORDS = frozenset({"and", "bool", "offset", "or", "unless"})
PROMQL_LABEL_BLOCK = re.compile(r"\{[^{}]*\}")
PROMQL_RANGE = re.compile(r"\[[^\[\]]*\]")
PROMQL_STRING = re.compile(r'"(?:\\.|[^"\\])*"')


def datasource_uid(value: object) -> str | None:
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        uid = value.get("uid")
        return uid if isinstance(uid, str) else None
    return None


def panels(items: list[object]):
    for item in items:
        if not isinstance(item, dict):
            continue
        yield item
        nested = item.get("panels")
        if isinstance(nested, list):
            yield from panels(nested)


def normalized_promql(expression: str) -> str:
    replacements = {
        "${__rate_interval}": "1m",
        "$__rate_interval": "1m",
        "${__interval}": "1m",
        "$__interval": "1m",
        "${__range_s}": "300",
        "$__range_s": "300",
        "${__range}": "5m",
        "$__range": "5m",
    }
    result = expression
    for source, replacement in replacements.items():
        result = result.replace(source, replacement)
    return result


def promql_metric_names(expression: str) -> set[str]:
    """Extract metric selectors without mistaking functions, labels, or grouping keys for metrics."""
    scrubbed = PROMQL_STRING.sub("", expression)
    scrubbed = PROMQL_LABEL_BLOCK.sub("", scrubbed)
    scrubbed = PROMQL_RANGE.sub("", scrubbed)
    scrubbed = PROMQL_GROUPING.sub("", scrubbed)
    metric_names: set[str] = set()
    for match in PROMQL_IDENTIFIER.finditer(scrubbed):
        name = match.group(0)
        if name in PROMQL_KEYWORDS:
            continue
        if scrubbed[match.end():].lstrip().startswith("("):
            continue
        metric_names.add(name)
    return metric_names


def request_json(request: urllib.request.Request, label: str) -> dict:
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            payload = json.load(response)
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"{label} request failed: {exc}") from exc
    if not isinstance(payload, dict):
        raise RuntimeError(f"{label} returned a non-object response")
    return payload


def query_prometheus(base_url: str, expression: str) -> None:
    endpoint = f"{base_url.rstrip('/')}/prometheus/api/v1/query"
    body = urllib.parse.urlencode({"query": expression}).encode()
    request = urllib.request.Request(endpoint, data=body, method="POST")
    payload = request_json(request, "Mimir")
    if payload.get("status") != "success":
        raise RuntimeError(payload.get("error") or json.dumps(payload))


def query_loki(base_url: str, expression: str) -> None:
    end_ns = time.time_ns()
    parameters = urllib.parse.urlencode(
        {"query": expression, "start": end_ns - 300_000_000_000, "end": end_ns, "limit": 1}
    )
    request = urllib.request.Request(f"{base_url.rstrip('/')}/loki/api/v1/query_range?{parameters}")
    payload = request_json(request, "Loki")
    if payload.get("status") != "success":
        raise RuntimeError(payload.get("error") or json.dumps(payload))


def query_tempo(base_url: str, expression: str) -> None:
    end = int(time.time())
    parameters = urllib.parse.urlencode(
        {"q": expression, "start": end - 300, "end": end, "limit": 1}
    )
    request = urllib.request.Request(f"{base_url.rstrip('/')}/api/search?{parameters}")
    payload = request_json(request, "Tempo")
    if "traces" not in payload:
        raise RuntimeError(f"Tempo response has no traces field: {json.dumps(payload)}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("dashboard_dir", type=Path)
    parser.add_argument("--mimir-url", help="Execute every Mimir/Prometheus panel expression")
    parser.add_argument("--loki-url", help="Execute every Loki panel expression")
    parser.add_argument("--tempo-url", help="Execute every Tempo TraceQL expression")
    args = parser.parse_args()

    files = sorted(args.dashboard_dir.glob("*.json"))
    actual_names = {path.name for path in files}
    expected_names = set(EXPECTED_UIDS)
    errors: list[str] = []
    if actual_names != expected_names:
        missing = sorted(expected_names - actual_names)
        extra = sorted(actual_names - expected_names)
        errors.append(f"dashboard file set mismatch; missing={missing}, extra={extra}")

    seen_uids: set[str] = set()
    dashboards_by_uid: dict[str, dict] = {}
    promql_targets: list[tuple[str, str, str, str]] = []
    logql_targets: list[tuple[str, str, str, str]] = []
    traceql_targets: list[tuple[str, str, str, str]] = []
    for path in files:
        try:
            dashboard = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            errors.append(f"{path}: invalid JSON: {exc}")
            continue
        if not isinstance(dashboard, dict):
            errors.append(f"{path}: dashboard root must be an object")
            continue

        uid = dashboard.get("uid")
        expected_uid = EXPECTED_UIDS.get(path.name)
        if uid != expected_uid:
            errors.append(f"{path}: expected uid {expected_uid!r}, got {uid!r}")
        if not isinstance(uid, str) or not uid:
            errors.append(f"{path}: non-empty uid is required")
        elif uid in seen_uids:
            errors.append(f"{path}: duplicate uid {uid!r}")
        else:
            seen_uids.add(uid)
            dashboards_by_uid[uid] = dashboard
        if not isinstance(dashboard.get("title"), str) or not dashboard["title"].strip():
            errors.append(f"{path}: non-empty title is required")

        panel_ids: set[int] = set()
        dashboard_panels = list(panels(dashboard.get("panels", [])))
        if not dashboard_panels:
            errors.append(f"{path}: at least one panel is required")
        for panel in dashboard_panels:
            panel_id = panel.get("id")
            if not isinstance(panel_id, int):
                errors.append(f"{path}: panel has invalid id {panel_id!r}")
            elif panel_id in panel_ids:
                errors.append(f"{path}: duplicate panel id {panel_id}")
            else:
                panel_ids.add(panel_id)

            panel_title = panel.get("title")
            panel_title = panel_title if isinstance(panel_title, str) else f"panel-{panel_id}"
            panel_datasource = panel.get("datasource")
            targets = panel.get("targets", [])
            if not isinstance(targets, list):
                errors.append(f"{path}: panel {panel_title!r} targets must be an array")
                continue
            for target in targets:
                if not isinstance(target, dict):
                    continue
                target_datasource = target.get("datasource", panel_datasource)
                target_uid = datasource_uid(target_datasource)
                if target_uid not in {"mimir", "loki", "tempo"}:
                    continue
                expression_key = "query" if target_uid == "tempo" else "expr"
                expression = target.get(expression_key)
                if not isinstance(expression, str) or not expression.strip():
                    errors.append(f"{path}: {target_uid} panel {panel_title!r} has an empty expression")
                    continue
                normalized = normalized_promql(expression)
                if "$" in normalized:
                    errors.append(
                        f"{path}: {target_uid} panel {panel_title!r} has an unsupported template variable: {expression}"
                    )
                    continue
                ref_id = target.get("refId") if isinstance(target.get("refId"), str) else "?"
                target_tuple = (path.name, panel_title, ref_id, normalized)
                if target_uid == "mimir":
                    unknown_metrics = promql_metric_names(normalized) - PROMQL_METRIC_ALLOWLIST
                    if unknown_metrics:
                        errors.append(
                            f"{path}: Mimir panel {panel_title!r} references metrics outside the "
                            f"allowlist: {sorted(unknown_metrics)}"
                        )
                    promql_targets.append(target_tuple)
                elif target_uid == "loki":
                    logql_targets.append(target_tuple)
                else:
                    traceql_targets.append(target_tuple)

    repository_root = args.dashboard_dir.resolve().parents[2]
    alert_rules_path = repository_root / "infrastructure/mimir/rules/anonymous/dlt-alerts.yml"
    try:
        alert_rules_text = alert_rules_path.read_text(encoding="utf-8")
    except OSError as exc:
        errors.append(f"{alert_rules_path}: cannot read alert rules: {exc}")
        alert_rules_text = ""

    alert_matches = list(re.finditer(r"^      - alert: ([A-Za-z][A-Za-z0-9]+)\s*$", alert_rules_text, re.MULTILINE))
    alert_names = [match.group(1) for match in alert_matches]
    if not alert_names:
        errors.append(f"{alert_rules_path}: at least one alert rule is required")
    if len(alert_names) != len(set(alert_names)):
        errors.append(f"{alert_rules_path}: duplicate alert rule names are not allowed")

    required_labels = {"severity", "component", "category"}
    required_annotations = {"summary", "description", "dashboard_url", "runbook_url"}
    for index, match in enumerate(alert_matches):
        name = match.group(1)
        end = alert_matches[index + 1].start() if index + 1 < len(alert_matches) else len(alert_rules_text)
        block = alert_rules_text[match.start():end]
        if "\n        labels:\n" not in block or "\n        annotations:\n" not in block:
            errors.append(f"{alert_rules_path}: alert {name!r} must define labels and annotations")
            continue
        labels_text, annotations_text = block.split("\n        labels:\n", 1)[1].split(
            "\n        annotations:\n", 1
        )
        labels = set(re.findall(r"^          ([A-Za-z_][A-Za-z0-9_]*):", labels_text, re.MULTILINE))
        annotations = set(
            re.findall(r"^          ([A-Za-z_][A-Za-z0-9_]*):", annotations_text, re.MULTILINE)
        )
        if required_labels - labels:
            errors.append(
                f"{alert_rules_path}: alert {name!r} is missing labels {sorted(required_labels - labels)}"
            )
        if required_annotations - annotations:
            errors.append(
                f"{alert_rules_path}: alert {name!r} is missing annotations "
                f"{sorted(required_annotations - annotations)}"
            )

    rule_promql_targets: list[tuple[str, str, str, str]] = []
    rule_matches = list(
        re.finditer(r"^      - (record|alert): ([A-Za-z_:][A-Za-z0-9_:]*)\s*$", alert_rules_text, re.MULTILINE)
    )
    for index, match in enumerate(rule_matches):
        end = rule_matches[index + 1].start() if index + 1 < len(rule_matches) else len(alert_rules_text)
        block = alert_rules_text[match.start():end]
        expression_match = re.search(r"^        expr: (.+)\s*$", block, re.MULTILINE)
        rule_name = match.group(2)
        if expression_match is None:
            errors.append(f"{alert_rules_path}: rule {rule_name!r} has no one-line PromQL expression")
            continue
        expression = normalized_promql(expression_match.group(1))
        unknown_metrics = promql_metric_names(expression) - PROMQL_METRIC_ALLOWLIST
        if unknown_metrics:
            errors.append(
                f"{alert_rules_path}: rule {rule_name!r} references metrics outside the allowlist: "
                f"{sorted(unknown_metrics)}"
            )
        rule_promql_targets.append((alert_rules_path.name, rule_name, match.group(1), expression))

    alert_dashboard = dashboards_by_uid.get("dlt-14-alerts")
    if alert_dashboard is not None:
        dashboard_links = alert_dashboard.get("links", [])
        if not any(isinstance(link, dict) and link.get("url") == "/alerting/list" for link in dashboard_links):
            errors.append("14-alert-overview.json: root link to /alerting/list is required")
        alert_list_panels = [
            panel for panel in panels(alert_dashboard.get("panels", [])) if panel.get("type") == "alertlist"
        ]
        if len(alert_list_panels) != 1:
            errors.append("14-alert-overview.json: exactly one alertlist panel is required")
        else:
            alert_list = alert_list_panels[0]
            options = alert_list.get("options", {})
            if datasource_uid(alert_list.get("datasource")) != "mimir":
                errors.append("14-alert-overview.json: alertlist datasource must be Mimir")
            if options.get("datasource") != "mimir":
                errors.append("14-alert-overview.json: alertlist options must select the Mimir datasource")
            if options.get("dashboardAlerts") is not False:
                errors.append("14-alert-overview.json: alertlist must include non-dashboard Mimir rules")
            if options.get("showAlertsWithZeroInstances") is not True:
                errors.append("14-alert-overview.json: alertlist must show rules with zero instances")
            if not isinstance(options.get("maxItems"), int) or options["maxItems"] < len(alert_names):
                errors.append(
                    "14-alert-overview.json: alertlist maxItems must cover every versioned alert rule"
                )
            state_filter = options.get("stateFilter", {})
            required_states = {"error", "firing", "noData", "normal", "pending", "recovering"}
            disabled_states = sorted(state for state in required_states if state_filter.get(state) is not True)
            if disabled_states:
                errors.append(
                    f"14-alert-overview.json: alertlist state filter disables {disabled_states}"
                )

    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 1

    if args.mimir_url or args.loki_url or args.tempo_url:
        live_errors: list[str] = []
        live_sets = (
            (args.mimir_url, promql_targets + rule_promql_targets, query_prometheus),
            (args.loki_url, logql_targets, query_loki),
            (args.tempo_url, traceql_targets, query_tempo),
        )
        for base_url, targets, query_function in live_sets:
            if not base_url:
                continue
            for filename, panel_title, ref_id, expression in targets:
                try:
                    query_function(base_url, expression)
                except RuntimeError as exc:
                    live_errors.append(f"{filename} / {panel_title} / {ref_id}: {exc}; query={expression}")
        if live_errors:
            for error in live_errors:
                print(f"ERROR: {error}", file=sys.stderr)
            return 1
        executed_promql = len(promql_targets) if args.mimir_url else 0
        executed_rule_promql = len(rule_promql_targets) if args.mimir_url else 0
        executed_logql = len(logql_targets) if args.loki_url else 0
        executed_traceql = len(traceql_targets) if args.tempo_url else 0
        print(
            f"Live query validation passed: {executed_promql} dashboard PromQL, "
            f"{executed_rule_promql} rule PromQL, "
            f"{executed_logql} LogQL, and {executed_traceql} TraceQL targets"
        )
    else:
        print(
            f"Validated {len(files)} dashboard JSON files and unique UIDs; targets: "
            f"{len(promql_targets)} dashboard PromQL, {len(rule_promql_targets)} rule PromQL, "
            f"{len(logql_targets)} LogQL, {len(traceql_targets)} TraceQL"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
