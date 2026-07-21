# Metrics

Micrometer IDs в Java используют точки; Prometheus экспортирует underscores и добавляет `_total` counters.
Ни один meter не содержит event/order/trace ID или exception message label.

## Business and processing

- `business_events_received_total`, `business_events_completed_total`, `business_events_rejected_total`
- `business_events_unresolved`, `orders_pending_payment`
- `business_time_to_recovery_seconds`
- `payment_events_received_total`, `payment_events_completed_total`, `payment_events_failed_total`
- `payment_processing_duration_seconds`, `payment_processing_inflight` — время и in-flight одного listener delivery
- `payment_completion_duration_seconds` — от persisted `inbox_events.first_received_at` до успешного terminal
  completion; включает retry/backoff между deliveries
- `payment_listener_attempts_total`, `payment_out_of_order_detected_total`

## Retry and DLT

- `payment_retry_attempts_total`, `payment_retry_exhausted_total`
- `payment_retry_duration_seconds`, `payment_retry_inflight`, `payment_retry_topic_records_total`
- `payment_retry_success_after_attempt_total{attempt_bucket}` — фиксированные buckets `1`, `2`, `3`, `4-8`, `9+`
- `payment_partition_blocked_seconds`, `payment_partition_blocking_events_total`
- `dlt_published_total`, `dlt_publish_failures_total`, `dlt_ingress_total`
- `dlt_unresolved_records`, `dlt_oldest_unresolved_age_seconds`
- `dlt_incidents_by_category`, `dlt_incidents_sla_breached`
- `dlt_incidents_age_band{age_band}` — текущие repository-backed counts в четырёх фиксированных age bands
- `dlt_replay_readiness{state="ready|blocked"}` — текущий exact `ReplayEligibility` projection (lineage/lock,
  payload/schema/staleness, inbox/payment/processed state, owner и Provider idempotency), а не исторический outcome
- `dlt_header_bytes` — histogram суммарного размера key/value всех Kafka headers DLT record

## Deserialization, provider and replay

- `kafka_deserialization_failures_total`, `kafka_invalid_payload_total`
- `kafka_raw_payload_dlt_total`, `kafka_listener_not_invoked_total`
- `provider_requests_total`, `provider_request_duration_seconds`, `provider_timeouts_total`
- `provider_failures_total`, `provider_captures_total`, `provider_duplicate_captures_total`
- `provider_idempotency_hits_total`
- `dlt_replay_attempts_total`, `dlt_replay_published_total`, `dlt_replay_success_total`, `dlt_replay_failures_total`
- `dlt_replay_skipped_total`, `dlt_replay_loop_detected_total`, `dlt_replay_duration_seconds`
- `inbox_duplicates_total`

`exception_family` у `payment_events_failed_total` и `payment_retry_attempts_total` берётся только из bounded
allowlist (`provider_timeout`, `provider_unavailable`, `provider_rate_limit`, `partial_side_effect`,
`transient_storage`, `business_rejection`, `invalid_event`, `replay_failure`, `other`). FQCN и message в labels не
попадают.

Kafka lag/offset/rebalance series приходят от `kafka-exporter` и Spring Kafka client metrics; PostgreSQL sessions —
от `postgres-exporter`; JVM/Hikari/HTTP — от Actuator. Точные Prometheus names проверяются `make smoke`, а не
угадываются по Java class names.
