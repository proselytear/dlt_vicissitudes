# Metrics

Micrometer IDs в Java используют точки; Prometheus экспортирует underscores и добавляет `_total` counters.
Ни один meter не содержит event/order/trace ID или exception message label.

## Business and processing

- `business_events_received_total` — typed + raw Kafka ingress;
  `business_events_completed_total{completion_source=~"consumer|provider-reconciliation"}` — terminal success;
  `consumer` включает normal и replay delivery, а `provider-reconciliation` — подтверждение по Provider evidence;
  `business_events_rejected_total` — permanent business rejection
- `business_events_unresolved` — end-to-end union unresolved DLT identity, unresolved inbox `event_id` и business
  rejection, чья `publication_state` ещё не `PUBLISHED`; `UNION` дедуплицирует один event между источниками, а
  poison без event ID учитывается по incident ID
- `payment_inbox_unresolved_records`, `orders_pending_payment` — payment-local backlog/state
- `business_rejection_outbox_pending`, `business_rejection_published_total`,
  `business_rejection_publish_failures_total`, `business_rejection_publish_state_uncertain_total` — transactional
  outbox backlog/outcomes. Failure означает ошибку Kafka send до подтверждения; uncertain означает, что Kafka send
  завершился, но published transition не удалось зафиксировать в БД. Outbox гарантирует at-least-once, а не
  exactly-once Kafka delivery: после uncertain исхода возможна повторная публикация с теми же
  `business-outbox-id`/`event-id`, и downstream обязан дедуплицировать её
- `business_time_to_recovery_seconds`
- `business_recovery_confirmed_total{source=~"processed-events|provider-reconciliation"}` — attribution
  подтверждённого восстановления; не прибавляется повторно к completion numerator
- `payment_events_received_total`, `payment_events_completed_total`, `payment_events_failed_total`
- `payment_processing_duration_seconds`, `payment_processing_inflight` — время и in-flight одного listener delivery
- `payment_completion_duration_seconds` — от persisted `inbox_events.first_received_at` до успешного terminal
  completion; включает retry/backoff между deliveries
- `payment_listener_attempts_total`, `payment_out_of_order_detected_total`

## Retry and DLT

- `payment_processing_failed_attempts_total{configured_retry_mode,error_category,exception_family}` —
  failed processing deliveries, а не фактическое число retry/redelivery
- `payment_retry_exhausted_total` — только terminal failure после реальной redelivery
  (`deliveryAttempt > 1` / retry-topic); immediate permanent recovery сюда не входит
- `payment_recovery_immediate_total{error_category}` — immediate permanent recovery/DLT route без retry
- `payment_retry_duration_seconds`, `payment_retry_inflight`, `payment_retry_topic_records_total`
- `payment_listener_attempts_total{delivery_stage}` и `payment_retry_topic_records_total` — фактические
  listener/retry-topic deliveries; `configured_retry_mode` описывает политику, а не доказанный retry
- `payment_retry_success_after_attempt_total{attempt_bucket}` — фиксированные buckets `1`, `2`, `3`, `4-8`, `9+`
- `payment_partition_blocked_seconds`, `payment_partition_blocking_events_total`
- `dlt_published_total`, `dlt_publish_failures_total`, `dlt_ingress_total`
- `dlt_index_quarantined_total` — успешные публикации записей, которые DLT indexer не смог сохранить после
  bounded non-transient retry, в durable topic `dlt-indexer-quarantine`; Kafka topic head — накопительная
  позиция durable evidence после рестарта JVM, а не текущий unresolved backlog
- `dlt_index_quarantine_publish_failures_total` — indexer не смог сохранить запись и не смог опубликовать её даже
  в durable quarantine; recovery path потерял последнее автоматическое хранилище evidence
- `dlt_unresolved_records`, `dlt_oldest_unresolved_age_seconds`
- `dlt_incidents_by_category`, `dlt_incidents_sla_breached`
- `dlt_incidents_age_band{age_band}` — текущие repository-backed counts в четырёх фиксированных age bands
- `dlt_replay_readiness{state=~"ready|blocked",policy="safe",fix_confirmed="assumed_true"}` — safe-policy
  `ReplayEligibility` projection при явно указанном допущении, что исправление причины уже подтверждено
  (lineage/lock, payload/schema/staleness, inbox/payment/processed state, owner и Provider idempotency). Это не
  фактический результат запроса с `fixConfirmed=false` и не активная naive policy этапов до 11
- `dlt_header_bytes` — histogram суммарного размера key/value всех Kafka headers DLT record

## Deserialization, provider and replay

- `kafka_deserialization_failures_total`, `kafka_invalid_payload_total`
- `kafka_raw_payload_dlt_total`, `kafka_listener_not_invoked_total`
- `provider_requests_total`, `provider_request_duration_seconds`, `provider_timeouts_total`
- `provider_failures_total`, `provider_captures_total`, `provider_duplicate_captures_total`
- `provider_idempotency_hits_total`
- `dlt_replay_attempts_total`; `dlt_replay_published_total` — transport publish, ещё не business success;
  `dlt_replay_success_total` — подтверждённое восстановление; `dlt_replay_failures_total`
- `dlt_replay_audit_failures_total` — broker уже подтвердил replay publish, но primary transition audit row/incident
  в `PUBLISHED` не зафиксировался. Это не безопасный сигнал «повторить»: доставка могла начаться, поэтому состояние
  `PUBLISHED_AUDIT_FAILED` требует сверки audit/consumer evidence
- `dlt_replay_skipped_total`, `dlt_replay_loop_detected_total`, `dlt_replay_duration_seconds`
- `inbox_duplicates_total`

`exception_family` у `payment_events_failed_total` и `payment_processing_failed_attempts_total` берётся только из bounded
allowlist (`provider_timeout`, `provider_unavailable`, `provider_rate_limit`, `partial_side_effect`,
`transient_storage`, `business_rejection`, `invalid_event`, `replay_failure`, `other`). FQCN и message в labels не
попадают.

Kafka lag/offset/rebalance series приходят от `kafka-exporter` и Spring Kafka client metrics; PostgreSQL sessions —
от `postgres-exporter`; JVM/Hikari/HTTP — от Actuator. `make verify` статически проверяет JSON/UID, непустые
PromQL/LogQL/TraceQL targets и каждый PromQL metric selector по явному allowlist всех 14 dashboard. Recording rule
`dlt:business_completion_ratio:5m` фиксирует alert/dashboard window в пять минут. Synthetic Mimir series `ALERTS`
существует только для pending/firing alert instances и имеет labels `alertname`, `alertstate`, `severity`,
`component`, `category`; полный список inactive rules берётся из Grafana Alerting/alertlist, а не из `ALERTS`.
`make smoke`
затем проверяет, что live Mimir/Loki/Tempo принимают каждый запрос, сверяет exact обязательные metric names на
источниках, доказывает свежие counter deltas на одном событии и связывает его structured log, exemplar из Tempo
span-metrics histogram и тот же Tempo trace. Пустой range result допустим для динамической метрики до события, но
опечатка в имени метрики статический contract не пройдёт.
