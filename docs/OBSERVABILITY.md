# Observability

```text
Spring Boot apps
  ├─ /actuator/prometheus ─┐
  ├─ structured JSON logs ─┼→ Grafana Alloy
  └─ OTLP traces ──────────┘      ├→ Mimir
                                  ├→ Loki
                                  └→ Tempo → Grafana
```

Alloy scrape interval — 5s. Mimir работает без multitenancy для local lab; write path `/api/v1/push`, query
base `/prometheus`. Docker discovery читает json-file logs; `eventId`, `orderId`, trace/span/replay/incident IDs
остаются JSON fields/structured metadata и не становятся Loki stream labels.
Discovery обновляется каждые 5 секунд и до создания log tailer фильтруется по Compose project
`dlt-vicissitudes`, поэтому Alloy не читает посторонние локальные контейнеры.
Поле Logstash Encoder `stack_trace` копируется в Loki structured metadata `exception`; полный JSON log при этом
остаётся исходным источником, а stack trace не превращается в высококардинальный stream label.

Для Spring endpoints и observability backends включён `honor_labels`: application metric labels (`service`,
`environment`) не переименовываются в `exported_service`/`exported_environment`, а generated `up` по-прежнему
получает labels scrape target. Поэтому business meters и target-health используют стабильные labels, а
внутренний Grafana label `service` не создаёт ложный `exported_service`.

Custom spans: `order.publish`, `kafka.consume`, `event.validate`, `payment.inbox.acquire`, `payment.persist`,
`provider.capture`, `dlt.index`, `replay.apply`. Spring Kafka/HTTP/JDBC instrumentation добавляет transport spans.
Tempo ограничивает один trace attribute значением 8192 bytes: это сохраняет текущие `exception.stacktrace`, но
оставляет конечную защиту памяти от произвольно больших attributes.
Grafana provisioning связывает Mimir exemplars → Tempo и Loki traceId → Tempo.
Tempo metrics-generator отправляет exemplars, а Mimir принимает их
(`max_global_exemplars_per_user: 100000`). Exemplar — это ссылка от конкретной точки span-metric к trace;
пустой exemplar API до появления traced traffic допустим, постоянная пустота после сценария — нет.
Tempo metrics-generator пишет exemplar label `traceID`; Grafana datasource destination использует точно такое же
имя (camelCase), иначе точка видна, но ссылка на Tempo не строится.

## Семантика сигналов

- `rate(...)` на dashboard подписан как events/requests per second; `increase(...)` — как количество в выбранном
  rolling interval. По умолчанию dashboards открываются за последние 5 минут.
- Kafka exporter использует `-1` для ещё не инициализированного lag/offset. Такие samples исключаются из
  lag/offset panels и alert expressions; `-1` не является отрицательным lag.
- `or vector(0)` используется только после scalar aggregation, где ноль означает отсутствие событий. Его нет у
  grouped series и health selectors: отсутствие telemetry должно отображаться как **No data**, а не как
  безымянная «здоровая» нулевая серия.
- `business_events_received_total` включает typed и raw ingress. `business_events_completed_total` включает
  обычное завершение, replay и подтверждённую provider reconciliation. Completion ratio —
  `completed / received`, ограниченный сверху единицей; `business_recovery_confirmed_total{source=...}` нужен
  отдельно для attribution восстановления и не прибавляется к numerator повторно.
- `payment_inbox_unresolved_records` — незавершённые записи payment inbox; `business_events_unresolved` — union
  unresolved DLT identity, unresolved inbox `event_id` и ещё не опубликованных business rejections (poison без
  event ID учитывается по incident ID). Один event дедуплицируется между источниками. Первый сигнал является
  payment subset, второй — end-to-end business/delivery backlog; они не взаимозаменяемы.
- `payment_processing_failed_attempts_total{configured_retry_mode=...}` считает не «ретраи», а неуспешные
  processing deliveries. Фактические доставки/ретраи показывают `payment_listener_attempts_total{delivery_stage}`
  и `payment_retry_topic_records_total`.
- `payment_retry_exhausted_total` означает exhaustion только после реальной redelivery; immediate permanent
  recovery учитывается отдельно в `payment_recovery_immediate_total{error_category}`.
- `dlt_replay_published_total` означает только публикацию в replay topic. Бизнес-успех подтверждают
  `dlt_replay_success_total` и `business_recovery_confirmed_total`; published != confirmed.
- `dlt_replay_audit_failures_total` означает более узкое окно неопределённости: Kafka ACK уже получен, а primary
  DB audit transition после publish завершился ошибкой. Повторять replay по этому сигналу нельзя; нужно сверить
  replay ID с audit row, incident state и downstream processing.
- `business_rejection_outbox_pending` показывает backlog transactional outbox. Нулевая/непустая series и
  отсутствие series различаются: missing telemetry не подменяется через `vector(0)`.

## Проверка после старта

```bash
curl -fsS http://localhost:8081/actuator/prometheus | grep payment_events
curl -fsSG http://localhost:9009/prometheus/api/v1/query --data-urlencode 'query=dlt_unresolved_records'
curl -fsSG http://localhost:9009/prometheus/api/v1/query --data-urlencode 'query=up{job="spring-apps"}'
curl -fsSG http://localhost:3100/loki/api/v1/query_range --data-urlencode 'query={service_name="payment-consumer"}'
curl -fsS http://localhost:3200/api/search
curl -fsSG http://localhost:9009/prometheus/api/v1/query_exemplars --data-urlencode \
  'query=traces_spanmetrics_latency_bucket'
```

Dashboard contract проверяет каждый PromQL metric selector по явному allowlist; smoke-test проверяет datasource
health, provisioning, принятие запросов всеми тремя backends, обязательные имена на `/actuator/prometheus` и
свежие counter deltas. Пустая dynamic time series до первого события допустима, но неизвестное имя метрики
статический contract не пропустит.

## Alerts

Mimir ruler загружает правила из `infrastructure/mimir/rules/anonymous`. Главный alert —
`DltOldestUnresolvedEventSlaExceeded`. `DltPublishFailureDetected` имеет severity `critical`: при нём recovery
path не смог даже изолировать запись в DLT. `DltIndexerQuarantineIngressDetected` критичен при свежем росте head
durable topic `dlt-indexer-quarantine`: это новая запись, которую indexer не сохранил и которую должен разобрать
оператор. Alert очищается после окна без нового ingress; показанный на dashboard topic head остаётся накопительной
позицией durable evidence после JVM restart и не является unresolved-backlog gauge.
`DltIndexerQuarantinePublishFailureDetected` означает более тяжёлый отказ: indexer не смог опубликовать evidence
даже в quarantine.
`BusinessRejectionPublishFailureDetected` означает ошибку Kafka send
до подтверждённой публикации. `BusinessRejectionPublishStateUncertainDetected` отделяет другой риск: Kafka send
завершился, но published transition не зафиксирован в outbox, поэтому delivery state требует сверки.
`ReplayPublishAuditFailureDetected` аналогично предупреждает о свежем росте replay audit failures после Kafka ACK;
правило использует `increase(...[5m])`, очищается после тихого окна и не превращает исторический counter в вечный
alarm.
`DemoTelemetryTargetDown` отличает `up=0`, а
`DemoTelemetryTargetMissing` проверяет ожидаемую cardinality (4 Spring apps, 4 observability backends и по одному
Kafka/PostgreSQL exporter). Каждый `count()` имеет fallback `or vector(0)`, поэтому полностью исчезнувший job
даёт явный missing signal, а не пустой результат. Остальные правила покрывают
business completion, poison pill, retry exhaustion, deserialization, replay loop/failure, duplicate capture и
owner state. Local lab не включает Alertmanager: alert state виден в Grafana/Mimir, но внешние notifications не
отправляются.
