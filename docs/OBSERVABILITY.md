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

Custom spans: `order.publish`, `kafka.consume`, `event.validate`, `payment.inbox.acquire`, `payment.persist`,
`provider.capture`, `dlt.index`, `replay.apply`. Spring Kafka/HTTP/JDBC instrumentation добавляет transport spans.
Grafana provisioning связывает Mimir exemplars → Tempo и Loki traceId → Tempo.

## Проверка после старта

```bash
curl -fsS http://localhost:8081/actuator/prometheus | grep payment_events
curl -fsSG http://localhost:9009/prometheus/api/v1/query --data-urlencode 'query=dlt_unresolved_records'
curl -fsSG http://localhost:3100/loki/api/v1/query_range --data-urlencode 'query={service_name="payment-consumer"}'
curl -fsS http://localhost:3200/api/search
```

Dashboards используют реальные custom meters и exporter series; smoke-test проверяет datasource health,
dashboard provisioning и запросы во все три backends. Пустая time series сразу после clean start допустима до
первого scrape/event, но отсутствие metric name после scenario — ошибка.

## Alerts

Mimir ruler загружает правила из `infrastructure/mimir/rules/anonymous`. Главный alert —
`DltOldestUnresolvedEventSlaExceeded`; остальные связывают ingress с healthy lag, business completion, poison
pill, retry exhaustion, deserialization, replay, duplicate provider capture и owner state. Local lab не включает
Alertmanager: alert state виден в Grafana/Mimir, но внешние notifications не отправляются.
