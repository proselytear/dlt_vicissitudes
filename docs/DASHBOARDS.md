# Grafana dashboards

Все dashboards автоматически provisioned в folder **DLT Vicissitudes**.

1. `01-system-overview-red-use.json` — HTTP/event RED, JVM CPU/heap utilization/threads, GC/Hikari USE, Provider
   duration, retry in-flight и end-to-end payment completion.
2. `02-kafka-consumer-health.json` — consumption, lag/group/topic/partition, rebalance counts и broker/consumer
   records per second.
3. `03-retry-behavior.json` — failed processing attempts по exception/configured retry mode, retry duration,
   фактический retry-topic traffic, exhaustion отдельно от immediate recovery и success by delivery-attempt bucket.
4. `04-partition-blocking.json` — partition lag, explicit block age/poison telemetry, records behind current offset и
   ordering trade-off.
5. `05-dlt-false-victory.json` — main health рядом с DLT/business gap; главный слайд.
6. `06-dlt-cemetery-business-gap.json` — unresolved, oldest age, pending payment, owner/SLA.
7. `07-error-classification.json` — categories и route destinations.
8. `08-deserialization-poison-pill.json` — failure before listener и raw DLT.
9. `09-provider-side-effects.json` — captures, duplicates, idempotency, reconciliation.
10. `10-replay-and-idempotency.json` — replay considered/published/confirmed/failed/skipped, loops, inbox
    duplicates и DLT header-size distribution. Публикация в replay topic явно не называется business success;
    отдельная оранжевая series показывает Kafka-ACK с незафиксированным audit transition.
11. `11-dlt-incidents-sla.json` — oldest age, текущие age bands, breaches, total/unassigned ownership,
    safe-policy ready/blocked при допущении `fixConfirmed=true`, confirmed recovery by source, business MTTR и
    DLT publication/index-quarantine failures и replay publish audit failures, включая накопительный durable
    quarantine topic head (evidence, не unresolved backlog).
12. `12-final-reference.json` — mature lifecycle summary: business contract и rejection outbox backlog,
    per-service/target health, completion, confirmed recovery, replay publication, replay audit uncertainty,
    durable indexer quarantine и safety signals.
13. `13-trace-log-correlation.json` — failed/replay traces and correlated Loki logs. Incident/replay panel
    отфильтровывает обычный application traffic и оставляет записи с `dltIncidentId` или `replayId`.
14. `14-alert-overview.json` — полный список versioned Mimir rules, включая inactive rules, текущие critical/
    warning/pending counts и pending/firing history. Root link открывает Grafana Alerting с expressions и instances.

Dashboard 14 использует native `alertlist` как полный каталог и synthetic `ALERTS` только для активных состояний.
`ALERTS` существует лишь для pending/firing instances, поэтому отсутствие series нельзя трактовать как отсутствие
самого правила. Источник истины и runbook: [ALERTS.md](ALERTS.md).

Dashboard 05 должен читаться слева направо: lag/throughput нормализовались → DLT ingress вырос → business
unresolved/oldest age выросли. Нельзя заменять business panels Kafka-only signals.

В dashboard 02 broker records/s — честно подписанный proxy по положительной скорости роста topic head offset из
`kafka-exporter`; consumer records/s использует Kafka client counter payment-consumer. Committed-offset delta не
используется как throughput fallback: exporter sentinel/reset может дать ложный spike. Это не выдаётся за broker
JMX bytes/records meter.

## Как читать спорные панели

- В ownership panels `total unresolved` и `unassigned subset` показаны отдельными запросами. Их нельзя складывать:
  unassigned уже входит в total.
- В completion panels numerator — только `business_events_completed_total`. Provider reconciliation уже
  инкрементирует этот counter; добавление `business_recovery_confirmed_total` задвоило бы recovery.
- В replay panels `published (not confirmed)` — транспортный факт, а `business-confirmed` / confirmed by source —
  бизнес-факт. Расхождение между ними показывает незавершённое восстановление.
- `publish ACKed, audit transition failed` — не обычный replay failure: Kafka уже приняла запись, но локальный
  audit после ACK дал сбой. Эту series нельзя трактовать как разрешение на повторную отправку.
- В final health panel каждая `up{job,service}` series видна отдельно. Отдельные missing-target series показывают
  исчезнувшие scrape targets; aggregation `max by(job)` здесь запрещена, потому что маскирует частичный outage.
- `increase()` panels показывают количество за rolling interval, а не скорость. Их значение меняется при
  изменении time range / `$__rate_interval`; это ожидаемо.
