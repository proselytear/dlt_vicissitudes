# Grafana dashboards

Все dashboards автоматически provisioned в folder **DLT Demo**.

1. `01-system-overview-red-use.json` — HTTP/event RED, JVM GC/Hikari USE, Provider duration, retry in-flight и
   end-to-end payment completion.
2. `02-kafka-consumer-health.json` — consumption, lag/group/topic/partition, rebalance counts и broker/consumer
   records per second.
3. `03-retry-behavior.json` — bounded exception families, retry duration, retry-topic traffic, exhaustion и success
   by delivery-attempt bucket.
4. `04-partition-blocking.json` — partition lag, explicit block age/poison telemetry, records behind current offset и
   ordering trade-off.
5. `05-dlt-false-victory.json` — main health рядом с DLT/business gap; главный слайд.
6. `06-dlt-cemetery-business-gap.json` — unresolved, oldest age, pending payment, owner/SLA.
7. `07-error-classification.json` — categories и route destinations.
8. `08-deserialization-poison-pill.json` — failure before listener и raw DLT.
9. `09-provider-side-effects.json` — captures, duplicates, idempotency, reconciliation.
10. `10-replay-and-idempotency.json` — replay attempts/outcomes/loops/inbox duplicates и DLT header-size
    distribution.
11. `11-dlt-incidents-sla.json` — oldest age, текущие age bands, breaches, owner state, current ready/blocked,
    recovery и business MTTR.
12. `12-final-reference.json` — mature lifecycle summary.
13. `13-trace-log-correlation.json` — failed/replay traces and correlated Loki logs.

Dashboard 05 должен читаться слева направо: lag/throughput нормализовались → DLT ingress вырос → business
unresolved/oldest age выросли. Нельзя заменять business panels Kafka-only signals.

В dashboard 02 broker records/s — честно подписанный proxy по положительной скорости роста topic head offset из
`kafka-exporter`; consumer records/s предпочитает Kafka client counter и использует committed-offset delta только
как fallback. Это не выдаётся за broker JMX bytes/records meter.
