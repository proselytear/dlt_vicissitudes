# Alert runbook

Источник истины для правил — `infrastructure/mimir/rules/anonymous/dlt-alerts.yml`. Mimir вычисляет их каждые
15 секунд в namespace `anonymous`, group `dlt-business-lifecycle`. Grafana показывает полный перечень на
[dashboard 14](http://localhost:3000/d/dlt-14-alerts) и подробности выражений на
[Grafana Alerting](http://localhost:3000/alerting/list).

Local lab не содержит Alertmanager, contact point и внешней доставки уведомлений. Состояния `Pending` и `Firing`
видны в Grafana и synthetic series `ALERTS`; отсутствие series означает inactive rule, а не отсутствующее правило.

## Общий порядок разбора

1. Сначала проверить `DemoTelemetryTargetDown` и `DemoTelemetryTargetMissing`: при неполной telemetry зелёный
   бизнес-сигнал недостоверен.
2. Открыть `dashboard_url` из alert annotation и сохранить labels `component`, `category`, `severity`.
3. Для recovery alerts не повторять send/replay вслепую. Сопоставить Kafka ACK, database audit, incident/replay ID
   и фактический Provider effect.
4. Закрывать инцидент только после подтверждённого бизнес-результата; нормализация lag или исчезновение alert
   instance сами по себе не являются завершением заказа.

## Business health и ownership

### DltIncidentSlaBreached

Назначить owner, открыть incident backoffice, проверить возраст, категорию и eligibility. Выбрать контролируемый
replay, сверку Provider или ручное бизнес-решение; не закрывать incident по одному offset.

### DltIngressDetectedWithHealthyMainLag

Сопоставить DLT ingress с `business_events_unresolved`, oldest age и completion ratio. Нулевой main lag означает
только то, что consumer освободил партицию.

### BusinessCompletionRatioDropped

Проверить пяти-минутный recording rule и unresolved identities. Затем разделить потери по business rejection,
technical DLT, partial side effect и незавершённому inbox.

### DltIncidentWithoutOwner

Назначить ответственный team и SLA до replay. Проверить, что owner соответствует типу ошибки и имеет полномочия
подтвердить fix или reconciliation.

### BusinessRejectionOutboxStuck

Проверить Kafka availability, outbox publication state и publisher logs. Backoff достигает 60 секунд, поэтому
состояние дольше двух минут требует вмешательства; удалять pending row вручную нельзя.

## Delivery

### BlockingRetryWithConsumerLag

Открыть partition lag/offset panels и определить poison offset. Проверить exception classification; permanent
ошибка должна уйти в terminal route, а не удерживать partition дополнительными blocking retries.

### RetryExhaustionDetected

Использовать label `error_category`, проверить число и цену attempts. Для transient ошибки исследовать зависимость;
для permanent ошибки исправить classification/include-exclude вместо увеличения лимита.

### DeserializationFailureDetected

Проверить raw payload, content type/schema и deserializer headers. Listener мог не вызываться; восстанавливать нужно
исходные bytes и context, а не создавать новый объект вручную без provenance.

### KafkaConsumerLagSustained

Сравнить lag по `consumergroup/topic` с throughput, group members и block age. Отличить недостаточную производительность
от одного poison offset и от отсутствующего consumer group.

## Recovery safety

### ReplayFailureDetected

Оставить incident unresolved, проверить replay attempt и downstream result. Новая попытка требует нового fix
confirmation и прохождения eligibility, lock, rate и fingerprint checks.

### ReplayPublishAuditFailureDetected

Kafka уже подтвердила publish, но database transition не записан. Найти replay ID в Kafka/downstream и сверить
incident state; повторный publish до reconciliation может создать duplicate effect.

### DltPublishFailureDetected

Проверить Kafka producer error и offset/recovery state consumer. Пока запись не изолирована надёжно, продолжение
обработки и ручной commit требуют отдельного доказательства сохранности payload.

### DltIndexerQuarantineIngressDetected

Новая запись появилась в durable quarantine, потому что primary DLT index не сохранился. Выгрузить payload/headers,
восстановить database indexing и только затем решать replay/closure.

### DltIndexerQuarantinePublishFailureDetected

Не сработали и primary index, и durable quarantine. Немедленно сохранить evidence из logs/Kafka и восстановить
quarantine producer; это более тяжёлый отказ, чем обычный DLT incident.

### BusinessRejectionPublishFailureDetected

Kafka send не подтверждён. Оставить outbox pending, проверить publisher retry и broker; не отмечать rejection как
published вручную без ACK.

### BusinessRejectionPublishStateUncertainDetected

Kafka ACK получен, но outbox transition не сохранён. Сначала найти событие по ключу/headers в Kafka, затем безопасно
сверить database state; слепой resend создаёт duplicate delivery.

### ReplayLoopDetected

Остановить дальнейшие attempts для lineage, проверить, почему replayed event снова попал в DLT, и потребовать новое
исправление. DLT не должен автоматически становиться producer нового DLT.

### ProviderDuplicateCaptureDetected

Остановить blind replay и сопоставить provider operation/idempotency key с inbox/processed event. Подтвердить,
нужна ли компенсация; Kafka delivery success не отменяет повторный внешний effect.

## Platform и telemetry

### PaymentConsumerGroupMissing

Проверить payment-consumer health, Kafka connectivity, group registration и rebalance logs. Наличие process `up=1`
не гарантирует активного group member.

### KafkaBrokerUnavailable

Kafka exporter доступен, но broker count равен нулю. Восстановить broker и только после этого интерпретировать lag,
DLT и publication alerts.

### PostgresUnavailable

PostgreSQL exporter доступен, но database connection не работает. Восстановить storage и проверить Flyway/schema;
не запускать replay до подтверждения inbox/audit persistence.

### DemoTelemetryTargetDown

Найти `up=0` по job/service и проверить target/network/scrape endpoint. До восстановления telemetry отсутствие
других alerts не считается доказательством здоровья.

### DemoTelemetryTargetMissing

Сверить ожидаемую cardinality: четыре Spring apps, четыре observability backend, Kafka/PostgreSQL exporters и Alloy
self (`job="integrations/self"`). Missing series отличается от `up=0` и обычно означает discovery/configuration gap.
