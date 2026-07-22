# Контекст доклада

## Паспорт

- **Название:** «Превратности DLT: как топик ошибок становится кладбищем бизнес-событий».
- **Спикер:** Евгений Сулейманов, технический директор (CTO), ProzyTech.
- **Аудитория:** Java/Spring-разработчики, архитекторы и SRE, которые эксплуатируют Kafka consumers.
- **Центральный тезис:**

> DLT спасает consumer, но не завершает бизнес-процесс.

Kafka offset, отправка в DLT и успешный Kafka `send` — технические состояния. Критерий успеха здесь другой:
платёжный эффект либо подтверждён, либо явно отклонён/компенсирован ответственным workflow. Поэтому DLT — не
финал обработки, а вход в отдельный процесс восстановления. Технические границы и гарантии подробно описаны в
[архитектуре](ARCHITECTURE.md) и [delivery semantics](DELIVERY_SEMANTICS.md).

## Система, акторы и бизнес-эффект

| Актор | Ответственность | Наблюдаемое доказательство |
|---|---|---|
| **Order Producer** `:8080` | Принимает HTTP-команду, создаёт `ORDER_CONFIRMED`, публикует в `order-events` с business key | HTTP response, `business_events_received_total`, span `order.publish` |
| **Kafka** | `order-events` (3 partitions), retry topics, technical DLT, business rejection, processing incident и replay topics | lag/offset по group/topic/partition, delivery headers |
| **Payment Consumer** `:8081` | Десериализует, валидирует, ведёт stateful inbox/payment FSM, вызывает Provider, классифицирует failure | `processed_events`, payment/inbox state, processing/retry metrics, spans |
| **PostgreSQL** | Хранит inbox, payments, processed events, rejection/incidents и replay audit | durable business state; не заменяется Kafka offset |
| **Provider Simulator** `:8083` | Выполняет внешний capture; умеет timeout, capture-then-error и `Idempotency-Key: eventId` | capture journal, duplicate/idempotency counters |
| **DLT Operations** `:8082` | Индексирует DLT, показывает backoffice, owner/SLA, dry-run, replay, reconciliation и audit | incident API, replay rows, confirmed terminal outcome |
| **Alloy → Mimir/Loki/Tempo → Grafana** | Связывает metrics, structured logs и traces | dashboards 01–13, trace/log links, alerts |

Основной путь:

```text
HTTP command
  → Order Producer
  → order-events
  → Payment Consumer
      → inbox/payments/processed_events (PostgreSQL)
      → Provider capture
      → COMPLETED | business rejection | technical DLT | reconciliation incident
```

### Бизнес-событие

Контракт `OrderConfirmedEvent`, schema version 1:

```json
{
  "eventId": "00000000-0000-0000-0000-000000010001",
  "orderId": "00000000-0000-0000-0000-000000020001",
  "customerId": "00000000-0000-0000-0000-000000001001",
  "amount": 12500.00,
  "currency": "RUB",
  "eventType": "ORDER_CONFIRMED",
  "occurredAt": "2026-07-21T09:30:00Z",
  "schemaVersion": 1
}
```

`eventId` — identity delivery/idempotency, `orderId` — identity платежа, Kafka key обычно равен `orderId`.
Технически валидны только полный payload, `ORDER_CONFIRMED` и `schemaVersion=1`; бизнес-инварианты lab —
`amount >= 0` и `currency=RUB`.

Бизнес-успех означает одновременно: payload разобран; invariants проверены; payment и inbox завершены;
Provider capture подтверждён; `processed_events` содержит `eventId`; повторная delivery не создаёт второй capture.
Kafka/PostgreSQL/Provider не образуют общей транзакции, поэтому стенд демонстрирует effectively-once business
behavior, а не сквозное exactly-once.

## Драматургия: четыре акта

1. **Акт I — retry полезен, но не универсален (`00–02`).** Happy path задаёт критерий успеха; transient timeout
   проходит на третьей delivery; permanent business error бессмысленно расходует retry budget.
2. **Акт II — техническое восстановление имеет цену (`03–06`).** Blocking retry удерживает partition; retry
   topics возвращают throughput ценой completion order; DLT освобождает main consumer; затем `lag=0` оказывается
   совместим с растущим незавершённым бизнесом.
3. **Акт III — ошибка определяет маршрут, replay создаёт новый риск (`07–10`).** Classification разводит четыре
   workflow; deserialization падает до listener; наивный replay дублирует side effect; неизменённый payload
   образует replay loop.
4. **Акт IV — recovery становится продуктовым процессом (`11–13`).** Stateful inbox, Provider idempotency и guards
   делают replay контролируемым; owner/SLA создают ответственность; финальная архитектура закрывает инцидент
   лишь после подтверждения business effect.

## Классы ошибок и политика

| Категория | Примеры | Retry | Маршрут | Критерий восстановления |
|---|---|---|---|---|
| `TRANSIENT` | timeout, 503/429, transient SQL/lock | bounded retry/backoff | main или retry topics; exhaustion → DLT | зависимость снова отвечает, эффект подтверждён |
| `PERMANENT_TECHNICAL` | broken JSON, unknown enum, schema 99 | нет | `order-events-dlt` / quarantine | payload/schema/code исправлены |
| `PERMANENT_BUSINESS` | negative amount, unsupported currency, already paid | нет | `order-events-business-rejections` | явное бизнес-решение |
| `PARTIAL_SIDE_EFFECT` | Provider captured, response потерян | blind retry запрещён | `payment-processing-incidents` | внешнее состояние сверено, затем confirm/compensate |
| `REPLAY_FAILURE` | controlled replay снова упал | auto-loop запрещён | replay attempt `FAILED`, incident остаётся | новый fix, новый dry-run и attempt budget |

Classifier использует тип exception, а не message. Полная таблица маршрутов — в
[ERROR_CLASSIFICATION.md](ERROR_CLASSIFICATION.md); состав сохраняемого DLT record — в
[DLT_CONTRACT.md](DLT_CONTRACT.md).

## Воспроизводимая карта 14 этапов

Ветки линейны, `main` соответствует stage 13, tags `talk-step-00`…`talk-step-13` служат rehearsal anchors.
Каждый `make demo-XX` проверяет активную ветку/runtime stage, очищает state и запускает указанный k6-файл.

| Stage | Git-ветка | k6 / Make target | Основное доказательство |
|---:|---|---|---|
| 00 | `demo/00-happy-path` | `00-happy-path.js` / `demo-00` | один event → один capture → completion; DLT 0 |
| 01 | `demo/01-transient-retry-success` | `01-transient-retry-success.js` / `demo-01` | два timeout, третья delivery успешна |
| 02 | `demo/02-permanent-error-useless-retry` | `02-permanent-error-useless-retry.js` / `demo-02` | три одинаковых failure, Provider не вызван |
| 03 | `demo/03-blocking-retry-partition-lag` | `03-poison-pill-blocks-partition.js` / `demo-03` | poison offset удерживает 30 valid followers |
| 04 | `demo/04-non-blocking-retry-ordering-tradeoff` | `04-non-blocking-retry-ordering.js` / `demo-04` | main продолжает, completion order нарушен |
| 05 | `demo/05-dlt-main-consumer-recovers` | `05-dlt-main-consumer-recovers.js` / `demo-05` | failed record в DLT, следующий с тем же key завершён |
| 06 | `demo/06-dlt-cemetery-business-gap` | `06-dlt-cemetery.js` / `demo-06` | три unowned incident при здоровом control event |
| 07 | `demo/07-error-classification` | `07-error-classification.js` / `demo-07` | transient/technical/business/partial идут в разные workflow |
| 08 | `demo/08-deserialization-before-listener` | `08-deserialization-before-listener.js` / `demo-08` | два raw poison payload сохранены до listener body |
| 09 | `demo/09-naive-replay-duplicate-side-effect` | `09-naive-replay-duplicates.js` / `demo-09` | при выключенной idempotency captures=2 |
| 10 | `demo/10-replay-loop` | `10-replay-loop.js` / `demo-10` | три loop descendant; четвёртый replay блокирует ceiling |
| 11 | `demo/11-safe-replay-inbox-idempotency` | `11-safe-replay.js` / `demo-11` | dry-run + replay topic; capture остаётся один |
| 12 | `demo/12-dlt-incident-owner-sla` | `12-dlt-sla.js` / `demo-12` | unowned replay blocked; owner и SLA breach видимы |
| 13 | `demo/13-final-reference` | `13-final-reference.js` / `demo-13` | happy/rejection/poison/replay/reconciliation сходятся без duplicate |

Exact команды, панели и текст спикера находятся в [DEMO_SCRIPT.md](DEMO_SCRIPT.md), а сводная трассировка
«идея → branch → k6 → metric» — в [PRESENTATION_TRACEABILITY.md](PRESENTATION_TRACEABILITY.md). Механика
переходов и stage-specific config описана в [BRANCHES.md](BRANCHES.md).

## Dashboards и карта метрик

Все dashboards provisioned в Grafana folder **DLT Vicissitudes**. URL имеет вид
`http://localhost:3000/d/<uid>` (`admin` / `admin`). Названия ниже совпадают с provisioned JSON.

| № / UID | Главные панели | Что доказывает / ключевые series |
|---|---|---|
| 01 `dlt-01-system` | **Event RED — rate and errors**, **End-to-end payment completion** | `business_events_received_total`, `business_events_completed_total`, `payment_completion_duration_seconds` |
| 02 `dlt-02-kafka-health` | **Consumer lag by group / topic / partition**, **Listener delivery attempts** | exporter lag/offset, `payment_listener_attempts_total`, `kafka_listener_not_invoked_total` |
| 03 `dlt-03-retry` | **Failed processing attempts by category and configured retry mode**, **Retry duration — first failure to terminal outcome** | `payment_processing_failed_attempts_total`, `payment_retry_exhausted_total`, `payment_retry_duration_seconds` |
| 04 `dlt-04-partition` | **Lag by partition**, **Valid records waiting behind current offset**, **Ordering signal and failed processing by configured retry mode** | partition lag, `payment_partition_blocked_seconds`, `payment_out_of_order_detected_total` |
| 05 `dlt-05-false-victory` | **1. Main consumer lag looks healthy** → **3. DLT ingress grows** → **4. Business gap grows** | healthy lag рядом с `dlt_ingress_total`, `business_events_unresolved`, `dlt_unresolved_records` |
| 06 `dlt-06-business-gap` | **Total unresolved vs unassigned subset**, **Unfinished business effects**, **Oldest unresolved age** | `dlt_unresolved_records`, `orders_pending_payment`, `business_events_unresolved`, `dlt_oldest_unresolved_age_seconds` |
| 07 `dlt-07-classification` | **Classification route rates**, **Current unresolved incidents by category** | retry/DLT/rejection/partial counters, `dlt_incidents_by_category` |
| 08 `dlt-08-deserialization` | **Failure before listener invocation**, **Technical DLT route**, raw evidence logs | `kafka_deserialization_failures_total`, `kafka_raw_payload_dlt_total`, `kafka_listener_not_invoked_total` |
| 09 `dlt-09-provider` | **Duplicate side effects and idempotency protection**, **Local state versus provider side effects** | `provider_captures_total`, `provider_duplicate_captures_total`, `provider_idempotency_hits_total` |
| 10 `dlt-10-replay` | **Replay lifecycle — published is not business-confirmed**, **Idempotency proof**, **Replay loop detection** | `dlt_replay_*`, `inbox_duplicates_total`, provider duplicate/idempotency counters |
| 11 `dlt-11-sla` | **Oldest unresolved event age**, **SLA breaches**, **Total unresolved vs unassigned subset**, **DLT publication failures and index-quarantine evidence** | age/SLA/owner gauges, `business_time_to_recovery_seconds`, `dlt_index_quarantined_total`, `dlt_index_quarantine_publish_failures_total` |
| 12 `dlt-12-reference` | **Business lifecycle routes and rejection outbox**, **Managed recovery states and safety** | received/completed/rejected/DLT, durable indexer quarantine, unresolved age, replay success, provider duplicates |
| 13 `dlt-13-correlation` | **Recent DLT and replay traces**, **Incident / replay logs with trace links** | Tempo spans, Loki fields и `traces_spanmetrics_calls_total` |

Главный визуальный аргумент доклада — dashboard 05: на одном time range main lag и throughput нормализованы,
но DLT ingress, business unresolved и oldest age растут. Kafka-only panel нельзя выдавать за business health.
Полный каталог: [DASHBOARDS.md](DASHBOARDS.md), имена meters: [METRICS.md](METRICS.md), корреляция и alerts:
[OBSERVABILITY.md](OBSERVABILITY.md).

## Controlled replay model

Запрещённая модель:

```text
прочитать DLT → скопировать bytes в original topic → считать работу завершённой
```

> Replay — это повторный бизнес-вызов,
> а не копирование сообщения между топиками.

На mature stages `11+` перед publish проверяются: incident unresolved; fix подтверждён; payload читается;
`schemaVersion=1`; возраст не больше 30 дней; effect ещё не подтверждён в `processed_events`; partial side effect
направлен в reconciliation; lineage attempt budget не исчерпан; lock свободен; owner назначен на operational
stage; Provider подтверждает idempotency; rate limiter разрешает publish.

Dry-run и publish получают audit row. Controlled publish идёт в `order-events-replay` с `replay-id`, attempt,
source и original provenance. Статус `PUBLISHED` означает только Kafka send. `SUCCEEDED` появляется после
`processed_events`; новое падение становится `REPLAY_FAILURE`, не запускает auto-loop. Partial side effect
закрывается отдельным `POST /api/dlt/incidents/{id}/reconcile` только после совпавшего Provider evidence.
Исчерпывающие guards, terminal outcomes и reconciliation — в [REPLAY_MODEL.md](REPLAY_MODEL.md).

## Обязательные формулировки спикера

> DLT спасает consumer, но не завершает бизнес-процесс.

> Retry лечит временную ошибку.
> Permanent error он только повторяет.

> Kafka lag может быть равен нулю,
> пока бизнес-события лежат забытыми в DLT.

> Сообщение в DLT технически не потеряно.
> Но для бизнеса оно может быть потеряно полностью.

> DLT без владельца и SLA —
> кладбище бизнес-событий.

> Если сообщение попало в DLT и никто не обязан его вернуть,
> это архив потерянных бизнес-обещаний.

Финальная формула: попадание в DLT — не окончание обработки, а начало отдельного процесса восстановления
бизнес-эффекта.

## Финальный checklist слушателя

После доклада инженер должен уметь:

- назвать retryable exception classes, backoff и конечный budget;
- объяснить выбор blocking retry против retry topics и цену для partition order;
- различить technical DLT, business rejection и partial-side-effect reconciliation;
- сохранить raw payload, original topic/partition/offset/timestamp, attempts, exception и trace/replay metadata;
- доказать business completion через durable state/effect, а не через offset или Kafka send;
- назначить owner/SLA и наблюдать unresolved count, oldest age, completion ratio и business recovery time;
- выполнить dry-run, проверить schema/staleness/business state/idempotency/lock/rate/attempt guards;
- остановить replay loop и подтвердить, что repeated delivery не создаёт второй side effect;
- назвать человека или команду, которые обязаны довести incident до типизированного terminal outcome.
