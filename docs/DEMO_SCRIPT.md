# Live demo script

## Перед выходом на сцену

Команды выполняются из корня репозитория. После каждого `git switch` обязателен `make up`: Compose перечитает
`demo-stage.env`, пересоберёт приложения и `run-demo.sh` проверит runtime stage. Grafana доступна на
<http://localhost:3000> (`admin` / `admin`), DLT Backoffice — на <http://localhost:8082/dlt>.

`make demo-XX` сам очищает business state перед сценарием, настраивает Provider, запускает deterministic k6 и
печатает ссылки. Указанный после каждого этапа `make reset` очищает данные перед повторным прогоном, но не
обнуляет process counters: в Grafana показывайте свежий time range и изменение за текущий запуск.

Перед одиночным live-прогоном выполните `make verify`, затем `make up && make smoke`. Полная матрица запускается
только из clean worktree командой
`make verify-all-branches VERIFY_ALL_ARGS='--confirm-destroy-demo-volumes'`: она последовательно тестирует все
14 веток, каждый раз удаляет demo Compose volumes и в конце возвращает исходную ветку; Git refs не переписываются.

## 00 — Happy path

```bash
git switch demo/00-happy-path
make up
make demo-00
```

- **Открыть:** dashboard **01 System Overview — RED / USE** (`dlt-01-system`).
- **Панели:** **Event RED — rate and errors**, затем **End-to-end payment completion**.
- **Сказать:** «Offset и бизнес-эффект пока совпадают: зафиксируем полный критерий успеха».
- **Ожидать:** один `ORDER_CONFIRMED`, один completed inbox/payment, один Provider capture, zero duplicates и
  zero DLT incidents.
- **Сброс:** `make reset`.

## 01 — Transient retry succeeds

```bash
git switch demo/01-transient-retry-success
make up
make demo-01
```

- **Открыть:** dashboard **03 Retry Behavior** (`dlt-03-retry`).
- **Панели:** **Failed processing attempts by category and configured retry mode**,
  **Successful business completion by delivery-attempt bucket**.
- **Сказать:** «Retry действительно лечит временную ошибку, если budget конечен и причина исчезает».
- **Ожидать:** ровно три Provider requests: два timeout и успешная третья delivery; один capture, completed inbox,
  DLT 0.
- **Сброс:** `make reset`.

## 02 — Permanent error only repeats

```bash
git switch demo/02-permanent-error-useless-retry
make up
make demo-02
```

- **Открыть:** dashboard **03 Retry Behavior** (`dlt-03-retry`).
- **Панели:** **Failed processing attempts by category and configured retry mode**,
  **Retry duration — first failure to terminal outcome**.
- **Сказать:** «Retry лечит временную ошибку. Permanent error он только повторяет».
- **Ожидать:** negative amount намеренно классифицирован как retryable; initial delivery + 2 retry дают три
  одинаковых failure, Provider requests остаются 0, business effect не завершён, exhausted record индексируется.
- **Сброс:** `make reset`.

## 03 — Blocking retry blocks a partition

```bash
git switch demo/03-blocking-retry-partition-lag
make up
make demo-03
```

- **Открыть:** dashboard **04 Partition Blocking** (`dlt-04-partition`).
- **Панели:** **Lag by partition**, **Valid records waiting behind current offset**, **Poison record / blocking retry telemetry**.
- **Сказать:** «Сохраняя partition order, blocking retry удерживает не только poison record, но и корректные
  записи за его offset».
- **Ожидать:** branch config фиксирует `DEMO_BLOCKING_RETRIES=8`; poison и 30 разных valid orders используют один
  Kafka key; initial delivery + 8 retry (девять delivery poison record) дают
  видимый lag/blocked interval, затем partition продвигается, минимум один follower завершается, poison остаётся
  unresolved.
- **Сброс:** `make reset`.

## 04 — Non-blocking retry trades ordering for throughput

```bash
git switch demo/04-non-blocking-retry-ordering-tradeoff
make up
make demo-04
```

- **Открыть:** dashboard **04 Partition Blocking** (`dlt-04-partition`); при необходимости dashboard
  **03 Retry Behavior** (`dlt-03-retry`).
- **Панели:** **Ordering signal and failed processing by configured retry mode** и
  **Retry-topic deliveries in rolling interval and current in-flight**.
- **Сказать:** «Retry topics возвращают main throughput, но completion order больше не равен source order».
- **Ожидать:** три разных business orders с общим Kafka/sequence key завершаются; первая delivery один раз падает,
  все captures равны 3, requests ≥ 4, `payment_out_of_order_detected_total` увеличивается.
- **Сброс:** `make reset`.

## 05 — DLT recovers the main consumer

```bash
git switch demo/05-dlt-main-consumer-recovers
make up
make demo-05
```

- **Открыть:** dashboard **05 DLT False Victory** (`dlt-05-false-victory`).
- **Панели:** **1. Main consumer lag looks healthy**, **2. Main throughput recovers**, **3. DLT ingress grows**.
- **Сказать:** «DLT действительно спасает main consumer — именно поэтому его легко принять за финал».
- **Ожидать:** unsupported schema и следующий valid event имеют один Kafka key; первый становится unresolved DLT
  incident, второй проходит и создаёт ровно один Provider capture, lag возвращается к норме.
- **Сброс:** `make reset`.

## 06 — The DLT cemetery / business gap

```bash
git switch demo/06-dlt-cemetery-business-gap
make up
make demo-06
```

- **Открыть:** dashboard **06 DLT Cemetery / Business Gap** (`dlt-06-business-gap`).
- **Панели:** **Total unresolved vs unassigned subset**, **Unfinished business effects**, **Oldest unresolved age**.
- **Сказать:** «Kafka lag может быть равен нулю, пока бизнес-события лежат забытыми в DLT».
- **Ожидать:** три exhausted Provider failure создают минимум три unresolved/unassigned incident и незавершённых
  inbox; отдельный healthy control event завершается. Main path green, business gap red.
- **Сброс:** `make reset`.

## 07 — Error classification is routing policy

```bash
git switch demo/07-error-classification
make up
make demo-07
```

- **Открыть:** dashboard **07 Error Classification** (`dlt-07-classification`).
- **Панели:** **Classification route rates**, **Current unresolved incidents by category**,
  **Partial side effect and replay failures**.
- **Сказать:** «Один error handler не означает одну политику: категория ошибки выбирает recovery workflow».
- **Ожидать:** transient timeout завершается после retry; unsupported schema становится technical incident;
  negative amount — отдельной business rejection; capture-then-error — partial-side-effect incident. В DLT index
  ровно technical + partial, business rejection туда не попадает, Provider duplicate 0.
- **Сброс:** `make reset`.

## 08 — Deserialization fails before the listener

```bash
git switch demo/08-deserialization-before-listener
make up
make demo-08
```

- **Открыть:** dashboard **08 Deserialization / Poison Pill** (`dlt-08-deserialization`) и payload endpoint из
  incident API.
- **Панели:** **Failure before listener invocation**, **Technical DLT route**, **Broken JSON / unknown enum evidence**.
- **Сказать:** «Иногда failure возникает раньше, чем существует DTO и выполняется первая строка listener».
- **Ожидать:** broken JSON и `ORDER_CANCELLED` создают два `DeserializationException` incident; original bytes
  доступны через `/api/dlt/incidents/{id}/payload`; listener-not-invoked и raw-payload-DLT counters растут на 2.
- **Сброс:** `make reset`.

## 09 — Naive replay duplicates a side effect

```bash
git switch demo/09-naive-replay-duplicate-side-effect
make up
make demo-09
```

- **Открыть:** dashboard **09 Provider Side Effects** (`dlt-09-provider`).
- **Панели:** **Duplicate side effects and idempotency protection**, **Local state versus provider side effects**.
- **Сказать:** «Replay — это повторный бизнес-вызов, а не копирование сообщения между топиками».
- **Ожидать:** Provider idempotency выключена; первый capture коммитится до потерянного ответа, naive replay идёт
  в `order-events`, Provider captures становится 2 и duplicate counter ≥ 1.
- **Сброс:** `make reset`.

## 10 — Replay loop

```bash
git switch demo/10-replay-loop
make up
make demo-10
```

- **Открыть:** dashboard **10 Replay and Idempotency** (`dlt-10-replay`).
- **Панели:** **Replay loop detection**, **Replay lifecycle — published is not business-confirmed**,
  **Replay audit logs — click traceId to open Tempo**.
- **Сказать:** «Replay без fix verification, lineage budget и audit превращает DLT в цикл».
- **Ожидать:** неизменённый schema-99 payload трижды наивно возвращается в `order-events`; появляются три
  `REPLAY_FAILURE` descendants, total/unresolved incidents ≥ 4, loop counter растёт на 3, четвёртый replay
  получает `BLOCKED` по physical lineage ceiling.
- **Сброс:** `make reset`.

## 11 — Safe replay with inbox and idempotency

```bash
git switch demo/11-safe-replay-inbox-idempotency
make up
make demo-11
```

- **Открыть:** dashboard **10 Replay and Idempotency** (`dlt-10-replay`).
- **Панели:** **Replay lifecycle — published is not business-confirmed**, **Idempotency proof**,
  **Replay audit logs — click traceId to open Tempo**.
- **Сказать:** «Безопасность replay — это совместная гарантия eligibility, audit, stateful inbox и idempotent
  внешнего effect».
- **Ожидать:** исходные три timeout exhaust retry; после fix dry-run=`READY`, controlled replay публикуется в
  `order-events-replay`, payment/capture завершается ровно один раз, incident resolved; повторный replay=`BLOCKED`
  и capture остаётся 1.
- **Сброс:** `make reset`.

## 12 — Incident owner and SLA

```bash
git switch demo/12-dlt-incident-owner-sla
make up
make demo-12
```

- **Открыть:** DLT Backoffice <http://localhost:8082/dlt> и dashboard **11 DLT Incidents / SLA**
  (`dlt-11-sla`).
- **Панели:** **Total unresolved vs unassigned subset**, **SLA breaches**, **Oldest unresolved event age**,
  **Safe-policy replay eligibility — assuming fix confirmed**.
- **Сказать:** «DLT без владельца и SLA — кладбище бизнес-событий».
- **Ожидать:** dry-run unowned incident=`BLOCKED`; назначение `payments-oncall` убирает owner blocker; намеренно
  короткий `PT1S` переходит в `BREACHED`; после Provider fix новый dry-run=`READY`.
- **Сброс:** `make reset`.

## 13 — Final reference architecture

```bash
git switch demo/13-final-reference
make up
make demo-13
```

- **Открыть:** dashboard **12 Final Reference Architecture** (`dlt-12-reference`), затем
  **13 Trace / Log Correlation** (`dlt-13-correlation`), **14 Alert Overview** (`dlt-14-alerts`),
  Grafana Alerting (`/alerting/list`) и DLT Backoffice.
- **Панели:** **Business lifecycle routes and rejection outbox**, **Managed recovery states and safety**,
  **Recent DLT and replay traces**, **Incident / replay logs with trace links**, **All Mimir alert rules**,
  **Current active alert instances**.
- **Сказать:** «Попадание в DLT — начало recovery process; финал наступает только после типизированного и
  подтверждённого business outcome».
- **Ожидать:** пять разных inputs дают happy completion, отдельную business rejection, unresolved poison,
  Provider-evidence reconciliation и controlled replay. Итоговые exact invariants: payments/captured=`3/3`,
  inbox completed/unresolved=`4/0`, business rejections=`1`, Provider requests/captures/duplicates=`6/3/0`,
  DLT total/unresolved/without-owner=`3/1/1`; единственный unresolved — именно broken-JSON poison event.
- **Сброс:** `make reset`; после выступления `make down`.

## Ручные evidence-проверки

```bash
curl -fsS http://localhost:8080/api/demo/state | jq
curl -fsS http://localhost:8081/api/payments/state | jq
curl -fsS http://localhost:8082/api/dlt/incidents/summary | jq
curl -fsS http://localhost:8082/api/dlt/incidents | jq
curl -fsS http://localhost:8083/api/admin/stats | jq
curl -fsS http://localhost:8083/api/admin/captures | jq
```

## Live-risk policy

До выступления отдельно прогнать 03, 04, 09, 10 и 13. Не запускать бесконечный physical replay loop: stage 10
имеет детерминированный предел в три published replay и блокирует четвёртый. Если live runtime недоступен,
показывать заранее сохранённый свежий Grafana time range и соответствующий k6 summary; тезис должен оставаться
связан с конкретной панелью и проверяемым business state.
