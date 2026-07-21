# DLT Vicissitudes Lab

Рабочий стенд доклада **«Превратности DLT: как топик ошибок становится кладбищем бизнес-событий»**.

Спикер: Евгений Сулейманов, CTO ProzyTech.

> DLT спасает consumer, но не завершает бизнес-процесс.

Репозиторий воспроизводит путь от happy path и полезного retry до poison pill, ложной победы после DLT,
duplicate side effect при replay и управляемого восстановления с owner, SLA, stateful inbox и provider
idempotency. Это не обещание сквозного exactly-once: Kafka, PostgreSQL и внешний Provider API образуют разные
границы атомарности.

## Быстрый старт

Нужно: Docker с Compose v2, 10+ GiB свободной памяти и `make`. JDK 25 нужен только для локального `make build`
или `make test`; Docker quick start собирает приложения внутри build-контейнеров.

```bash
make up
make smoke
make demo-13
```

`make up` собирает четыре Java-приложения и поднимает Kafka в KRaft mode, PostgreSQL, Alloy, Mimir,
Loki, Tempo, Grafana, Kafka exporter и PostgreSQL exporter. Topics, Flyway schema, datasources и dashboards
создаются автоматически.

Основные URL:

| Назначение | URL |
|---|---|
| Order Producer | <http://localhost:8080/api/demo/state> |
| Payment Consumer health | <http://localhost:8081/actuator/health> |
| DLT Operations API | <http://localhost:8082/api/dlt/incidents> |
| DLT Backoffice | <http://localhost:8082/dlt> |
| Provider Simulator | <http://localhost:8083/api/admin/stats> |
| Grafana | <http://localhost:3000> (`admin` / `admin`) |
| Alloy | <http://localhost:12345> |

## Демо-история

Ветки `demo/00-happy-path` … `demo/13-final-reference` образуют линейную цепочку; tags `talk-step-00` …
`talk-step-13` указывают на соответствующие шаги. Versioned-файл `demo-stage.env` активирует ровно тот режим,
который объясняет ветка. Общий движок хранит все проверенные механизмы, поэтому ветки остаются пригодными для
повторяемого live demo и не зависят от ручного редактирования Java-кода на сцене.

```bash
git switch demo/05-dlt-main-consumer-recovers
make up
make demo-05
```

Для остальных этапов переключитесь на соответствующую ветку:

```bash
git switch demo/08-deserialization-before-listener && make up && make demo-08
git switch demo/09-naive-replay-duplicate-side-effect && make up && make demo-09
git switch demo/11-safe-replay-inbox-idempotency && make up && make demo-11
git switch demo/12-dlt-incident-owner-sla && make up && make demo-12
```

После каждого `git switch` нужен `make up`: Compose перечитает versioned `demo-stage.env` и пересоздаст четыре
app-контейнера. `run-demo.sh` также сверяет runtime stage и остановится с подсказкой вместо запуска неверного
сценария на контейнерах предыдущей ветки.

Полная карта: [docs/PRESENTATION_TRACEABILITY.md](docs/PRESENTATION_TRACEABILITY.md). Пошаговый текст для
выступления: [docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md).

## Компоненты

```text
Order Producer :8080 → order-events → Payment Consumer :8081
                                           ├─ PostgreSQL
                                           ├─ Provider Simulator :8083
                                           ├─ technical DLT
                                           ├─ business rejection
                                           └─ reconciliation incident

order-events-dlt → DLT Operations :8082 → owner/SLA/dry-run/controlled replay/audit
```

Каждое приложение отдаёт `/actuator/prometheus`, пишет structured JSON logs и экспортирует OTLP traces в
Alloy. В метриках нет `eventId`, `orderId`, exception message и других high-cardinality labels.

## Полезные команды

```bash
make test
make ps
make app-logs
make reset
make seed
make render-diagrams
make print-links
make down
```

Для полной пересборки истории веток на чистом клоне используйте `scripts/create-demo-branches.sh`.

## Доказательства, а не обещания

- `broken-json` отправляет сырые некорректные bytes, обходя normal serializer.
- `ErrorHandlingDeserializer` не вызывает listener и позволяет recoverer восстановить original bytes.
- blocking retry имеет bounded budget; permanent business errors после классификации не retry-ятся.
- non-blocking retry освобождает main partition и измеряет `payment_out_of_order_detected_total`.
- DLT и business rejection — разные маршруты.
- uncertain provider capture идёт в reconciliation, а не в blind retry.
- naive replay при выключенной idempotency создаёт второй capture.
- controlled replay проверяет payload/schema/staleness/business state/lock/attempt budget/owner/provider
  idempotency, добавляет replay headers и ведёт audit.
- incident закрывается только после появления подтверждённого `processed_events`, а не после Kafka send.

## Документация

- [Контекст доклада](docs/TALK_CONTEXT.md)
- [Архитектура](docs/ARCHITECTURE.md)
- [Классификация ошибок](docs/ERROR_CLASSIFICATION.md)
- [Delivery semantics](docs/DELIVERY_SEMANTICS.md)
- [DLT contract](docs/DLT_CONTRACT.md)
- [Replay model](docs/REPLAY_MODEL.md)
- [Observability](docs/OBSERVABILITY.md)
- [Технологический стек](docs/TECH_STACK.md)
- [Troubleshooting](docs/TROUBLESHOOTING.md)

Локальный стенд сознательно использует один Kafka broker и replication factor 1. Это conference lab для
проверки failure semantics, а не production deployment topology.
