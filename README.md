# DLT Vicissitudes Lab

Исполняемый стенд доклада **«Превратности DLT: как топик ошибок становится кладбищем бизнес-событий»**.
Спикер: Евгений Сулейманов, CTO ProzyTech.

> DLT спасает consumer, но не завершает бизнес-процесс.

Стенд последовательно воспроизводит полезный retry, проблемное сообщение, блокировку партиции, ложную победу
после DLT, повторный побочный эффект и управляемый replay. Kafka, PostgreSQL и внешний Provider API образуют
разные границы атомарности, поэтому проект не обещает сквозное exactly-once. Успех доказывается сохранённым
бизнес-состоянием и данными Provider, а не только offset-ом или Kafka ACK.

## Требования

Для полного цикла разработки нужны:

- Docker Desktop/Engine с Compose v2 и локальным Unix-socket;
- не менее 10 GiB RAM, доступной Docker;
- Git, Make, Bash, curl, jq, Python 3 и `rg`;
- JDK 25 для локальных Gradle-тестов;
- ShellCheck для обязательного `REQUIRE_SHELLCHECK=1 make verify`.

Docker нужен не только работающему стенду: его используют Testcontainers и k6. Все порты хоста привязаны к
`127.0.0.1`.

## Быстрый старт

```bash
git switch demo/13-final-reference
make up
make smoke
make demo-13
```

`make up` собирает четыре Java-приложения и запускает Kafka KRaft, PostgreSQL, Alloy, Mimir, Loki, Tempo,
Grafana и exporters. Топики, Flyway V1–V6, источники данных, 14 дашбордов и 23 правила оповещения создаются
автоматически.

| Назначение | URL |
|---|---|
| Order Producer | <http://localhost:8080/api/demo/state> |
| Payment Consumer | <http://localhost:8081/api/payments/state> |
| DLT Operations API | <http://localhost:8082/api/dlt/incidents> |
| DLT Backoffice | <http://localhost:8082/dlt> |
| Provider Simulator | <http://localhost:8083/api/admin/stats> |
| Grafana | <http://localhost:3000> (`admin` / `admin`) |
| Alert overview | <http://localhost:3000/d/dlt-14-alerts> |
| Grafana Alerting | <http://localhost:3000/alerting/list> |
| Alloy | <http://localhost:12345> |
| PostgreSQL debug port | `127.0.0.1:15432` → container `5432` |

## Демо-история

`demo/00-happy-path` … `demo/13-final-reference` — поддерживаемые ветки. Общий движок содержит все проверенные
механизмы, а версионируемый `demo-stage.env` выбирает наблюдаемое поведение этапа. После общих исправлений ветки
содержат merge-коммиты и не обязаны оставаться линейной цепочкой коммитов.

`talk-step-00` … `talk-step-13` — неизменяемые снимки первоначальной линейной истории для репетиции. Теги
намеренно не двигаются вслед за исправлениями. `main` реализует этап 13 и должен содержать то же дерево файлов,
что `demo/13-final-reference`, хотя идентификаторы коммитов могут различаться.

```bash
git switch demo/05-dlt-main-consumer-recovers
make up
make demo-05
```

После каждого `git switch` нужен `make up`: Compose перечитает versioned `demo-stage.env` и пересоздаст четыре
контейнера приложений. `make demo-XX` сверяет ветку Git и этап работающего стенда, очищает демонстрационные
данные и запускает профильный k6-сценарий.

| Этап | Смысл |
|---:|---|
| 00–02 | Штатный путь, полезный повтор временной ошибки, бесполезный повтор постоянной ошибки. |
| 03–04 | Блокировка партиции и retry topics с нарушением порядка завершения. |
| 05–06 | DLT освобождает consumer, но незавершённый бизнес накапливается. |
| 07–08 | Маршрутизация по категориям и десериализация до listener. |
| 09–10 | Повторный побочный эффект и replay loop. |
| 11–12 | Безопасный replay, затем owner/SLA/backoffice. |
| 13 | Финальная эталонная архитектура. |

Полная карта: [docs/PRESENTATION_TRACEABILITY.md](docs/PRESENTATION_TRACEABILITY.md). Пошаговый текст для
выступления: [docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md). `scripts/create-demo-branches.sh` предназначен только
для первоначального создания ссылок сопровождающим в чистом репозитории; он не обновляет существующие ветки.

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

Каждое приложение отдаёт `/actuator/prometheus`, пишет структурированные JSON-логи и экспортирует OTLP traces в
Alloy. В метриках нет `eventId`, `orderId`, текста исключения и других меток высокой кардинальности.

## В каком порядке проверять изменения

| Шаг | Команда | Зачем |
|---:|---|---|
| 1 | `./gradlew :apps:<module>:test --tests '<TestClass>'` | Быстро проверить изменённый контракт. |
| 2 | `REQUIRE_SHELLCHECK=1 make verify` | Полный чистый набор Gradle-тестов без пропусков, контракты сопровождения, Bash/ShellCheck, Compose, запросы дашбордов, k6 и Markdown-ссылки. |
| 3 | `make up` | Собрать реальные образы и поднять стенд выбранной ветки. |
| 4 | `make smoke` | Проверить топики, Flyway V1–V6, схему, 14 дашбордов, 23 оповещения, метрики, штатный путь, логи, traces и exemplars. |
| 5 | `make demo-XX` | Доказать семантику сбоя выбранного этапа. |
| 6 | `make verify-all-branches VERIFY_ALL_ARGS='--confirm-destroy-demo-volumes'` | Проверить общее изменение на всех 14 демонстрационных ветках и `main` с чистого состояния. |

Матрица обязательна после изменений общего Java-кода, инфраструктуры, миграций, метрик, оповещений или дашбордов.
Она требует чистое рабочее дерево, все локальные демонстрационные ветки и локальный Unix-socket Docker.

### Что очищают команды

| Команда | Воздействие на данные |
|---|---|
| `make reset` | Очищает бизнес- и демонстрационные данные в работающих томах. |
| `make seed` | По умолчанию сначала вызывает reset; `SEED_SKIP_RESET=true` сохраняет прежние данные. |
| `make smoke` | Reset до и после проверки; `SMOKE_KEEP_DATA=true` отменяет только финальный reset. |
| `make demo-XX` | Всегда очищает бизнес- и демонстрационные данные перед сценарием. |
| Матрица всех веток | Безвозвратно удаляет тома Kafka, PostgreSQL, Mimir, Loki, Tempo, Alloy и Grafana перед каждым этапом и при финальной очистке. |

Операционные команды:

```bash
make ps
make app-logs
make print-links
make render-diagrams
make down
```

Подробные правила и критерии готовности: [AGENTS.md](AGENTS.md).

## Итоговые дашборды

- System/Kafka: [01 System Overview](http://localhost:3000/d/dlt-01-system),
  [02 Kafka Consumer Health](http://localhost:3000/d/dlt-02-kafka-health) и
  [04 Partition Blocking](http://localhost:3000/d/dlt-04-partition).
- Delivery/failure: [03 Retry Behavior](http://localhost:3000/d/dlt-03-retry),
  [05 DLT False Victory](http://localhost:3000/d/dlt-05-false-victory),
  [07 Classification](http://localhost:3000/d/dlt-07-classification) и
  [08 Deserialization](http://localhost:3000/d/dlt-08-deserialization).
- Business/recovery: [06 Business Gap](http://localhost:3000/d/dlt-06-business-gap),
  [09 Provider Side Effects](http://localhost:3000/d/dlt-09-provider),
  [10 Replay & Idempotency](http://localhost:3000/d/dlt-10-replay) и
  [11 Incident SLA](http://localhost:3000/d/dlt-11-sla).
- Финал: [12 Final Reference](http://localhost:3000/d/dlt-12-reference),
  [13 Trace/Log Correlation](http://localhost:3000/d/dlt-13-correlation) и
  [14 Alert Overview](http://localhost:3000/d/dlt-14-alerts). Полный rule drill-down находится в
  [Grafana Alerting](http://localhost:3000/alerting/list); runbook — [docs/ALERTS.md](docs/ALERTS.md).

Состояние Kafka отвечает за механику доставки. Состояние бизнеса требует незакрытых инцидентов/возраста самого
старого, эффекта Provider, owner/SLA и результата replay. Полный каталог панелей: [docs/DASHBOARDS.md](docs/DASHBOARDS.md).

## Доказательства, а не обещания

- `broken-json` отправляет исходные некорректные байты, обходя обычный serializer.
- `ErrorHandlingDeserializer` не вызывает listener; исходные байты доступны отдельным payload endpoint и не
  раскрываются в списке/карточке инцидента.
- Блокирующий retry имеет ограниченный бюджет; постоянные бизнес-ошибки после классификации не повторяются.
- non-blocking retry освобождает main partition и измеряет `payment_out_of_order_detected_total`.
- DLT и business rejection — разные маршруты.
- Неопределённый результат capture у Provider идёт на сверку, а не в слепой повтор.
- Наивный replay при выключенной идемпотентности создаёт второй capture.
- Управляемый replay проверяет payload/schema/возраст/бизнес-состояние/lock/лимит попыток/идемпотентность Provider,
  а на этапе 12+ также owner; добавляет replay headers и ведёт аудит.
- Инцидент закрывается только после появления подтверждённого `processed_events`, а не после отправки в Kafka.

## Документация

- [Правила разработки и тестирования](AGENTS.md)
- [Контекст решения и границы гарантий](CONTEXT.md)
- [Контекст доклада](docs/TALK_CONTEXT.md)
- [Архитектура](docs/ARCHITECTURE.md)
- [Классификация ошибок](docs/ERROR_CLASSIFICATION.md)
- [Delivery semantics](docs/DELIVERY_SEMANTICS.md)
- [DLT contract](docs/DLT_CONTRACT.md)
- [Replay model](docs/REPLAY_MODEL.md)
- [Observability](docs/OBSERVABILITY.md)
- [Технологический стек](docs/TECH_STACK.md)
- [Troubleshooting](docs/TROUBLESHOOTING.md)

## Границы стенда

Все демонстрационные и административные endpoints доступны без аутентификации и безопасны только благодаря
loopback binding. Журнал Provider и карта идемпотентности находятся в памяти JVM; Kafka работает одним broker с
RF=1; нет HA, TLS, ACL/RBAC, резервного копирования, внешнего Alertmanager и формальной политики хранения.
Версии контейнеров закреплены тегами, а не digests. k6 проверяет семантику (`1 VU`, `1 iteration`), а не
производительность. Полный список ограничений находится в
[CONTEXT.md](CONTEXT.md#границы-решения).
