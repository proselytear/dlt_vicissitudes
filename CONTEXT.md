# Контекст решения DLT Vicissitudes

## Зачем существует стенд

DLT Vicissitudes — исполняемый материал доклада о Kafka failure handling. Он показывает переход от retry и
технического DLT к управляемому восстановлению бизнес-эффекта.

> DLT спасает consumer, но не завершает бизнес-процесс.

Зафиксированный offset, `lag=0`, producer ACK и публикация в DLT/replay topic отвечают только на технические вопросы.
Критерий завершения заказа — подтверждённая операция capture у Provider и надёжно сохранённая запись
`processed_events` либо явный результат отклонения/сверки.

## Архитектура

```text
HTTP → Order Producer → order-events → Payment Consumer
                                      ├─ PostgreSQL inbox/payment state
                                      ├─ Provider Simulator
                                      ├─ retry topics / technical DLT
                                      ├─ business rejection outbox/topic
                                      └─ partial-side-effect incident

order-events-dlt → DLT Operations → owner/SLA → dry-run → replay topic → confirmed outcome

Alloy → Mimir / Loki / Tempo → Grafana
```

Четыре Spring-приложения, Kafka и PostgreSQL не имеют общей транзакции. Стенд добивается effectively-once
семантики бизнес-операции через точную идентичность полезной нагрузки, inbox/locks, идемпотентность Provider,
аудит и сверку, но не заявляет сквозное exactly-once.

## Политика маршрутизации ошибок

| Категория | Политика | Маршрут | Условие завершения |
|---|---|---|---|
| `TRANSIENT` | bounded retry/backoff | main или retry topics; exhaustion → technical DLT | зависимость восстановилась, эффект подтверждён |
| `PERMANENT_TECHNICAL` | без retry | `order-events-dlt` | payload/schema/code исправлены и запись безопасно возвращена |
| `PERMANENT_BUSINESS` | без technical DLT | transactional outbox → `order-events-business-rejections` | принято явное бизнес-решение |
| `PARTIAL_SIDE_EFFECT` | слепой повтор запрещён | `payment-processing-incidents` | внешний эффект однозначно сверён, затем подтверждён/компенсирован |
| `REPLAY_FAILURE` | автоматический цикл запрещён | аудит replay + незакрытый инцидент | новое исправление, dry-run и разрешённая новая попытка |

`dlt-indexer-quarantine` — не альтернативный бизнес-маршрут постоянной ошибки. Это надёжно сохранённое
доказательство только для случая, когда DLT Operations не смог сохранить запись DLT после исчерпания
ограниченных повторов постоянной ошибки индексирования. Временная недоступность БД повторяется без лимита.
Ошибка публикации в quarantine сама является отдельным наблюдаемым инцидентом.

## Эволюция по этапам

| Этап | Что доказывает |
|---:|---|
| 00 | Одно событие создаёт одну операцию capture и надёжно сохранённое завершение. |
| 01 | Transient timeout оправдывает bounded retry. |
| 02 | Permanent error не становится корректным от повторения. |
| 03 | Восемь blocking retries удерживают партицию и корректных followers. |
| 04 | Retry topics возвращают throughput ценой completion order. |
| 05 | DLT изолирует permanent technical record, main consumer продолжает работу. |
| 06 | Kafka health совместим с растущим unresolved business backlog. |
| 07 | Тип ошибки определяет отдельный recovery workflow. |
| 08 | Десериализация ломается до listener; исходные байты сохраняются отдельно. |
| 09 | Наивный replay без идемпотентности Provider повторяет побочный эффект. |
| 10 | Неисправленный replay превращает DLT в генератор новых DLT. |
| 11 | Eligibility, fingerprint, inbox, lock, attempt/rate limits и idempotency делают replay контролируемым. |
| 12 | Owner, SLA и backoffice превращают DLT в операционный процесс. |
| 13 | Финальная архитектура связывает доставку, бизнес-состояние и доказательства восстановления. |

Предохранители безопасного replay включаются на этапе 11. Обязательный owner появляется только на этапе 12 и
сохраняется на этапе 13.

## Жизненный цикл replay

Наивная модель «прочитать DLT → отправить в original topic → считать успехом» запрещена. Перед controlled replay
проверяются:

- incident остаётся unresolved, fix явно подтверждён;
- payload читается, schema поддерживается, возраст допустим;
- fingerprint полезной нагрузки совпадает с исходной идентичностью бизнес-события;
- `processed_events` ещё не подтверждает завершённый эффект;
- неопределённый побочный эффект не требует сверки вместо replay;
- lineage/attempt budget не исчерпан, lock и rate limit доступны;
- для stage 12+ назначен owner;
- идемпотентность Provider доступна и совместима с полезной нагрузкой.

Replay сохраняет исходные key/partition/provenance и получает заголовки `replay-id`, attempt и source.

- `PUBLISHED` — Kafka подтвердил send; бизнес-успех ещё неизвестен.
- `SUCCEEDED` — consumer подтвердил надёжно сохранённое завершение бизнес-операции.
- `FAILED` — replay обработан и снова завершился ошибкой.
- `PUBLISH_UNKNOWN` — результат Kafka publish неоднозначен; повторять вслепую нельзя.
- `PUBLISHED_AUDIT_FAILED` — публикация в Kafka подтверждена, но запись результата аудита не удалась; требуется
  сверка по доказательствам.

Stale/unknown replay IDs не могут завершить активную attempt. Инцидент закрывается только по согласованному
доказательству, а не по факту HTTP 200 от replay endpoint.

## Три вида здоровья

Один дашборд Kafka не отвечает на вопрос «завершён ли бизнес».

| Срез | Дашборды | Вопрос |
|---|---|---|
| System / Kafka | 01 System Overview, 02 Kafka Consumer Health, 04 Partition Blocking | Сервисы доступны? Consumer движется? Есть lag или блокировка партиции? |
| Delivery / Failure | 03 Retry Behavior, 05 DLT False Victory, 07 Error Classification, 08 Deserialization | Где и почему доставка не завершилась? Какой маршрут выбран? |
| Business / Recovery | 06 Business Gap, 09 Provider Side Effects, 10 Replay & Idempotency, 11 Incident SLA | Остался ли незавершённый эффект? Есть owner/SLA? Replay безопасен? |
| Итог / Correlation | 12 Final Reference, 13 Trace & Log Correlation | Сходится ли сквозная картина и можно ли перейти от метрики к доказательству? |
| Alert operations | 14 Alert Overview, Grafana Alerting | Какие правила inactive/pending/firing, что сломалось и куда перейти для разбора? |

Главный контрпример — дашборд 05: lag основного consumer нормализован, но поступление в DLT и число незакрытых
бизнес-инцидентов растут. Финальный
операционный ответ — дашборд 12, дашборд 13 даёт переход к подтверждающим trace/log, а дашборд 14 собирает
все 23 versioned Mimir rules и их pending/firing history. Подробный drill-down доступен в Grafana Alerting.

## Модель Git

- `talk-step-00` … `talk-step-13` сохраняют первоначальные снимки для репетиции и не перемещаются.
- `demo/*` — поддерживаемые ветки с общими merge-коммитами; они не обязаны оставаться линейными.
- `main` реализует этап 13 и должен сохранять то же дерево файлов, что `demo/13-final-reference`.
- `scripts/create-demo-branches.sh` применим только для первоначального создания refs на чистом репозитории.

## Границы решения

- Журнал capture и карта идемпотентности Provider находятся в памяти JVM и теряются после перезапуска.
- Общей транзакции Kafka/PostgreSQL/Provider нет; подтверждение публикации и последующий аудит могут разойтись.
- Outbox бизнес-отклонений работает at-least-once; получатель обязан дедуплицировать.
- Старые DLT без fingerprint закрываются по принципу fail-closed и требуют ручного доказательства.
- Quarantine сохраняет запись, но готового операторского процесса повторной доставки нет.
- Демонстрационные/административные API и payload endpoint не имеют аутентификации; стенд безопасен только при
  loopback binding.
- Alloy читает Docker socket в режиме read-only, но это всё равно чувствительная возможность.
- Версии контейнеров закреплены тегами, а не digests; метаданные проверки Gradle-зависимостей отсутствуют.
- Нет формальной политики хранения, внешнего Alertmanager и доставки уведомлений.
- Kafka — один broker с RF=1; нет HA, TLS, ACL/RBAC и стратегии резервного копирования.
- k6-сценарии проверяют семантику (`1 VU`, `1 iteration`), а не производительность.
- Tempo 3.0.2 может писать известный upstream idle-scheduler `BackendScheduler/Next: no jobs found` как `ERROR`;
  при healthy `/ready` и пустой очереди это шум классификации, а не отказ стенда.

Порядок разработки и Definition of Done находятся в [AGENTS.md](AGENTS.md). Подробная трассировка слайдов,
веток, сценариев и панелей — в [docs/PRESENTATION_TRACEABILITY.md](docs/PRESENTATION_TRACEABILITY.md).
