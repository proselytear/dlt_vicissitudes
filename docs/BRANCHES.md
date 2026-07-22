# Demo branches

Первоначальная история была линейной и зафиксирована неизменяемыми тегами `talk-step-00` … `talk-step-13`.
Поддерживаемые ветки `demo/*` после общего аудита содержат merge-коммиты с исправлениями и больше не обязаны
образовывать линейную цепочку коммитов. Общий движок остаётся единым протестированным набором механизмов;
наблюдаемое поведение выбирается версионируемым `demo-stage.env`, поэтому переключение ветки не требует ручного изменения Java-кода.

| Шаг | Ветка | Новый наблюдаемый режим |
|---:|---|---|
| 00 | `demo/00-happy-path` | baseline success |
| 01 | `demo/01-transient-retry-success` | blocking transient retry |
| 02 | `demo/02-permanent-error-useless-retry` | intentional wrong retry classification |
| 03 | `demo/03-blocking-retry-partition-lag` | partition blockage and lag |
| 04 | `demo/04-non-blocking-retry-ordering-tradeoff` | retry topics, ordering loss |
| 05 | `demo/05-dlt-main-consumer-recovers` | permanent technical failure → immediate DLT |
| 06 | `demo/06-dlt-cemetery-business-gap` | technical health vs business health |
| 07 | `demo/07-error-classification` | category-specific routing |
| 08 | `demo/08-deserialization-before-listener` | ErrorHandlingDeserializer/raw bytes |
| 09 | `demo/09-naive-replay-duplicate-side-effect` | unsafe replay and idempotency off |
| 10 | `demo/10-replay-loop` | replay headers without mature policy; hard safety ceiling |
| 11 | `demo/11-safe-replay-inbox-idempotency` | eligibility, lock, rate limit, inbox/idempotency |
| 12 | `demo/12-dlt-incident-owner-sla` | owner/SLA/backoffice |
| 13 | `demo/13-final-reference` | complete governed recovery architecture |

`main` должен содержать то же дерево файлов, что этап 13, хотя идентификатор коммита может отличаться. Теги
`talk-step-NN` — неизменяемые снимки для репетиции и намеренно не перемещаются вслед за исправлениями.
`scripts/create-demo-branches.sh` проверяет чистое рабочее дерево и предназначен только для первоначального
создания ссылок сопровождающим; скрипт не обновляет уже существующие демонстрационные ветки, теги и ссылки удалённых веток.

Этапы 09/10 отключают требование идемпотентности Provider только для демонстрации сбоя; этапы 11+ включают его
обратно. Предохранители безопасного replay появляются на этапе 11, обязательный owner — на этапе 12+. Этап 04
выбирает `DEMO_RETRY_MODE=non-blocking`; остальные — blocking. Только этап 03 использует восемь блокирующих
повторов; на остальных блокирующих этапах выполняются две повторные попытки.
