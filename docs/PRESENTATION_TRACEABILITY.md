# Presentation traceability

Каждый тезис имеет воспроизводимый HTTP scenario и наблюдаемый сигнал. k6 никогда не пишет в Kafka напрямую.

| Идея / слайд | Git-ветка | k6-сценарий | Make target | Dashboard | Ключевые метрики | Ожидаемый результат |
|---|---|---|---|---|---|---|
| Happy path | `demo/00-happy-path` | `00-happy-path.js` | `demo-00` | 01 System Overview | `business_events_received_total`, `business_events_completed_total` | completion ≈ 100%, DLT 0 |
| Transient retry succeeds | `demo/01-transient-retry-success` | `01-transient-retry-success.js` | `demo-01` | 03 Retry Behavior | `payment_processing_failed_attempts_total`, provider failures | 2 failures, third delivery completes |
| Permanent retry is useless | `demo/02-permanent-error-useless-retry` | `02-permanent-error-useless-retry.js` | `demo-02` | 03 Retry Behavior | retry attempts/exhausted, business completed | same negative amount repeats; no completion |
| Poison pill blocks partition | `demo/03-blocking-retry-partition-lag` | `03-poison-pill-blocks-partition.js` | `demo-03` | 04 Partition Blocking | Kafka exporter lag by partition, listener duration | valid records behind failing offset wait |
| Non-blocking ordering tradeoff | `demo/04-non-blocking-retry-ordering-tradeoff` | `04-non-blocking-retry-ordering.js` | `demo-04` | 04 / 03 | `payment_out_of_order_detected_total`, retry-topic records | main continues; 1,3,2 completion possible |
| DLT recovers main consumer | `demo/05-dlt-main-consumer-recovers` | `05-dlt-main-consumer-recovers.js` | `demo-05` | 05 DLT False Victory | main lag, `dlt_ingress_total` | lag returns to normal; DLT grows |
| Main healthy, business lost | `demo/06-dlt-cemetery-business-gap` | `06-dlt-cemetery.js` | `demo-06` | 06 Cemetery Gap | unresolved, oldest age, pending payment | Kafka green; business red |
| Error classification | `demo/07-error-classification` | `07-error-classification.js` | `demo-07` | 07 Classification | incidents by category, rejection/retry counts | four failures reach four policies |
| Deserialization before listener | `demo/08-deserialization-before-listener` | `08-deserialization-before-listener.js` | `demo-08` | 08 Poison Pill | deserialization, raw DLT, listener-not-invoked | broken bytes preserved; listener body absent |
| Naive replay duplicates effect | `demo/09-naive-replay-duplicate-side-effect` | `09-naive-replay-duplicates.js` | `demo-09` | 09 Provider Side Effects | captures, duplicate captures | capture count for order becomes 2 |
| Replay loop | `demo/10-replay-loop` | `10-replay-loop.js` | `demo-10` | 10 Replay | replay loops/failures/header bytes | repeated failure stops at physical demo limit |
| Safe replay | `demo/11-safe-replay-inbox-idempotency` | `11-safe-replay.js` | `demo-11` | 10 Replay | idempotency hits, inbox duplicates, replay success | no second provider capture |
| Owner + SLA | `demo/12-dlt-incident-owner-sla` | `12-dlt-sla.js` | `demo-12` | 11 Incident SLA | oldest age, breaches, owner state | incident has accountable recovery window |
| Reference architecture | `demo/13-final-reference` | `13-final-reference.js` | `demo-13` | 12 Final Reference / 13 Correlation / 14 Alerts | routing + business lifecycle + `ALERTS` | policies, evidence and operational alerts coexist |

Ключевой слайд использует dashboard 05: на одном временном диапазоне main consumer lag/throughput нормализуются,
а DLT ingress и business unresolved продолжают расти. Это визуальное доказательство центрального тезиса.
