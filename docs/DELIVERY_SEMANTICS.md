# Delivery semantics

## Blocking retry

`DefaultErrorHandler` + `ExponentialBackOffWithMaxRetries(2)` дают максимум три delivery: initial + 2 retry.
Container пишет `KafkaHeaders.DELIVERY_ATTEMPT`. Partition остаётся на проблемном offset, поэтому корректные
records за ним ждут. Это сохраняет partition order ценой lag и throughput.

## Non-blocking retry

`@RetryableTopic` переносит transient failure в `order-events-retry-1000` и
`order-events-retry-5000`. Main partition продолжает работу. Completion order больше не совпадает с source
order; `payment_out_of_order_detected_total` делает цену видимой. `attempts=3` у annotation включает initial
delivery, в отличие от `ExponentialBackOffWithMaxRetries(2)`.

Non-blocking retry не применяется к batch listener и не объявляется способом сохранить ordering. Проект
использует record listener и явный deterministic sequence header только для демонстрации.

## Deserialization до listener

`ErrorHandlingDeserializer` оборачивает `JacksonJsonDeserializer<OrderConfirmedEvent>`. При broken JSON или
unknown enum listener body не вызывается. Recoverer восстанавливает original `byte[]` из deserialization
exception; `DelegatingByTypeSerializer(assignable=true)` выбирает `ByteArraySerializer` для raw bytes и
`JacksonJsonSerializer` для normal object.

Direct recoverer и retry-topic infrastructure используют разные семьи headers (`KafkaHeaders.DLT_*` и
`KafkaHeaders.ORIGINAL_*/EXCEPTION_*`). DLT Operations нормализует обе.

## Commit и business completion

Recovered record позволяет container продвинуть offset и восстановить main throughput. Это означает только,
что failure передан следующему workflow. Business completion измеряется отдельно по `processed_events` и
`business_events_completed_total`.

## Business-rejection outbox

Business rejection и outbox row фиксируются одной PostgreSQL-транзакцией, но Kafka ACK и последующий перевод
outbox в `PUBLISHED` не атомарны. Publisher поэтому даёт **at-least-once delivery**: если ACK получен, а DB
transition потерян, запись будет отправлена повторно после lease/backoff. Header `business-outbox-id` и `event-id`
дают downstream-потребителю стабильный ключ дедупликации. `business_rejection_publish_state_uncertain_total`
показывает именно это окно; его нельзя трактовать как доказанный Kafka send failure.
