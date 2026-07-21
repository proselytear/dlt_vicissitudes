# Архитектура

## Runtime

```text
HTTP command
  → order-producer
  → order-events (3 partitions)
  → payment-consumer
      → stateful inbox / payments / processed_events (PostgreSQL)
      → provider-simulator (Idempotency-Key = eventId)
      → transient: bounded retry or retry topics
      → permanent technical: order-events-dlt
      → permanent business: order-events-business-rejections
      → uncertain side effect: payment-processing-incidents

order-events-dlt + payment-processing-incidents
  → dlt-operations
  → dlt_incidents + dlt_replay_attempts
  → dry-run / lock / rate limit / replay headers
  → order-events-replay
  → payment-consumer
  → processed_events confirmation
  → incident resolved
```

## Границы согласованности

Kafka commit, локальная PostgreSQL transaction и Provider capture не образуют общей атомарной транзакции.
Проект реализует **effectively-once business behavior**, а не сквозное exactly-once:

- `eventId` уникален в stateful inbox;
- `orderId` уникален в payments;
- inbox различает PROCESSING, COMPLETED, FAILED и RECONCILIATION_REQUIRED;
- Provider получает `Idempotency-Key: eventId`;
- uncertain outcome не retry-ится вслепую;
- reconciliation подтверждает внешний capture и атомарно завершает локальный business state;
- replay закрывает incident только после подтверждённого processed event.

## Stateful inbox

Вставка eventId не означает успех. Acquire переводит событие в PROCESSING, устанавливает короткий lock и
увеличивает attempt count. COMPLETED delivery пропускается как duplicate. Failure освобождает lock и оставляет
diagnostic state. Partial side effect переводит inbox/payment в RECONCILIATION_REQUIRED.

## Почему четыре приложения

Producer, consumer, Provider и DLT Operations имеют независимые failure boundaries. Такое разделение позволяет
реально потерять HTTP response после side effect, увидеть consumer recovery отдельно от business recovery и
сделать replay операцией с owner/audit, а не внутренним методом listener.

PlantUML sources находятся в `docs/diagrams`; `make render-diagrams` создаёт SVG и PNG.
