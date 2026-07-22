# Controlled replay model

Запрещённая модель:

```text
прочитать весь DLT → отправить bytes обратно в original topic → считать работу завершённой
```

Replay — повторный бизнес-вызов. До publish final branch проверяет:

1. Incident существует и unresolved.
2. Fix явно подтверждён оператором.
3. Payload десериализуется в поддерживаемый contract.
4. `schemaVersion = 1`.
5. Event не старше 30 дней.
6. `processed_events` ещё не подтверждает эффект.
7. Partial side effect направляется в reconciliation, не replay.
8. Max replay count не исчерпан.
9. Replay lock свободен.
10. Incident имеет owner на operational stage.
11. Provider реально сообщает `idempotencyEnabled=true`.
12. Rate limiter последовательно throttles publish-операции, включая batch replay.

Publish получает `replay-id`, `replay-attempt`, `replay-source`, original topic/partition/offset. Audit row
создаётся и для dry-run, и для publish. Новое падение с replay-id помечает attempt FAILED и увеличивает
`dlt_replay_loop_detected_total`; автоматического возврата в цикл нет.

`PUBLISHED` — не успех. Scheduled reconciler закрывает incident как SUCCEEDED только после появления eventId в
`processed_events`. Это отделяет подтверждение Kafka send от подтверждения бизнес-эффекта.
Если Kafka ACK получен, но последующий DB audit transition не записался, replay получает
`PUBLISHED_AUDIT_FAILED`: повторная отправка блокируется, а оператор сверяет replay ID, audit state и downstream
evidence. Это отдельное окно неопределённости, а не обычный publish failure.
Если между eligibility-check и consume изменилось business state и replay завершился явным
`business_rejections`, scheduled reconciler переводит audit в `FAILED`, закрывает incident с
`replay_status=FAILED` и увеличивает `dlt_replay_business_rejected_total`; такой исход не считается replay success.

Ручной `/resolve` требует owner и типизированный outcome с evidence. Только `BUSINESS_CONFIRMED` при уже
существующем `processed_events` получает `SUCCEEDED`; `REJECTED`, `COMPENSATED` и `DISCARDED_WITH_REASON`
закрываются отдельными terminal status и не маскируются под успешный replay.

Для partial side effect сначала нужно запросить внешнее состояние Provider по event/order identity и выбрать
confirm, compensation или controlled completion. Lab сохраняет такой случай как RECONCILIATION_REQUIRED и
сознательно блокирует safe replay. `POST /api/dlt/incidents/{id}/reconcile` повторно читает provider capture
journal, требует совпадения `eventId` и `orderId`, затем одной DB-транзакцией завершает payment/inbox,
`processed_events`, processing incident и DLT incident. Без внешнего доказательства endpoint отказывает.
