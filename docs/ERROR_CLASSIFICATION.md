# Классификация ошибок

| Категория | Примеры | Retry | Маршрут | Критерий восстановления |
|---|---|---|---|---|
| TRANSIENT | timeout, 503, 429, transient SQL/lock | bounded, backoff | main/retry topics; exhaustion → DLT | исходная зависимость снова отвечает |
| PERMANENT_TECHNICAL | broken JSON, unknown enum, schema 99, missing field | нет | technical DLT/quarantine | payload/schema/code исправлены |
| PERMANENT_BUSINESS | negative amount, unsupported currency, already paid | нет | business rejection | решение владельца бизнес-процесса |
| PARTIAL_SIDE_EFFECT | Provider captured, response lost | blind retry запрещён | reconciliation incident | внешнее состояние сверено |
| REPLAY_FAILURE | controlled replay снова упал | auto-loop запрещён | replay attempt FAILED | новый fix + повторный dry-run |

`ErrorClassifier` использует тип exception, а не message. В `DefaultErrorHandler` сначала включён allow-list mode
`defaultFalse(true)`, затем добавлены только transient types. На stage 02 `NegativeAmountException` намеренно
временно считается retryable, чтобы измеримо показать бесполезность такой политики.

Routing resolver:

```text
PERMANENT_TECHNICAL → order-events-dlt
PERMANENT_BUSINESS  → order-events-business-rejections
PARTIAL_SIDE_EFFECT → payment-processing-incidents
```

Business rejection обрабатывается как явный terminal result; она не загрязняет technical DLT. Partial side
effect остаётся incident, даже если payload валиден: неопределённость относится к уже выполненному эффекту.
