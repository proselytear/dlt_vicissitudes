# DLT contract

DLT record обязан позволить воспроизвести исходную delivery и понять бизнес-влияние без доступа к volatile
consumer memory.

| Поле/header | Назначение |
|---|---|
| raw payload | обязательный original payload, особенно при deserialization failure |
| original topic / partition / offset / timestamp | точная Kafka provenance |
| consumer group | кто не обработал record |
| exception class / message | диагностика; message не используется как metric label |
| delivery attempts | фактический retry budget |
| event type / schema version | contract context, если доступен |
| producer/consumer service + version | release provenance |
| trace ID | переход в Tempo/Loki |
| error category | routing и SLA policy |
| first failure time | возраст, а не только ingress time |
| replay ID / attempt / source | loop detection и audit |

Spring Kafka headers принимаются в двух формах:

- direct `DeadLetterPublishingRecoverer`: `KafkaHeaders.DLT_*`;
- retry-topic infrastructure: `KafkaHeaders.ORIGINAL_*`, `KafkaHeaders.EXCEPTION_*`.

Indexer сохраняет delivery metadata в отдельных колонках `dlt_incidents`, а не только в Kafka record:

| Колонка | Header precedence / fallback |
|---|---|
| `original_timestamp` | `DLT_ORIGINAL_TIMESTAMP` → `ORIGINAL_TIMESTAMP` → `RetryTopicHeaders.DEFAULT_HEADER_ORIGINAL_TIMESTAMP` → timestamp текущего record, если Kafka его предоставила |
| `delivery_attempt` | `KafkaHeaders.DELIVERY_ATTEMPT` → `RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS`; `NULL` означает, что producer/recoverer не передал счётчик |
| `exception_stacktrace` | value exception `DLT_EXCEPTION_STACKTRACE` / `EXCEPTION_STACKTRACE`, затем key exception stacktrace |
| `replay_source` | custom `replay-source`; для controlled replay значение `dlt-operations` |
| `source_replay_id` / `source_replay_attempt` | custom `replay-id` / `replay-attempt`; exact lineage delivery that produced this descendant |

API также возвращает `rootIncidentId`, поэтому источник, номер попытки и общий root lineage доступны оператору,
а не остаются только во временных Kafka headers.

Числовые headers нормализуются как Kafka big-endian `int`/`long` и как decimal UTF-8: это покрывает native
Spring Kafka headers и metadata, прошедшую через header mapper. Timestamp дополнительно принимает ISO-8601.
Нечувствительные metadata доступны в `GET /api/dlt/incidents` и
`GET /api/dlt/incidents/{incidentId}`. Raw payload не дублируется в list/detail JSON и скачивается только через
`GET /api/dlt/incidents/{incidentId}/payload`; полный exception stacktrace также не возвращается в metadata API,
для детальной диагностики оператор переходит в logs по incident/trace link.

Custom low-cardinality routing metadata использует `dlt-error-category`, `dlt-consumer-group`,
`dlt-first-failure-at`. `eventId`, `orderId`, trace ID и exception message не попадают в metric labels. Raw
payload не копируется в logs. Чувствительные данные в реальной системе должны быть encrypted/redacted согласно
data classification; этот lab payload не содержит PII кроме synthetic UUID.

Идемпотентность indexer обеспечивается unique key `(original_topic, original_partition, original_offset)`.
При повторном чтении той же DLT delivery indexer сохраняет первый original timestamp, максимальный известный
delivery attempt и обновляет диагностический stacktrace; новая строка incident не создаётся.
