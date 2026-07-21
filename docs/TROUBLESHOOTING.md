# Troubleshooting

## Stack не становится healthy

```bash
docker compose ps
docker compose logs --tail=200 kafka postgres order-producer payment-consumer
scripts/wait-for-stack.sh
```

Первый build скачивает Gradle/Maven artifacts и container images. Для всех сервисов нужно около 10 GiB Docker
memory. Loki/Tempo — distroless; их readiness проверяет внешний waiter, а не shell внутри image.

## Kafka недоступен с host или containers

Host использует `localhost:9092`, containers — `kafka:29092`. Kafka настроен с двумя advertised listeners и
KRaft controller listener. Не подставляйте host address в application container.

## Flyway race

Payment Consumer и DLT Operations используют один набор migrations из `kafka-common`; Flyway schema history
lock сериализует startup. Если schema была создана несовместимой старой версией lab: `make down`, затем только
при допустимой потере demo data `docker compose down -v` и `make up`.

## Broken JSON не виден в DLT

Проверьте `order-events-dlt`, group `dlt-operations` и обе семьи headers. `ErrorHandlingDeserializer` должен
оборачивать `JacksonJsonDeserializer`; forwarding producer должен иметь `byte[] → ByteArraySerializer`.

## Replay заблокирован

Ответ dry-run перечисляет blockers. Для stage 11+ нужны `fixConfirmed=true`, valid schema, fresh/unprocessed
event, свободный lock, attempt budget и включённая Provider idempotency. Stage 12+ также требует owner.

## Grafana panel пуст

Сначала запустите соответствующий `make demo-XX`, дождитесь двух scrape intervals, затем проверьте raw metric в
`/actuator/prometheus` и Mimir `/prometheus/api/v1/query`. Mimir write path и query base различаются. Убедитесь,
что dashboard time range включает scenario.

## Trace есть, logs link пуст

Проверьте JSON log field `traceId`, Alloy Docker discovery socket и Loki label `service_name`. Trace ID остаётся
structured metadata, не stream label. На Docker Desktop read-only socket всё равно предоставляет сильный доступ;
он используется только локально.
