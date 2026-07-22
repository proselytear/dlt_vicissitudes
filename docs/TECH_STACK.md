# Technology stack and version policy

Version snapshot: **2026-07-21**.

The Spring Boot bill of materials is the primary source of application
dependency versions. Testcontainers test dependencies use a separately pinned
BOM. Infrastructure uses exact, non-floating container tags. The four
application images are built from the repository root, use the Gradle wrapper,
and run as UID/GID `10001`.

## JVM and build baseline

| Layer | Selected version | Coordinate or setting |
| --- | --- | --- |
| Java | Temurin 25.0.3+9 | Gradle toolchain `JavaLanguageVersion.of(25)` |
| Gradle | 9.6.1 | `gradle/wrapper/gradle-wrapper.properties` |
| Spring Boot | 4.1.0 | plugin `org.springframework.boot`; BOM `org.springframework.boot:spring-boot-dependencies:4.1.0` |
| Spring dependency management plugin | 1.1.7 | plugin `io.spring.dependency-management` |
| Spring Framework | 7.0.8 | managed by the Boot BOM; includes `org.springframework:spring-jdbc` |
| Spring Kafka | 4.1.0 | `org.springframework.kafka:spring-kafka`, `org.springframework.kafka:spring-kafka-test` |
| Apache Kafka client | 4.2.1 | `org.apache.kafka:kafka-clients` |
| Jackson 3 | 3.1.4 | `tools.jackson.core:jackson-core`, `tools.jackson.core:jackson-databind` |
| Flyway | 12.4.0 | `org.flywaydb:flyway-core`, `org.flywaydb:flyway-database-postgresql` |
| PostgreSQL JDBC | 42.7.11 | `org.postgresql:postgresql` |
| Micrometer | 1.17.0 | `io.micrometer:micrometer-observation`, `io.micrometer:micrometer-registry-prometheus` |
| Micrometer Tracing | 1.7.0 | `io.micrometer:micrometer-tracing-bridge-otel` |
| OpenTelemetry Java | 1.62.0 | `io.opentelemetry:opentelemetry-exporter-otlp` |
| Testcontainers | 2.0.5 | `testcontainers-junit-jupiter`, `testcontainers-kafka`, `testcontainers-postgresql` |

Application dependencies covered by Spring Boot intentionally omit versions.
The Boot plugin together with `io.spring.dependency-management` imports the Boot
BOM. Testcontainers modules omit individual versions because the separately
pinned Testcontainers BOM supplies them. The applications use these Boot 4
starters where applicable:

- `org.springframework.boot:spring-boot-starter-webmvc`
- `org.springframework.boot:spring-boot-starter-kafka`
- `org.springframework.boot:spring-boot-starter-data-jdbc`
- `org.springframework.boot:spring-boot-starter-actuator`
- `org.springframework.boot:spring-boot-starter-opentelemetry`
- `org.springframework.boot:spring-boot-starter-validation`
- `org.springframework.boot:spring-boot-starter-thymeleaf`
- `org.springframework.boot:spring-boot-starter-test`

PostgreSQL support in Flyway is a separate runtime module, so database-enabled
applications include both `flyway-core` and
`flyway-database-postgresql`. Metrics use
`micrometer-registry-prometheus`; traces use the Boot OpenTelemetry starter and
the `management.opentelemetry.tracing.export.otlp.*` property family.

## Kafka and Jackson 3 API line

Spring Kafka 4.1 uses the Jackson 3 serializers:

```text
org.springframework.kafka.support.serializer.JacksonJsonSerializer
org.springframework.kafka.support.serializer.JacksonJsonDeserializer
```

They are backed by `tools.jackson.databind.json.JsonMapper`. Do not replace
them with the deprecated Jackson 2 `JsonSerializer` or `JsonDeserializer`, and
do not add `com.fasterxml.jackson.core:jackson-databind` directly. Configure a
serializer/deserializer either through setters/fluent methods or through Kafka
properties, not both; calling a setter causes the later Kafka `configure(...)`
path to be skipped.

Testcontainers 2 uses the relocated classes
`org.testcontainers.kafka.KafkaContainer` and
`org.testcontainers.postgresql.PostgreSQLContainer`, with the renamed
`testcontainers-*` artifacts.

## Container images

| Service | Exact tag | Reason |
| --- | --- | --- |
| Java build | `eclipse-temurin:25.0.3_9-jdk-noble` | Matches the Java 25 toolchain |
| Java runtime | `eclipse-temurin:25.0.3_9-jre-noble` | Smaller runtime with the same Temurin patch |
| Kafka | `apache/kafka:4.2.1` | Matches the Boot-managed Kafka client and runs KRaft |
| PostgreSQL | `postgres:18.4-alpine3.24` | Repository-pinned and tested PostgreSQL 18 patch snapshot |
| Grafana | `grafana/grafana:13.1.1` | Repository-pinned and tested OSS image; not `grafana/grafana-oss` |
| Alloy | `grafana/alloy:v1.18.0` | Collector for logs, metrics, and OTLP traces |
| Mimir | `grafana/mimir:3.1.3` | Prometheus-compatible metrics backend |
| Loki | `grafana/loki:3.7.3` | Log backend; Promtail is removed from the 3.7 line |
| Tempo | `grafana/tempo:3.0.2` | Repository-pinned and tested Tempo 3 snapshot |
| k6 | `grafana/k6:2.1.0` | Repository-pinned and tested semantic scenario runner |
| Kafka exporter | `danielqsj/kafka-exporter:v1.9.0` | Consumer-group lag, offsets, partitions, and broker inventory |
| PostgreSQL exporter | `prometheuscommunity/postgres-exporter:v0.19.1` | Database availability and session telemetry |

The Dockerfiles deliberately require the repository root as build context:

```bash
docker build -f apps/order-producer/Dockerfile .
docker build -f apps/payment-consumer/Dockerfile .
docker build -f apps/dlt-operations/Dockerfile .
docker build -f apps/provider-simulator/Dockerfile .
```

Each is a multi-stage build using the Gradle 9.6.1 wrapper. Only the executable
Boot jar crosses into the runtime stage. Runtime processes are non-root, use
graceful shutdown, and expose a Docker health check against
`/actuator/health/readiness`.

## Deliberate version-skew decisions

1. **Kafka broker 4.2.1 matches the repository dependency baseline.** Spring Boot 4.1.0
   manages `kafka-clients:4.2.1`. A matching broker makes protocol behaviour
   deterministic for the demo. Kafka 4 is KRaft-only; no ZooKeeper is used.
2. **One Boot BOM, no per-library upgrades.** Framework, Spring Kafka,
   Jackson, Micrometer, OpenTelemetry, Flyway, PostgreSQL JDBC, and
   Testcontainers remain on the tested Boot 4.1 line unless the entire baseline
   is deliberately upgraded and re-tested.
3. **PostgreSQL server and driver have different version schemes.** PostgreSQL
   18.4 is served by JDBC 42.7.11 and Flyway 12.4.0. PostgreSQL 18 images persist
   `/var/lib/postgresql`; the pre-18 `/var/lib/postgresql/data` volume target is
   not used.
4. **Grafana components are independently versioned.** Their numbers are not
   expected to align. Tempo 3 configuration is not compatible with Tempo 2;
   the lab uses a fresh monolithic Tempo 3 configuration, which does not need a
   separate Kafka cluster.
5. **k6 remote write is experimental.** Use
   `-o experimental-prometheus-rw` with
   `K6_PROMETHEUS_RW_SERVER_URL=http://mimir:9009/api/v1/push`; validate this
   path when upgrading k6.
6. **Container image version tags are pinned inputs, not immutable identities.** For release-grade
   reproduction, additionally pin registry index digests and refresh those
   pins after reviewed security rebuilds.

Mimir multitenancy should be disabled for this single-tenant local lab or every
write/query must carry `X-Scope-OrgID`. Loki and Tempo images are distroless and
must not use in-container `curl`/`CMD-SHELL` health checks; probe them from
Compose or another container. Alloy replaces Promtail.

Application and demo settings are committed in `docker-compose.yml` and branch-specific `demo-stage.env`. The
`.env.example` file contains only optional host-side script overrides; direct Bash invocations must explicitly
source it. It does not override committed Compose service settings implicitly.

## Official sources

- [Spring Boot 4.1 system requirements](https://docs.spring.io/spring-boot/system-requirements.html)
- [Spring Boot managed dependency coordinates](https://docs.spring.io/spring-boot/appendix/dependency-versions/coordinates.html)
- [Spring Boot build systems and starters](https://docs.spring.io/spring-boot/reference/using/build-systems.html)
- [Spring Boot OpenTelemetry tracing](https://docs.spring.io/spring-boot/reference/actuator/tracing.html)
- [Spring Kafka serializer/deserializer reference](https://docs.spring.io/spring-kafka/reference/kafka/serdes.html)
- [Gradle Java compatibility](https://docs.gradle.org/current/userguide/compatibility.html)
- [Eclipse Temurin 25 releases](https://github.com/adoptium/temurin25-binaries/releases/)
- [Eclipse Temurin official image](https://hub.docker.com/_/eclipse-temurin/)
- [Apache Kafka downloads](https://kafka.apache.org/community/downloads/)
- [Apache Kafka official Docker examples](https://github.com/apache/kafka/blob/trunk/docker/examples/README.md)
- [Testcontainers Kafka module](https://java.testcontainers.org/modules/kafka/)
- [Testcontainers PostgreSQL module](https://java.testcontainers.org/modules/databases/postgres/)
- [PostgreSQL 18.4 release](https://www.postgresql.org/about/news/postgresql-184-1710-1614-1518-and-1423-released-3297/)
- [PostgreSQL official image](https://hub.docker.com/_/postgres)
- [Grafana 13.1.1](https://github.com/grafana/grafana/releases/tag/v13.1.1)
- [Grafana Alloy 1.18.0](https://github.com/grafana/alloy/releases/tag/v1.18.0)
- [Grafana Mimir 3.1.3](https://github.com/grafana/mimir/releases/tag/mimir-3.1.3)
- [Grafana Loki 3.7.3](https://github.com/grafana/loki/releases/tag/v3.7.3)
- [Grafana Tempo 3.0 release notes](https://grafana.com/docs/tempo/latest/release-notes/v3-0/)
- [Grafana k6 2.1.0](https://github.com/grafana/k6/releases/tag/v2.1.0)
- [Kafka exporter 1.9.0](https://github.com/danielqsj/kafka_exporter/releases/tag/v1.9.0)
- [PostgreSQL exporter 0.19.1](https://github.com/prometheus-community/postgres_exporter/releases/tag/v0.19.1)
