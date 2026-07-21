# syntax=docker/dockerfile:1.7

ARG TEMURIN_VERSION=25.0.3_9

FROM eclipse-temurin:${TEMURIN_VERSION}-jdk-noble AS builder

WORKDIR /workspace

COPY --chmod=0755 gradlew ./gradlew
COPY gradle ./gradle
COPY settings.gradle.kts build.gradle.kts gradle.properties ./
COPY apps ./apps
COPY libs ./libs

RUN --mount=type=cache,target=/root/.gradle,sharing=locked \
    ./gradlew --no-daemon :apps:provider-simulator:bootJar

RUN set -eu; \
    jar_file="$(find apps/provider-simulator/build/libs -maxdepth 1 -type f \
        -name '*.jar' ! -name '*-plain.jar' ! -name '*-sources.jar' -print -quit)"; \
    test -n "${jar_file}"; \
    cp "${jar_file}" /workspace/application.jar

FROM eclipse-temurin:${TEMURIN_VERSION}-jre-noble AS runtime

RUN apt-get update \
    && apt-get install --yes --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 app \
    && useradd --uid 10001 --gid app --no-create-home --home-dir /app \
        --shell /usr/sbin/nologin app

WORKDIR /app

COPY --from=builder --chown=10001:10001 /workspace/application.jar ./application.jar

ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75.0 -Dfile.encoding=UTF-8" \
    SERVER_PORT=8083 \
    SERVER_SHUTDOWN=graceful \
    SPRING_OUTPUT_ANSI_ENABLED=never

EXPOSE 8083

USER 10001:10001

HEALTHCHECK --interval=10s --timeout=3s --start-period=30s --retries=6 \
    CMD curl --fail --silent --show-error --max-time 2 \
        "http://127.0.0.1:${SERVER_PORT}/actuator/health/readiness" || exit 1

STOPSIGNAL SIGTERM

ENTRYPOINT ["java", "-jar", "/app/application.jar"]
