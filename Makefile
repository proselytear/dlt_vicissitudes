SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

COMPOSE ?= docker compose
GRADLE ?= ./gradlew
K6_OUTPUT ?= experimental-prometheus-rw
K6_RUN = ./scripts/reset-demo.sh && $(COMPOSE) run --rm k6 run -o $(K6_OUTPUT)

.PHONY: help build test clean up down restart ps logs app-logs smoke reset seed \
	render-diagrams print-links \
	demo-00 demo-01 demo-02 demo-03 demo-04 demo-05 demo-06 demo-07 demo-08 demo-09 demo-10 demo-11 demo-12 demo-13 \
	k6-happy-path k6-transient-retry k6-permanent-error k6-partition-block k6-nonblocking-retry \
	k6-dlt-recovery k6-dlt-cemetery k6-classification k6-deserialization k6-naive-replay \
	k6-replay-loop k6-safe-replay k6-dlt-sla k6-final

help:
	@echo "DLT Vicissitudes demo lab"
	@echo ""
	@echo "Lifecycle: make build | test | up | down | restart | ps | logs | app-logs"
	@echo "Checks:    make smoke | reset | seed | render-diagrams | print-links"
	@echo "Demos:     make demo-00 ... demo-13"
	@echo "Load:      make k6-happy-path ... k6-final"

build:
	$(GRADLE) assemble

test:
	$(GRADLE) test

clean:
	$(GRADLE) clean

up:
	$(COMPOSE) up --build -d
	./scripts/wait-for-stack.sh
	./scripts/print-demo-links.sh 13

down:
	$(COMPOSE) down

restart:
	$(MAKE) down
	$(MAKE) up

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs --tail=200 -f

app-logs:
	$(COMPOSE) logs --tail=200 -f order-producer payment-consumer dlt-operations provider-simulator

smoke:
	./scripts/smoke-test.sh

reset:
	./scripts/reset-demo.sh

seed:
	./scripts/seed-demo.sh

render-diagrams:
	./scripts/render-diagrams.sh

print-links:
	./scripts/print-demo-links.sh 13

demo-00:
	./scripts/run-demo.sh 00

demo-01:
	./scripts/run-demo.sh 01

demo-02:
	./scripts/run-demo.sh 02

demo-03:
	./scripts/run-demo.sh 03

demo-04:
	./scripts/run-demo.sh 04

demo-05:
	./scripts/run-demo.sh 05

demo-06:
	./scripts/run-demo.sh 06

demo-07:
	./scripts/run-demo.sh 07

demo-08:
	./scripts/run-demo.sh 08

demo-09:
	./scripts/run-demo.sh 09

demo-10:
	./scripts/run-demo.sh 10

demo-11:
	./scripts/run-demo.sh 11

demo-12:
	./scripts/run-demo.sh 12

demo-13:
	./scripts/run-demo.sh 13

k6-happy-path:
	$(K6_RUN) /scripts/00-happy-path.js

k6-transient-retry:
	$(K6_RUN) /scripts/01-transient-retry-success.js

k6-permanent-error:
	$(K6_RUN) /scripts/02-permanent-error-useless-retry.js

k6-partition-block:
	$(K6_RUN) /scripts/03-poison-pill-blocks-partition.js

k6-nonblocking-retry:
	$(K6_RUN) /scripts/04-non-blocking-retry-ordering.js

k6-dlt-recovery:
	$(K6_RUN) /scripts/05-dlt-main-consumer-recovers.js

k6-dlt-cemetery:
	$(K6_RUN) /scripts/06-dlt-cemetery.js

k6-classification:
	$(K6_RUN) /scripts/07-error-classification.js

k6-deserialization:
	$(K6_RUN) /scripts/08-deserialization-before-listener.js

k6-naive-replay:
	$(K6_RUN) /scripts/09-naive-replay-duplicates.js

k6-replay-loop:
	$(K6_RUN) /scripts/10-replay-loop.js

k6-safe-replay:
	$(K6_RUN) /scripts/11-safe-replay.js

k6-dlt-sla:
	$(K6_RUN) /scripts/12-dlt-sla.js

k6-final:
	$(K6_RUN) /scripts/13-final-reference.js
