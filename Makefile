SHELL := /usr/bin/env bash
.DEFAULT_GOAL := help

COMPOSE ?= docker compose --file docker-compose.yml --project-name dlt-vicissitudes --project-directory $(CURDIR)
GRADLE ?= ./gradlew
K6_OUTPUT ?= experimental-prometheus-rw

ifneq (,$(wildcard .env))
include .env
export ORDER_PRODUCER_URL PAYMENT_CONSUMER_URL DLT_OPERATIONS_URL PROVIDER_URL
export GRAFANA_URL MIMIR_URL LOKI_URL TEMPO_URL ALLOY_URL STACK_WAIT_TIMEOUT
export K6_OUTPUT SEED_COUNT SEED_SKIP_RESET SMOKE_KEEP_DATA PLANTUML_IMAGE
endif

.PHONY: help build test verify verify-all-branches clean up down restart ps logs app-logs smoke reset seed \
	render-diagrams print-links \
	demo-00 demo-01 demo-02 demo-03 demo-04 demo-05 demo-06 demo-07 demo-08 demo-09 demo-10 demo-11 demo-12 demo-13 \
	k6-happy-path k6-transient-retry k6-permanent-error k6-partition-block k6-nonblocking-retry \
	k6-dlt-recovery k6-dlt-cemetery k6-classification k6-deserialization k6-naive-replay \
	k6-replay-loop k6-safe-replay k6-dlt-sla k6-final

help:
	@echo "DLT Vicissitudes demo lab"
	@echo ""
	@echo "Lifecycle: make build | test | up | down | restart | ps | logs | app-logs"
	@echo "Checks:    make verify | smoke | reset | seed | render-diagrams | print-links"
	@echo "Matrix:    make verify-all-branches VERIFY_ALL_ARGS='--confirm-destroy-demo-volumes'"
	@echo "Demos:     make demo-00 ... demo-13"
	@echo "Load:      make k6-happy-path ... k6-final"

build:
	$(GRADLE) assemble

test:
	$(GRADLE) test

verify:
	./scripts/verify-project.sh

verify-all-branches:
	./scripts/verify-all-branches.sh $(VERIFY_ALL_ARGS)

clean:
	$(GRADLE) clean

up:
	$(COMPOSE) up --build -d
	./scripts/wait-for-stack.sh
	./scripts/print-demo-links.sh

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
	./scripts/print-demo-links.sh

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
	./scripts/run-demo.sh 00

k6-transient-retry:
	./scripts/run-demo.sh 01

k6-permanent-error:
	./scripts/run-demo.sh 02

k6-partition-block:
	./scripts/run-demo.sh 03

k6-nonblocking-retry:
	./scripts/run-demo.sh 04

k6-dlt-recovery:
	./scripts/run-demo.sh 05

k6-dlt-cemetery:
	./scripts/run-demo.sh 06

k6-classification:
	./scripts/run-demo.sh 07

k6-deserialization:
	./scripts/run-demo.sh 08

k6-naive-replay:
	./scripts/run-demo.sh 09

k6-replay-loop:
	./scripts/run-demo.sh 10

k6-safe-replay:
	./scripts/run-demo.sh 11

k6-dlt-sla:
	./scripts/run-demo.sh 12

k6-final:
	./scripts/run-demo.sh 13
