# Demo branches

Ветки линейны: следующая основана на предыдущей, commit активирует следующий `DEMO_STAGE`, меняет stage-specific
retry/idempotency settings и заменяет `docs/BRANCH.md`. Общий engine — один и тот же протестированный superset;
observable behavior выбирается versioned config, поэтому live switch не требует ручного patching.

| Шаг | Ветка | Новый наблюдаемый режим |
|---:|---|---|
| 00 | `demo/00-happy-path` | baseline success |
| 01 | `demo/01-transient-retry-success` | blocking transient retry |
| 02 | `demo/02-permanent-error-useless-retry` | intentional wrong retry classification |
| 03 | `demo/03-blocking-retry-partition-lag` | partition blockage and lag |
| 04 | `demo/04-non-blocking-retry-ordering-tradeoff` | retry topics, ordering loss |
| 05 | `demo/05-dlt-main-consumer-recovers` | permanent technical failure → immediate DLT |
| 06 | `demo/06-dlt-cemetery-business-gap` | technical health vs business health |
| 07 | `demo/07-error-classification` | category-specific routing |
| 08 | `demo/08-deserialization-before-listener` | ErrorHandlingDeserializer/raw bytes |
| 09 | `demo/09-naive-replay-duplicate-side-effect` | unsafe replay and idempotency off |
| 10 | `demo/10-replay-loop` | replay headers without mature policy; hard safety ceiling |
| 11 | `demo/11-safe-replay-inbox-idempotency` | eligibility, lock, rate limit, inbox/idempotency |
| 12 | `demo/12-dlt-incident-owner-sla` | owner/SLA/backoffice |
| 13 | `demo/13-final-reference` | complete governed recovery architecture |

`main` points at the same tree as stage 13. Tags `talk-step-NN` are immutable rehearsal anchors. Скрипт
`scripts/create-demo-branches.sh` проверяет clean worktree и воспроизводимо создаёт commits/branches/tags.

Stage 09/10 отключают provider idempotency requirement только для демонстрации failure mode; stage 11+
включают его обратно. Stage 04 выбирает `DEMO_RETRY_MODE=non-blocking`; остальные — blocking.
