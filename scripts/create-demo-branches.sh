#!/usr/bin/env bash
set -euo pipefail

root_dir=$(git rev-parse --show-toplevel)
cd "$root_dir"

if [[ -n $(git status --porcelain) ]]; then
  echo "Refusing to create demo history: worktree is not clean." >&2
  exit 1
fi

branches=(
  demo/00-happy-path
  demo/01-transient-retry-success
  demo/02-permanent-error-useless-retry
  demo/03-blocking-retry-partition-lag
  demo/04-non-blocking-retry-ordering-tradeoff
  demo/05-dlt-main-consumer-recovers
  demo/06-dlt-cemetery-business-gap
  demo/07-error-classification
  demo/08-deserialization-before-listener
  demo/09-naive-replay-duplicate-side-effect
  demo/10-replay-loop
  demo/11-safe-replay-inbox-idempotency
  demo/12-dlt-incident-owner-sla
  demo/13-final-reference
)

for branch in "${branches[@]}"; do
  if git show-ref --verify --quiet "refs/heads/$branch"; then
    echo "Branch already exists: $branch" >&2
    exit 1
  fi
done

base=$(git rev-parse main)
git switch --create demo-history "$base"

for stage in $(seq -w 0 13); do
  retry_mode=blocking
  provider_idempotency=true
  provider_required=true
  if [[ "$stage" == "04" ]]; then retry_mode=non-blocking; fi
  if [[ "$stage" == "09" || "$stage" == "10" ]]; then
    provider_idempotency=false
    provider_required=false
  fi

  {
    echo "# This committed file is changed by each demo branch. Override any value from the shell when needed."
    echo "DEMO_STAGE=$((10#$stage))"
    echo "DEMO_RETRY_MODE=$retry_mode"
    echo "DEMO_BLOCKING_RETRIES=2"
    echo "DEMO_PROVIDER_IDEMPOTENCY=$provider_idempotency"
    echo "DLT_PROVIDER_IDEMPOTENCY_REQUIRED=$provider_required"
    echo "DLT_MAX_REPLAY_ATTEMPTS=3"
  } > demo-stage.env
  cp "docs/branches/$stage.md" docs/BRANCH.md
  git add demo-stage.env docs/BRANCH.md
  git commit -m "demo($stage): activate $(basename "${branches[$((10#$stage))]}")"
  git branch "${branches[$((10#$stage))]}"
  git tag "talk-step-$stage"
done

final=$(git rev-parse HEAD)
git switch main
git merge --ff-only "$final"
git branch --delete demo-history

echo "Created 14 linear demo branches and tags; main now matches demo/13-final-reference."
