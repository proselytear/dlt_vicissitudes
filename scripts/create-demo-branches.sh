#!/usr/bin/env bash

set -Eeuo pipefail

usage() {
    cat <<'EOF'
Maintainer-only demo-history generator.

Usage:
  scripts/create-demo-branches.sh --base <ref> --confirm-maintainer-operation [--update-main]

The command refuses to overwrite any existing demo branch, talk-step tag, or
matching remote-tracking branch. It prepares all commits in a detached temporary
worktree and publishes branches/tags in one git update-ref transaction.
EOF
}

base_ref=''
confirmed=false
update_main=false
while (( $# > 0 )); do
    case "$1" in
        --base)
            (( $# >= 2 )) || { usage >&2; exit 2; }
            base_ref="$2"
            shift 2
            ;;
        --confirm-maintainer-operation)
            confirmed=true
            shift
            ;;
        --update-main)
            update_main=true
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            printf 'Unknown argument: %s\n' "$1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

[[ -n "$base_ref" ]] || { printf 'Explicit --base <ref> is required.\n' >&2; exit 2; }
[[ "$confirmed" == true ]] || {
    printf 'Refusing maintainer operation without --confirm-maintainer-operation.\n' >&2
    exit 2
}

root_dir="$(git rev-parse --show-toplevel)"
cd "$root_dir"

if [[ -n "$(git status --porcelain)" ]]; then
    printf 'Refusing to create demo history: worktree is not clean.\n' >&2
    exit 1
fi

base_commit="$(git rev-parse --verify "${base_ref}^{commit}")" || {
    printf 'Base ref is not a commit: %s\n' "$base_ref" >&2
    exit 1
}
git config user.name >/dev/null || { printf 'git user.name is required.\n' >&2; exit 1; }
git config user.email >/dev/null || { printf 'git user.email is required.\n' >&2; exit 1; }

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

for stage in $(seq -w 0 13); do
    git cat-file -e "$base_commit:docs/branches/$stage.md" || {
        printf 'Base %s lacks docs/branches/%s.md\n' "$base_ref" "$stage" >&2
        exit 1
    }
done

for index in "${!branches[@]}"; do
    branch="${branches[$index]}"
    stage="$(printf '%02d' "$index")"
    if git show-ref --verify --quiet "refs/heads/$branch"; then
        printf 'Branch already exists: %s\n' "$branch" >&2
        exit 1
    fi
    if git show-ref --verify --quiet "refs/tags/talk-step-$stage"; then
        printf 'Tag already exists: talk-step-%s\n' "$stage" >&2
        exit 1
    fi
    remote_ref="$(git for-each-ref --format='%(refname)' "refs/remotes/*/$branch")"
    if [[ -n "$remote_ref" ]]; then
        printf 'Remote-tracking branch already exists for %s: %s\n' "$branch" "$remote_ref" >&2
        exit 1
    fi
done

if [[ "$update_main" == true ]]; then
    main_before="$(git rev-parse --verify refs/heads/main)" || {
        printf 'Cannot --update-main because refs/heads/main does not exist.\n' >&2
        exit 1
    }
    [[ "$main_before" == "$base_commit" ]] || {
        printf '%s\n' '--update-main requires --base to resolve to the current main tip.' >&2
        exit 1
    }
    if git worktree list --porcelain | grep -Fxq 'branch refs/heads/main'; then
        printf '%s\n' 'Refusing --update-main while main is checked out in any worktree.' >&2
        exit 1
    fi
fi

temporary_root="$(mktemp -d "${TMPDIR:-/tmp}/dlt-demo-history.XXXXXX")"
worktree="$temporary_root/worktree"
cleanup() {
    trap - EXIT INT TERM
    if [[ -d "$worktree" ]]; then
        git worktree remove --force "$worktree" >/dev/null 2>&1 || true
    fi
    rm -rf -- "$temporary_root"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

git worktree add --detach "$worktree" "$base_commit" >/dev/null
commits=()
for index in "${!branches[@]}"; do
    stage="$(printf '%02d' "$index")"
    retry_mode=blocking
    blocking_retries=2
    provider_idempotency=true
    provider_required=true
    if [[ "$stage" == '03' ]]; then blocking_retries=8; fi
    if [[ "$stage" == '04' ]]; then retry_mode=non-blocking; fi
    if [[ "$stage" == '09' || "$stage" == '10' ]]; then
        provider_idempotency=false
        provider_required=false
    fi

    {
        printf '%s\n' '# Committed branch configuration consumed by Docker Compose.'
        printf 'DEMO_STAGE=%d\n' "$index"
        printf 'DEMO_RETRY_MODE=%s\n' "$retry_mode"
        printf 'DEMO_BLOCKING_RETRIES=%d\n' "$blocking_retries"
        printf 'DEMO_PROVIDER_IDEMPOTENCY=%s\n' "$provider_idempotency"
        printf 'DLT_PROVIDER_IDEMPOTENCY_REQUIRED=%s\n' "$provider_required"
        printf '%s\n' 'DLT_MAX_REPLAY_ATTEMPTS=3'
    } > "$worktree/demo-stage.env"
    cp "$worktree/docs/branches/$stage.md" "$worktree/docs/BRANCH.md"
    git -C "$worktree" add demo-stage.env docs/BRANCH.md
    git -C "$worktree" commit -m "demo($stage): activate $(basename "${branches[$index]}")" >/dev/null
    commits+=("$(git -C "$worktree" rev-parse HEAD)")
done

transaction="$temporary_root/update-ref.transaction"
{
    printf '%s\n' start
    for index in "${!branches[@]}"; do
        stage="$(printf '%02d' "$index")"
        printf 'create refs/heads/%s %s\n' "${branches[$index]}" "${commits[$index]}"
        printf 'create refs/tags/talk-step-%s %s\n' "$stage" "${commits[$index]}"
    done
    if [[ "$update_main" == true ]]; then
        printf 'update refs/heads/main %s %s\n' "${commits[13]}" "$main_before"
    fi
    printf '%s\n' prepare commit
} > "$transaction"

git update-ref --stdin < "$transaction"
printf 'Created 14 linear demo branches and tags atomically from %s.\n' "$base_commit"
if [[ "$update_main" == true ]]; then
    printf 'main was fast-forwarded to demo/13-final-reference.\n'
else
    printf '%s\n' 'main was left unchanged; pass --update-main only when that ref move is intentional.'
fi
