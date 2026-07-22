#!/usr/bin/env python3
"""Non-destructive regression checks for maintainer and verification tooling."""

from __future__ import annotations

import importlib.util
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def read(root: Path, relative_path: str) -> str:
    return (root / relative_path).read_text(encoding="utf-8")


def check_matrix_target_pinning(root: Path) -> None:
    source = read(root, "scripts/verify-all-branches.sh")
    required_fragments = (
        'readonly MATRIX_COMPOSE_FILE="$PROJECT_ROOT/docker-compose.yml"',
        "readonly MATRIX_COMPOSE_PROJECT='dlt-vicissitudes'",
        'docker --context "$matrix_docker_context" compose',
        '--file "$MATRIX_COMPOSE_FILE"',
        '--project-name "$MATRIX_COMPOSE_PROJECT"',
        'export COMPOSE_FILE="$MATRIX_COMPOSE_FILE"',
        'export COMPOSE_PROJECT_NAME="$MATRIX_COMPOSE_PROJECT"',
        'export DOCKER_CONTEXT="$matrix_docker_context"',
        "unset COMPOSE_PROJECT_DIRECTORY COMPOSE_ENV_FILES DOCKER_HOST",
        "export ORDER_PRODUCER_URL PAYMENT_CONSUMER_URL DLT_OPERATIONS_URL PROVIDER_URL",
        "export GRAFANA_URL MIMIR_URL LOKI_URL TEMPO_URL ALLOY_URL",
        "export K6_OUTPUT",
        "unix://*) ;;",
        "resolved_project=",
        "stages=(0 1 2 3 4 5 6 7 8 9 10 11 12 13 13)",
        "    main",
        'expected_stage="${stages[$index]}"',
    )
    for fragment in required_fragments:
        require(fragment in source, f"all-branch verifier lost target pinning: {fragment}")

    endpoints = (
        "ORDER_PRODUCER_URL='http://localhost:8080'",
        "PAYMENT_CONSUMER_URL='http://localhost:8081'",
        "DLT_OPERATIONS_URL='http://localhost:8082'",
        "PROVIDER_URL='http://localhost:8083'",
        "GRAFANA_URL='http://localhost:3000'",
        "MIMIR_URL='http://localhost:9009'",
        "LOKI_URL='http://localhost:3100'",
        "TEMPO_URL='http://localhost:3200'",
        "ALLOY_URL='http://localhost:12345'",
        "K6_OUTPUT='experimental-prometheus-rw'",
    )
    for endpoint in endpoints:
        require(endpoint in source, f"all-branch verifier lost fixed endpoint: {endpoint}")

    for line in source.splitlines():
        require(
            not ("compose down --volumes" in line and "|| true" in line),
            "destructive Compose cleanup must not suppress failures",
        )

    require(
        "All 14 demo branches and the maintained main head passed" in source,
        "all-branch verifier no longer covers the maintained main head",
    )


def load_dashboard_verifier(root: Path):
    path = root / "scripts/verify-dashboard-contract.py"
    specification = importlib.util.spec_from_file_location("dashboard_contract", path)
    require(specification is not None and specification.loader is not None, "cannot load dashboard verifier")
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


def check_dashboard_variable_order(root: Path) -> None:
    verifier = load_dashboard_verifier(root)
    cases = {
        "$__range_s": "300",
        "${__range_s}": "300",
        "rate(events_total[$__range]) / $__range_s": "rate(events_total[5m]) / 300",
        "rate(events_total[${__range}]) / ${__range_s}": "rate(events_total[5m]) / 300",
    }
    for expression, expected in cases.items():
        actual = verifier.normalized_promql(expression)
        require(actual == expected, f"dashboard variable normalization mismatch: {expression!r} -> {actual!r}")
        require("$" not in actual, f"dashboard variable was only partially replaced: {actual!r}")


def check_ci_shellcheck_contract(root: Path) -> None:
    workflow = read(root, ".github/workflows/verify.yml")
    verifier = read(root, "scripts/verify-project.sh")
    require(
        "sudo apt-get update && sudo apt-get install --yes ripgrep shellcheck" in workflow,
        "CI no longer installs ShellCheck",
    )
    require("REQUIRE_SHELLCHECK=1 make verify" in workflow, "CI no longer requires ShellCheck")
    require('if [[ "${REQUIRE_SHELLCHECK:-0}" == \'1\' ]]' in verifier, "verify-project lost required mode")
    require("ShellCheck is required but is not installed" in verifier, "required ShellCheck mode no longer fails closed")


def git(repository: Path, *arguments: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *arguments],
        cwd=repository,
        check=check,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def check_checked_out_main_refusal(root: Path) -> None:
    generator = root / "scripts/create-demo-branches.sh"
    with tempfile.TemporaryDirectory(prefix="dlt-maintenance-contract-") as temporary_directory:
        repository = Path(temporary_directory)
        (repository / "scripts").mkdir()
        (repository / "docs/branches").mkdir(parents=True)
        shutil.copy2(generator, repository / "scripts/create-demo-branches.sh")
        for stage in range(14):
            (repository / f"docs/branches/{stage:02d}.md").write_text(
                f"# Stage {stage:02d}\n", encoding="utf-8"
            )

        git(repository, "init", "--quiet", "--initial-branch=main")
        git(repository, "config", "user.name", "Maintenance Contract Test")
        git(repository, "config", "user.email", "maintenance-contract@example.invalid")
        git(repository, "add", ".")
        git(repository, "commit", "--quiet", "-m", "fixture")
        head_before = git(repository, "rev-parse", "HEAD").stdout.strip()

        result = subprocess.run(
            [
                "bash",
                "scripts/create-demo-branches.sh",
                "--base",
                "main",
                "--confirm-maintainer-operation",
                "--update-main",
            ],
            cwd=repository,
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        require(result.returncode != 0, "generator updated a branch that was checked out")
        require(
            "Refusing --update-main while main is checked out in any worktree." in result.stderr,
            f"generator failed for an unexpected reason: {result.stderr.strip()}",
        )
        require(git(repository, "rev-parse", "HEAD").stdout.strip() == head_before, "fixture HEAD moved")
        require(not git(repository, "status", "--porcelain").stdout, "generator dirtied the fixture worktree")
        demo_refs = git(repository, "for-each-ref", "--format=%(refname)", "refs/heads/demo").stdout
        require(not demo_refs, "generator published partial demo refs before refusing")


def main() -> int:
    root = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
    checks = (
        check_matrix_target_pinning,
        check_dashboard_variable_order,
        check_ci_shellcheck_contract,
        check_checked_out_main_refusal,
    )
    try:
        for check in checks:
            check(root)
    except (AssertionError, OSError, subprocess.CalledProcessError) as exc:
        print(f"ERROR: maintenance contract check failed: {exc}", file=sys.stderr)
        return 1
    print("Maintenance safety contracts passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
