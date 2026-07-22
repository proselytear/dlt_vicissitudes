#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/demo-common.sh
source "$SCRIPT_DIR/lib/demo-common.sh"

require_command bash
require_command docker
require_command git
require_command python3
require_command rg
docker compose version >/dev/null 2>&1 || die 'Docker Compose v2 is required'

log 'Checking maintenance safety contracts'
python3 "$SCRIPT_DIR/verify-maintenance-contracts.py" "$PROJECT_ROOT"

log 'Running a fresh Gradle test suite'
"$PROJECT_ROOT/gradlew" --no-daemon clean test --rerun-tasks --warning-mode all

log 'Checking JUnit reports for skipped or failed tests'
python3 - "$PROJECT_ROOT" <<'PY'
import glob
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

root = Path(sys.argv[1])
reports = glob.glob(str(root / '**/build/test-results/test/TEST-*.xml'), recursive=True)
if not reports:
    raise SystemExit('ERROR: Gradle produced no JUnit XML reports')
totals = {'tests': 0, 'skipped': 0, 'failures': 0, 'errors': 0}
for report in reports:
    suite = ET.parse(report).getroot()
    for name in totals:
        totals[name] += int(suite.attrib.get(name, 0))
if totals['tests'] == 0:
    raise SystemExit('ERROR: Gradle reported zero tests')
if totals['skipped'] or totals['failures'] or totals['errors']:
    raise SystemExit(f'ERROR: unacceptable JUnit totals: {totals}')
print(f"Verified {totals['tests']} tests: zero skipped, failed, or errored")
PY

log 'Checking Bash syntax'
shell_files=()
while IFS= read -r file; do
    shell_files+=("$PROJECT_ROOT/$file")
done < <(cd "$PROJECT_ROOT" && rg --files scripts | sort | awk '/\.sh$/')
(( ${#shell_files[@]} > 0 )) || die 'No shell scripts found'
for file in "${shell_files[@]}"; do
    bash -n "$file"
done
if command -v shellcheck >/dev/null 2>&1; then
    log 'Running ShellCheck'
    shellcheck -x "${shell_files[@]}"
else
    if [[ "${REQUIRE_SHELLCHECK:-0}" == '1' ]]; then
        die 'ShellCheck is required but is not installed'
    fi
    log 'ShellCheck is not installed; optional local lint skipped'
fi

log 'Validating Docker Compose configuration'
compose config --quiet
compose_json="$(compose config --format json)"
python3 - "$compose_json" <<'PY'
import json
import sys

config = json.loads(sys.argv[1])
if config.get('name') != 'dlt-vicissitudes':
    raise SystemExit(f"ERROR: unexpected Compose project name: {config.get('name')!r}")
for service, definition in config.get('services', {}).items():
    for port in definition.get('ports', []):
        if port.get('host_ip') not in {'127.0.0.1', '::1'}:
            raise SystemExit(
                f"ERROR: {service} publishes port {port.get('published')} beyond loopback: {port.get('host_ip')!r}"
            )
print('Verified Compose project identity and loopback-only published ports')
PY

log 'Validating all Grafana dashboard contracts'
python3 "$SCRIPT_DIR/verify-dashboard-contract.py" "$PROJECT_ROOT/infrastructure/grafana/dashboards"

log 'Inspecting every k6 scenario'
k6_files=()
while IFS= read -r file; do
    k6_files+=("$file")
done < <(cd "$PROJECT_ROOT" && rg --files load/k6 | rg '^load/k6/[^/]+[.]js$' | sort)
(( ${#k6_files[@]} == 14 )) || die "Expected 14 top-level k6 scenarios, found ${#k6_files[@]}"
for file in "${k6_files[@]}"; do
    compose run --rm --no-deps k6 inspect "/scripts/$(basename "$file")" >/dev/null
done

log 'Checking local Markdown links'
python3 "$SCRIPT_DIR/verify-markdown-links.py" "$PROJECT_ROOT"

log 'Project verification passed'
