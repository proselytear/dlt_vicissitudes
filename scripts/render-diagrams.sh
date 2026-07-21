#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/lib/demo-common.sh
source "$SCRIPT_DIR/lib/demo-common.sh"

diagram_root="$PROJECT_ROOT/docs/diagrams"
[[ -d "$diagram_root" ]] || die "Diagram directory does not exist: $diagram_root"

diagrams=()
while IFS= read -r path; do
    diagrams+=("$path")
done < <(find "$diagram_root" -type f -name '*.puml' -print | sort)

(( ${#diagrams[@]} > 0 )) || die "No PlantUML sources found under $diagram_root"
mkdir -p "$diagram_root/rendered"

relative_diagrams=()
for diagram in "${diagrams[@]}"; do
    relative_diagrams+=("${diagram#"$diagram_root"/}")
done

if command -v plantuml >/dev/null 2>&1; then
    log "Rendering ${#diagrams[@]} diagram(s) with local PlantUML"
    (
        cd "$diagram_root"
        plantuml -charset UTF-8 -tpng -o rendered "${relative_diagrams[@]}"
        plantuml -charset UTF-8 -tsvg -o rendered "${relative_diagrams[@]}"
    )
else
    require_command docker
    image="${PLANTUML_IMAGE:-plantuml/plantuml:1.2025.4}"
    log "Rendering ${#diagrams[@]} diagram(s) with $image"
    docker run --rm -v "$diagram_root:/workspace" -w /workspace "$image" \
        -charset UTF-8 -tpng -o rendered "${relative_diagrams[@]}"
    docker run --rm -v "$diagram_root:/workspace" -w /workspace "$image" \
        -charset UTF-8 -tsvg -o rendered "${relative_diagrams[@]}"
fi

png_count="$(find "$diagram_root/rendered" -type f -name '*.png' -print | wc -l | tr -d ' ')"
svg_count="$(find "$diagram_root/rendered" -type f -name '*.svg' -print | wc -l | tr -d ' ')"
assert_number_at_least "$png_count" "${#diagrams[@]}" 'rendered PNG diagram count'
assert_number_at_least "$svg_count" "${#diagrams[@]}" 'rendered SVG diagram count'
log "Rendered $png_count PNG and $svg_count SVG diagram(s) under $diagram_root/rendered"
