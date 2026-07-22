#!/usr/bin/env python3
"""Fail when a relative file link in repository Markdown points nowhere."""

from __future__ import annotations

import re
import sys
import urllib.parse
from pathlib import Path


INLINE_LINK = re.compile(r"!?\[[^\]]*]\(([^)]+)\)")
REFERENCE_LINK = re.compile(r"^\s*\[[^\]]+]:\s*(\S+)", re.MULTILINE)


def link_target(raw: str) -> str:
    raw = raw.strip()
    if raw.startswith("<") and ">" in raw:
        return raw[1 : raw.index(">")]
    return raw.split(maxsplit=1)[0]


def main() -> int:
    root = Path(sys.argv[1] if len(sys.argv) > 1 else ".").resolve()
    errors: list[str] = []
    excluded = {".git", ".gradle", "build", "node_modules"}
    files = sorted(path for path in root.rglob("*.md") if not excluded.intersection(path.parts))
    for path in files:
        text = path.read_text(encoding="utf-8")
        candidates = [match.group(1) for match in INLINE_LINK.finditer(text)]
        candidates.extend(match.group(1) for match in REFERENCE_LINK.finditer(text))
        for raw in candidates:
            target = urllib.parse.unquote(link_target(raw))
            parsed = urllib.parse.urlsplit(target)
            if parsed.scheme or target.startswith(("#", "/", "mailto:")):
                continue
            relative = parsed.path
            if not relative:
                continue
            resolved = (path.parent / relative).resolve()
            try:
                resolved.relative_to(root)
            except ValueError:
                errors.append(f"{path.relative_to(root)}: link escapes repository: {target}")
                continue
            if not resolved.exists():
                errors.append(f"{path.relative_to(root)}: missing local link target: {target}")
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 1
    print(f"Validated local links in {len(files)} Markdown files")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
