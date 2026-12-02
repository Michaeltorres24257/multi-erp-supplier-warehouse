#!/usr/bin/env bash
# Pre-commit check (phase 7.3, ADR-031).
# Scans staged additions (git diff --cached) for a Databricks workspace
# host, a SQL warehouse id, or a personal access token. Prints the file
# and the pattern name on stderr and exits non-zero. The matched text is
# never printed and is never passed as a command argument.
#
# The clean filter only rewrites powerbi text files. This check looks at
# every staged addition, so a host or token pasted into any other file is
# still blocked.
#
# The three shapes live in scripts/secret_patterns.py, which the repo
# scan imports too, so the two checks cannot drift. The host pattern is
# the dbc-<8 hex>-<4 hex> shape, not the bare domain. Docs name that
# domain; blocking the words themselves would reject them. A real
# workspace host has this shape. The warehouse placeholder uses angle
# brackets, so it is not a hex id. A token is dapi plus 32 hex digits.
set -euo pipefail

export LC_ALL=C
export GIT_PAGER=cat

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Fixed a/ and b/ prefixes: diff.mnemonicPrefix would label the new side
# with another letter and the path would be lost.
git -c color.ui=false diff --cached --unified=0 --no-color --no-ext-diff \
  --src-prefix=a/ --dst-prefix=b/ \
  | python3 -c "$(cat <<'PY'
import sys

sys.path.insert(0, sys.argv[1])
from secret_patterns import PATTERNS


def header_path(line: str) -> str:
    """Return the new-side path from a +++ header, or empty for /dev/null."""
    path = line[4:]
    if len(path) >= 2 and path[0] == '"' and path[-1] == '"':
        path = path[1:-1]
    if path.startswith("b/"):
        return path[2:]
    return ""


def scan(diff: str) -> int:
    """Return 1 when any added line matches.

    Unified diffs put +++ headers before the hunks. Inside a hunk every
    line that starts with + is new content, even when that content itself
    starts with +. Context and deletions are ignored: a deletion is a
    secret leaving, not one being introduced.
    """
    if diff.endswith("\n"):
        diff = diff[:-1]
    lines = diff.split("\n") if diff else []

    current = ""
    in_hunk = False
    seen: set[tuple[str, str]] = set()
    found = False

    for line in lines:
        if line.startswith("diff --git "):
            in_hunk = False
            current = ""
            continue
        if line.startswith("@@"):
            in_hunk = True
            continue
        if not in_hunk and line.startswith("+++ "):
            current = header_path(line)
            continue
        if not in_hunk or not line.startswith("+"):
            continue
        added = line[1:]
        for name, pattern in PATTERNS:
            if pattern.search(added) is None:
                continue
            file_name = current or "(unknown file)"
            key = (file_name, name)
            if key in seen:
                continue
            seen.add(key)
            print(f"check_no_secrets: {file_name}: {name}", file=sys.stderr)
            found = True
    return 1 if found else 0


text = sys.stdin.buffer.read().decode("utf-8", "surrogateescape")
sys.exit(scan(text))
PY
)" "${script_dir}"
