#!/usr/bin/env bash
# Repo scan (phase 8.3). Reads every tracked path from git ls-files and
# looks for the same three shapes as the pre-commit check. Those shapes
# are imported from scripts/secret_patterns.py so the two checks cannot
# drift. Prints the file and the pattern name on stderr and exits 1 when
# anything matches. The matched text is never printed and paths are never
# passed as command arguments: a name with a space or a leading dash is
# just a file to open.
set -euo pipefail

export LC_ALL=C
export GIT_PAGER=cat

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$(git rev-parse --show-toplevel)"

# -z keeps a path that contains a space or a newline as one record.
git -c color.ui=false ls-files -z \
  | python3 -c "$(cat <<'PY'
import sys

sys.path.insert(0, sys.argv[1])
from secret_patterns import PATTERNS


def scan(paths: list[str]) -> int:
    """Return 1 when any tracked file matches.

    The matched text stays in the file. The log only gets the path and
    the pattern name, so a CI log cannot become a copy of the secret.
    A tracked file that cannot be read fails closed: skipping it would
    hide whatever the scan could not see.
    """
    found = False
    for path in paths:
        try:
            with open(path, "rb") as handle:
                text = handle.read().decode("utf-8", "surrogateescape")
        except OSError:
            print(f"scan_repo_for_secrets: {path}: unreadable", file=sys.stderr)
            found = True
            continue
        for name, pattern in PATTERNS:
            if pattern.search(text) is None:
                continue
            print(f"scan_repo_for_secrets: {path}: {name}", file=sys.stderr)
            found = True
    return 1 if found else 0


raw = sys.stdin.buffer.read()
paths = [item.decode("utf-8", "surrogateescape") for item in raw.split(b"\0") if item]
sys.exit(scan(paths))
PY
)" "${script_dir}"
