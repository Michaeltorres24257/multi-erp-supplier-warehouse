"""Databricks secret shapes shared by the two secret checks.

``scripts/check_no_secrets.sh`` (pre-commit, staged additions) and
``scripts/scan_repo_for_secrets.sh`` (every tracked file) both import
``PATTERNS`` from this module. One definition so the two cannot drift.

The host check does not require the domain: the eight-and-four hex id
is already the secret. Docs name that domain; a pattern for the words
themselves would reject those docs. The warehouse placeholder uses
angle brackets, so it is not a hex id. A token is the dapi prefix plus
32 hex digits.
"""

from __future__ import annotations

import re

PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("workspace-host", re.compile(r"dbc-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}")),
    ("warehouse-id", re.compile(r"/sql/1\.0/warehouses/[0-9a-fA-F]+")),
    ("databricks-token", re.compile(r"dapi[0-9a-fA-F]{32}")),
)
