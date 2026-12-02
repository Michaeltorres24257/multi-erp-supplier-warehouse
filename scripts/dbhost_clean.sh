#!/usr/bin/env bash
# Git clean filter for Power BI project files (phase 7.3, ADR-031).
# Reads the working-tree file on stdin and writes the form to commit on
# stdout. A workspace host (dbc-, eight hex digits, a dash, four hex
# digits, .cloud.databricks.com) becomes <workspace-host>. A SQL warehouse
# path (/sql/1.0/warehouses/ plus a hex id) becomes
# /sql/1.0/warehouses/<warehouse-id>. Every other byte is copied unchanged,
# including a missing final newline: a line-oriented tool such as sed would
# add one the file did not have. The same shapes are rejected by
# scripts/check_no_secrets.sh. A second pass is a no-op, which Git requires
# of a clean filter.
set -euo pipefail

python3 -c "$(cat <<'PY'
import re
import sys

data = sys.stdin.buffer.read()
data = re.sub(
    rb"dbc-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}\.cloud\.databricks\.com",
    b"<workspace-host>",
    data,
)
# One or more hex digits: a warehouse id is hex, and the placeholder uses
# angle brackets, so a file that is already clean does not match again.
data = re.sub(
    rb"/sql/1\.0/warehouses/[0-9a-fA-F]+",
    b"/sql/1.0/warehouses/<warehouse-id>",
    data,
)
sys.stdout.buffer.write(data)
PY
)"
