# Engineering conventions

## Context
This is a portfolio data engineering project: a multi-ERP supplier performance
warehouse (SAP + Oracle + quality spreadsheet → Databricks Medallion → Power BI).
Prefer clear, conventional code over clever code: every line should be explainable.

## Before writing code
- Read the relevant spec in `docs/phases/`, plus `docs/source_systems.md` and `docs/architecture.md`.
- Follow decisions in `docs/decisions.md`. If you need to deviate or make a new
  significant choice, add an ADR entry (Context / Decision / Why / Rejected).
- Do not change `generator/` unless the task says so. Its output is a fixed contract.

## Hard rules
- The pipeline must NEVER read `data/_truth/`. Only tests may read it.
- Bronze: no business logic, all CSV columns as strings, add `_source_file`,
  `_extract_date`, `_ingested_at`.
- Every load is idempotent (MERGE or `replaceWhere` overwrite). Never blind-append.
- Never silently drop rows. Rows failing a DQ rule go to a `dq.quarantine_*` table with
  `_dq_rule` and `_dq_reason`, and each rule's count goes to `dq.rule_results`.
- Canonical units EA / LB / FT and currency USD (ADR-009). Conversion factors come from
  reference tables, never hard-coded.
- SAP keys (`MATNR`, `LIFNR`, `EBELN`) are strings. Never cast them to numbers.

## Code style
- Python 3.11+, type hints, small functions with docstrings that explain *why*.
- Use the `logging` module, never `print()`, in pipeline code (notebook display() is fine).
- PySpark: use `pyspark.sql.functions as F`; no pandas in pipeline code; no Python UDFs
  unless unavoidable (explain why in a comment if used).
- Transformation logic lives in the importable `lakeview/` package as pure
  functions `DataFrame -> DataFrame`, so it can be unit-tested with local Spark.
  Notebooks (`notebooks/`) only handle parameters, reading and writing.
- Never create a Python package or folder named `databricks`: it clashes with Databricks'
  own `databricks` namespace package (ADR-013).
- SQL: uppercase keywords, one column per line in SELECTs, CTEs over nested subqueries,
  snake_case names.
- Table names: `<layer>.<source>_<entity>` in bronze/silver (`silver.sap_po_lines`),
  `gold.dim_*` / `gold.fact_*` in gold.

## Testing
- Development runs in WSL (Linux). Activate the venv (`source .venv/bin/activate`).
- Inner loop: `pytest -q -m "not slow"`. Tests marked `slow` build silver or the
  local lakehouse.
- While working on a section, run only that section's test file, e.g.
  `pytest -q tests/test_gold.py`.
- Run the full suite (`pytest -q`) before committing.
- Every transformation function gets a pytest test with a tiny hand-built DataFrame.
- Integration tests compare against `data/_manifest.json` defect counts and `data/_truth/`.
- Report test results honestly, including skips.

## Working practice
- Do not leave scratch, probe or experiment files in the repo. Delete them before finishing, or write them outside the project folder.
- Work one spec section at a time; keep diffs small and focused.

