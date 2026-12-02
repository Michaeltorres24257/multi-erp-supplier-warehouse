# Phase 2 Spec: Bronze Ingestion

**Status:** 📋 Ready to build
**Branch:** `phase-2-bronze`
**Read first:** `docs/conventions.md`, `docs/architecture.md`, `docs/source_systems.md`, `docs/decisions.md` (ADR-013 to ADR-015)
**Proves (job posting):** ETL/ELT, Databricks, integration development, data quality / reconciliation

---

## 1. Goal
Load every source file **exactly as received** into a Delta table, plus load metadata,
and prove that nothing was lost. Bronze is the *receipt* for what each source sent.
If later logic is wrong, we rebuild from bronze without asking the source to resend.

## 2. Target layout
```
lakeview/                    # importable Python package (pure, unit-tested logic)
  __init__.py
  config.py                  # catalog/schema/volume names + source registry
  naming.py                  # column-name sanitizer
  schemas.py                 # explicit JSON schemas for Oracle files
  bronze.py                  # readers, metadata, file-count, reconciliation
notebooks/                   # Databricks notebooks: parameters, reads, writes ONLY
  00_setup.sql
  01_generate_sources.py
  02_bronze_ingest.py
tests/
  conftest.py                # shared local SparkSession fixture
  test_naming.py
  test_bronze.py
requirements-dev.txt         # add pyspark
```

## 3. Platform facts (verified)
- Databricks Free Edition; `CREATE CATALOG lakeview` **succeeded** (Phase 0).
- Local tests: PySpark **4.0.x**, Python 3.12, Java 17. Checked locally:
  CSV read with `inferSchema=false` keeps `MATNR` 18 chars; `_metadata.file_path` works;
  explicit-schema JSON read gives **676** PO rows / **1,736** exploded lines.
- Reading a glob like `extract_date=*/MARA.csv` does **not** add an `extract_date` column,
  so parse it from the file path (Section 4.4).
- **Spark 4 and Databricks serverless run in ANSI mode:** `to_date('')` *raises an error*
  instead of returning NULL. Reference files have no date folder, so the regex returns `''`.
  Wrap it: `F.to_date(F.nullif(F.regexp_extract(...), F.lit("")))`. Verified: reference → NULL,
  SAP → `2026-11-20`.
- `FAILFAST` JSON reads raise even on a plain `.count()` (verified), so the corrupted-file test can use `count()`.
- A plain Python line count of each landing file equals the manifest for all 14 files (verified).

---

## 4. Build sections (one at a time, in order)

### 4.1 Local Spark test setup
- `requirements-dev.txt`: add `pyspark>=4.0,<4.1`.
- `tests/conftest.py`: a **session-scoped** fixture `spark` that builds
  `SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")`
  with log level `ERROR`, and stops it at the end.
- A **session-scoped** fixture `landing` that runs
  `generator.__main__.generate(GeneratorConfig(), tmp_dir)` once and returns `tmp_dir / "landing"`,
  plus a `manifest` fixture that loads `_manifest.json`.

**Done when:** `pytest -q` still shows the 12 generator tests passing.

### 4.2 `lakeview/config.py`
- Constants: `CATALOG = "lakeview"`; schemas `landing`, `bronze`, `silver`, `gold`, `dq`;
  `VOLUME_ROOT = "/Volumes/lakeview/landing/files"`; `LANDING_DIR = f"{VOLUME_ROOT}/landing"`.
- A frozen dataclass `BronzeSource` with: `table` (e.g. `"sap_mara"`), `folder`
  (e.g. `"erp_a_sap"` or `"reference"`), `file_name`, `fmt` (`"csv"` | `"jsonl"`),
  `sep` (default `","`), `partitioned` (bool: `False` for reference files).
- `SOURCES: list[BronzeSource]`, one entry per row of the table in Section 5.
- Helper `source_path(root: str, src: BronzeSource, extract_date: str | None) -> str` that builds
  `{root}/{folder}/extract_date={date}/{file}` for partitioned sources and `{root}/reference/{file}` otherwise.

### 4.3 `lakeview/naming.py`: column-name sanitizer
`sanitize_column_name(name: str) -> str`:
1. strip surrounding whitespace, 2. replace `#` with `num`, 3. lowercase,
4. replace every run of non-alphanumeric characters with `_`, 5. strip leading/trailing `_`.

`sanitize_columns(df) -> DataFrame` renames all columns and **raises `ValueError`** if two
columns would end up with the same name (never silently overwrite a column).

| Input | Output |
|---|---|
| `"Qty Inspected "` | `qty_inspected` |
| `"Part #"` | `part_num` |
| `"Inspection ID"` | `inspection_id` |
| `"MATNR"` | `matnr` |
| `"PO_HEADER_ID"` | `po_header_id` |

Apply to **every** bronze table (CSV and JSON top-level columns), so all names are lowercase snake_case.
Nested fields inside Oracle `LINES` are left as-is in bronze (silver handles them).

`tests/test_naming.py`: every row above, plus the duplicate-name error.

### 4.4 `lakeview/bronze.py`: readers and metadata
```python
def add_load_metadata(df: DataFrame) -> DataFrame
```
Adds:
- `_source_file`: `F.col("_metadata.file_path")`
- `_extract_date`: DATE parsed with regex `extract_date=(\d{4}-\d{2}-\d{2})` from `_source_file`;
  NULL for reference files (no date folder). **Must** use `nullif(..., '')` before `to_date`
  (ANSI mode, see Section 3).
- `_ingested_at`: `F.current_timestamp()`

```python
def read_csv_source(spark, path: str, sep: str) -> DataFrame
```
`header=True`, `inferSchema=False` (**all strings**), `sep`, `mode="PERMISSIVE"`; then
`sanitize_columns`, then `add_load_metadata`.

**Order matters:** sanitize *before* adding metadata. The sanitizer strips leading underscores,
so running it afterwards would rename `_source_file` to `source_file`. (Verified: `_metadata`
is still readable after the renames.)

```python
def read_jsonl_source(spark, path: str, schema: StructType) -> DataFrame
```
`spark.read.schema(schema).option("mode", "FAILFAST").json(path)`; then sanitize, then metadata.
FAILFAST: a malformed record must **stop** the load, not become a silent null row.

```python
def count_file_records(path: str, has_header: bool) -> int
```
Plain Python (no Spark): count non-empty lines, minus 1 if `has_header`. This is the
independent "what the source sent" number. (On Databricks, `/Volumes/...` paths open with `open()`.)
⚠️ Do **not** skip lines that are only commas: the QMS file has 3 blank spreadsheet rows
(`,,,,,,,,,,,`). They are real records in the file and must be counted and loaded.

```python
def reconcile(table: str, extract_date: str | None, file_rows: int, loaded_rows: int) -> dict
```
Returns `{"table_name", "extract_date", "file_rows", "loaded_rows", "status", "checked_at"}`
where `status` is `"PASSED"` if equal, else `"FAILED"`. Pure function, no side effects.

### 4.5 `lakeview/schemas.py`: explicit Oracle schemas
One `StructType` per Oracle file, matching `docs/source_systems.md`:
- IDs (`*_ID`, `ORG_ID`, `ORGANIZATION_ID`) → `LongType`; `QUANTITY`, `UNIT_PRICE` → `DoubleType`;
  `LINE_NUM` → `IntegerType`; **everything else (including all dates/timestamps) → `StringType`**.
- `purchase_orders.LINES` → `ArrayType(StructType([...line fields...]))`. Keep it nested.

Rule: bronze keeps JSON's own types (a JSON number is a number) but **does not parse dates**.
Date parsing is business logic and belongs in silver.

### 4.6 `tests/test_bronze.py`
Using the `spark`, `landing` and `manifest` fixtures:
- For **every** entry in `SOURCES`: read it, and assert `df.count()` == the manifest's row count
  for that file **and** == `count_file_records(...)`.
- `sap_mara.matnr`: every value has length 18.
- `qms_inspections` columns == `["inspection_id", "insp_date", "supplier", "po_number", "part_num",
  "plant", "qty_inspected", "qty_rejected", "result", "defect_code", "inspector", "notes",
  "_source_file", "_extract_date", "_ingested_at"]`.
- `oracle_purchase_orders`: 676 rows, `lines` is an array column, `explode` gives 1,736 rows.
- `_extract_date` == `2026-11-20` for date-partitioned sources and NULL for reference sources.
- A JSONL file with one corrupted line → `read_jsonl_source(...).count()` **raises**.
- `reconcile(...)` returns PASSED/FAILED correctly.

### 4.7 `notebooks/00_setup.sql`
```sql
CREATE SCHEMA IF NOT EXISTS lakeview.landing;
CREATE SCHEMA IF NOT EXISTS lakeview.bronze;
CREATE SCHEMA IF NOT EXISTS lakeview.silver;
CREATE SCHEMA IF NOT EXISTS lakeview.gold;
CREATE SCHEMA IF NOT EXISTS lakeview.dq;
CREATE VOLUME IF NOT EXISTS lakeview.landing.files;
CREATE TABLE IF NOT EXISTS lakeview.dq.load_audit (
    table_name   STRING,
    extract_date DATE,
    file_rows    BIGINT,
    loaded_rows  BIGINT,
    status       STRING,
    checked_at   TIMESTAMP
);
```

### 4.8 `notebooks/01_generate_sources.py`
Databricks notebook (source format, first line `# Databricks notebook source`):
- Widget `seed` (default `42`).
- Put the repo root on `sys.path` (the notebook runs from `<repo>/notebooks`, so the root is
  `os.path.abspath("..")`). Verify the path in Databricks and adjust if needed.
- `generate(replace(GeneratorConfig(), seed=int(seed)), Path(VOLUME_ROOT))`.
- Display the manifest summary.

**Fallback** if writing to the Volume from Python fails: run the generator locally and upload
`data/landing/` through **Catalog → lakeview → landing → files → Upload**, keeping the folder structure.
Record which path you used in ADR-014.

### 4.9 `notebooks/02_bronze_ingest.py`
- Widget `extract_date` (default `2026-11-20`).
- Use `logging`, not `print`.
- For each `BronzeSource` in `SOURCES`:
  1. Read with the matching reader.
  2. Write to `lakeview.bronze.<table>` as Delta:
     - **partitioned sources:** if the table doesn't exist, `saveAsTable`; otherwise
       `.mode("overwrite").option("replaceWhere", f"_extract_date = '{extract_date}'")`.
     - **reference sources:** full `.mode("overwrite")`.
  3. Reconcile: `loaded_rows` = rows in the table for that date (all rows for reference tables) vs
     `count_file_records(...)`. Append the result to `lakeview.dq.load_audit`.
- **After the loop**, if any result is FAILED, raise an exception listing the tables.
  (Write all audit rows *first*, so a failure is recorded, then fail the job.)

### 4.10 Source control totals (added after the first Databricks run, see ADR-016)

**Why this section exists.** The 4.4 reconciliation compares *two counts of the same file*
(Python line count vs. Spark load). That catches Spark misreading a file, but **not a file that
arrived truncated**: delete the last 10 lines of `EKPO.csv` and both counts say 2,279, so the
check PASSES. (Verified locally before writing this section.) Real senders solve this with a
**control file**: a small separate file stating how many records the extract should contain.

Three numbers per table, three different failures:

| Comparison | Catches |
|---|---|
| `expected_rows` (control file) vs `file_rows` (Python count) | truncated / partial transfer |
| `file_rows` vs `loaded_rows` (rows in the Delta table) | parsing or loading problems |

Build it in three prompts:

#### 4.10a Generator writes a control file per extract folder
*(The one other place `generator/` may change in Phase 2.)*
- In `generator/__main__.py`, after the renderers run, write `_control.json` into each
  date-partitioned source folder (`erp_a_sap`, `erp_b_oracle`, `qms`):
  ```json
  {"source": "erp_a_sap", "extract_date": "2026-11-20",
   "record_counts": {"LFA1.csv": 44, "T023T.csv": 8, ...}}
  ```
  Counts are **data records** (no header), taken from the renderer's own `files` counts.
  Use `json.dumps(..., indent=2, sort_keys=True)` so output stays byte-identical per seed.
- **No** control file for `reference/`: reference files are steward-maintained, not extracts.
- Tests in `tests/test_generator.py`: each of the three folders has `_control.json`; its
  `record_counts` equal the manifest's `files` for that source; `reference/` has none;
  determinism test still passes.

#### 4.10b `lakeview/bronze.py`: read control counts, three-way reconcile
```python
def read_control_count(root: str, src: BronzeSource, extract_date: str | None) -> int | None
```
- Returns `None` for non-partitioned (reference) sources.
- For partitioned sources, reads `{root}/{folder}/extract_date={date}/_control.json` with plain
  Python and returns `record_counts[src.file_name]`.
- **Raises `ValueError`** if the control file is missing or doesn't list the file. A missing
  control file means the extract can't be verified, so fail loudly, don't skip.

Change `reconcile` to:
```python
def reconcile(table, extract_date, expected_rows: int | None, file_rows, loaded_rows) -> LoadAuditRow
```
- `PASSED` only if `file_rows == loaded_rows` **and** (`expected_rows is None` or
  `expected_rows == file_rows`). Otherwise `FAILED`.
- Add `expected_rows: int | None` to `LoadAuditRow`.
- Update existing `reconcile` tests for the new signature.

Tests in `tests/test_bronze.py`:
- `read_control_count` equals the manifest count for every partitioned source; `None` for reference.
- Missing `_control.json` → `ValueError`.
- **The truncation drill as a unit test:** copy the EKPO file and its `_control.json` to a temp
  folder, delete the last 10 data lines, then show `file_rows == loaded_rows` (2,279 each) **but**
  `reconcile(...)` returns `FAILED` because `expected_rows` is 2,289.

#### 4.10c Notebook and audit table
- `notebooks/00_setup.sql`: add `expected_rows BIGINT` as the **last** column of `dq.load_audit`.
- `notebooks/02_bronze_ingest.py`: compute `expected_rows = read_control_count(LANDING_DIR, src, extract_date)`,
  pass it to `reconcile`, and add `expected_rows` (LongType) as the **last** field of the audit schema.
- **One-time migration** for the table that already exists in your workspace (Section 6, step 6).

---

## 5. Bronze tables and expected row counts (seed 42)

| Table (`lakeview.bronze.*`) | Source file | Format / sep | Rows |
|---|---|---|---|
| `sap_lfa1` | `erp_a_sap/…/LFA1.csv` | csv `;` | 44 |
| `sap_t023t` | `T023T.csv` | csv `;` | 8 |
| `sap_mara` | `MARA.csv` | csv `;` | 290 |
| `sap_ekko` | `EKKO.csv` | csv `;` | 900 |
| `sap_ekpo` | `EKPO.csv` | csv `;` | 2,289 |
| `sap_mseg` | `MSEG.csv` | csv `;` | 2,459 |
| `oracle_ap_suppliers` | `erp_b_oracle/…/ap_suppliers.jsonl` | jsonl | 38 |
| `oracle_items` | `mtl_system_items.jsonl` | jsonl | 219 |
| `oracle_purchase_orders` | `purchase_orders.jsonl` | jsonl | 676 |
| `oracle_rcv_transactions` | `rcv_transactions.jsonl` | jsonl | 1,702 |
| `qms_inspections` | `qms/…/supplier_inspections.csv` | csv `,` | 1,908 |
| `ref_uom_conversions` | `reference/uom_conversions.csv` | csv `,` | 9 |
| `ref_fx_rates` | `reference/fx_rates.csv` | csv `,` | 63 |
| `ref_supplier_xref_overrides` | `reference/supplier_xref_overrides.csv` | csv `,` | 3 |

These are **bronze** counts: duplicates and defects are still in. Removing them is silver's job.

---

## 6. Databricks setup steps (you, in the browser)
1. **Link GitHub:** Databricks → your profile → **Settings → Linked accounts → Git integration**:
   GitHub, with a personal access token that can read `multi-erp-dw` (needed because the repo is private).
2. **Create a Git folder:** Workspace → **Create → Git folder** → paste the repo URL → branch `phase-2-bronze`.
3. Run `notebooks/00_setup.sql` in the SQL editor.
4. Open `notebooks/01_generate_sources.py`, attach **serverless** compute, run all.
5. Open `notebooks/02_bronze_ingest.py`, run all. Then **run it a second time.**
6. **After 4.10 (one time only):** your `dq.load_audit` table was created before `expected_rows`
   existed, so add the column in the SQL editor:
   ```sql
   ALTER TABLE lakeview.dq.load_audit ADD COLUMNS (expected_rows BIGINT);
   ```
   Old audit rows get NULL for it, which is honest: those runs didn't check control totals.
   (`00_setup.sql` creates the column for anyone setting up from scratch.)
7. Pull the branch in the Git folder, rerun `01_generate_sources` (to create the control files),
   then rerun `02_bronze_ingest`.

---

## 7. Acceptance criteria
- [ ] `pytest -q` passes locally (generator + naming + bronze tests).
- [ ] All 14 bronze tables exist with the row counts in Section 5.
- [ ] Running `02_bronze_ingest` **twice** leaves every count unchanged (idempotent).
- [ ] `SELECT DISTINCT length(matnr) FROM lakeview.bronze.sap_mara` returns only `18`.
- [ ] `lakeview.dq.load_audit` has 14 `PASSED` rows per run.
- [ ] **Truncation drill (requires 4.10):** delete the last 10 lines of `EKPO.csv` in the Volume,
      rerun `02_bronze_ingest`: the job **fails**, and the audit shows `sap_ekpo` FAILED with
      `expected_rows = 2289`, `file_rows = 2279`, `loaded_rows = 2279`. Restore (rerun
      `01_generate_sources`), rerun ingest: all PASSED.
      *(The original version of this check, without control totals, would have PASSED a truncated
      file. That's why 4.10 exists.)*
- [ ] PR opened with a description: what was built, test results, screenshots of the audit table.

---

## 8. Why these rules
- **All strings in CSV:** bronze must never lose information. Casting `"000000000000100011"` to a
  number silently destroys the key.
- **Explicit JSON schema + FAILFAST:** schema inference guesses (a field that's always null gets
  the wrong type) and PERMISSIVE mode turns bad records into null rows. An explicit schema is a
  contract with the source, and a broken contract should stop the load.
- **`replaceWhere` overwrite:** makes the load **idempotent**. Rerunning a day after a failure
  replaces that day's rows instead of duplicating them. This is the most important property of a
  production pipeline.
- **Independent row count:** the file is counted with plain Python, separately from Spark, so a
  Spark parsing problem can't hide itself.
- **Control totals (4.10):** a count can only be checked against an *independent* source of truth.
  Counting the same file twice can't detect that the file itself is short; the sender's control file can.
- **Audit first, then fail:** a failed run still leaves evidence of *what* failed, which is the
  starting point for root cause analysis.
- **Logic in a package, notebooks thin:** logic in `lakeview/` is unit-tested on a laptop;
  notebooks only wire parameters to reads and writes.
