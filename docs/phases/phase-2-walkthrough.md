# Phase 2 Walkthrough: Bronze Ingestion

**Status:** ✅ Built, tested (105 tests, Windows and Linux) and run in Databricks Free Edition.
**Goal of this doc:** after reading it you can explain every file in `lakeview/` and `notebooks/`,
and tell the *stories* of what went wrong and how it was caught.

---

## 1. What it does, in one paragraph
Every source file (SAP CSV, Oracle JSON Lines, the QMS spreadsheet, reference files) is loaded
**unchanged** into its own Delta table in `lakeview.bronze`, with three lineage columns added.
Every load is checked three ways (what the sender said it sent, what arrived, what loaded) and
recorded in `lakeview.dq.load_audit`. A mismatch fails the job, but only after the evidence is written.
Rerunning a day replaces that day's rows instead of duplicating them.

## 2. Results (seed 42)
- **14 bronze tables**, row counts exactly as the sender's control files state.
- Ran **twice** → identical counts (idempotent): 28 audit rows, all PASSED.
- `matnr` is 18 characters in every row (leading zeros survived).
- `oracle_purchase_orders` = **676** rows, including 26 duplicate versions. Removing them is silver's job.
- **Truncation drill:** 10 lines deleted from `EKPO.csv` → `expected 2289 · file 2279 · loaded 2279 · FAILED`.
  The job failed, the audit recorded why, and a rerun recovered.

## 3. The flow
```
01_generate_sources ──► /Volumes/lakeview/landing/files/
                          landing/<source>/extract_date=YYYY-MM-DD/<files> + _control.json
                          landing/reference/<files>

02_bronze_ingest, for each of the 14 entries in SOURCES:
   read_source()          → CSV (all strings) or JSON (explicit schema, FAILFAST)
     sanitize_columns()   → snake_case names, error on collisions
     add_load_metadata()  → _source_file, _extract_date, _ingested_at
   write Delta            → first load: create; later: replaceWhere that date (idempotent)
   loaded_rows            ← read back from the TABLE (proves the write)
   file_rows              ← count_file_records(): plain Python line count
   expected_rows          ← read_control_count(): sender's _control.json
   reconcile()            → PASSED / FAILED
 then: append all results to dq.load_audit → THEN raise if anything FAILED
```

## 4. File by file

### `lakeview/config.py`: the registry
Catalog and schema names plus `SOURCES`: 14 frozen `BronzeSource` entries (table, folder, file,
format, separator, partitioned). Adding a source means adding a row, not new code.
`source_path()` builds the Hive-style path and **raises** if a dated source gets no date,
instead of looking for a folder literally named `extract_date=None`.

### `lakeview/naming.py`: column-name sanitizer
Delta can't store names like `"Qty Inspected "` or `"Part #"`. Steps, **in this order**:
strip → `#`→`num` → lowercase → other characters → `_` → trim `_`.
Order matters: collapse first and `"Part #"` becomes `part`, not `part_num`.
`sanitize_columns()` computes **all** new names first and raises one error listing **every**
collision, before renaming anything.

### `lakeview/schemas.py`: Oracle contracts
Explicit `StructType`s: IDs long, quantity and price double, `LINE_NUM` int, **everything else
string**, including `SEGMENT1` (item numbers look like `LV-98635`) and all timestamps (parsing
dates is silver's job). `LINES` stays a nested array.

### `lakeview/bronze.py`: readers and checks
| Function | Key point |
|---|---|
| `add_load_metadata` | `nullif(regexp_extract(...), '')` **before** `to_date`: Spark 4 / serverless run in ANSI mode, where `to_date('')` raises |
| `read_csv_source` | `inferSchema=False` (all strings); `PERMISSIVE` set explicitly; sanitize **then** metadata |
| `read_jsonl_source` | explicit schema + `FAILFAST`: a corrupt record stops the load |
| `read_source` | picks the reader from `fmt` only, with no table-specific special cases |
| `count_file_records` | plain Python, independent of Spark; counts comma-only rows; never negative |
| `read_control_count` | sender's count from `_control.json`; missing or invalid → error; rejects `true` (in Python `True == 1`) |
| `reconcile` | PASSED only if file == loaded **and** control == file (or no control) |

### `notebooks/`
- `00_setup.sql`: schemas, the Volume, `dq.load_audit`.
- `01_generate_sources`: runs the generator straight into the Volume (ADR-014).
- `02_bronze_ingest`: the loop above. No casting, filtering or dedup: that's silver.

### Tests (105)
| File | Proves |
|---|---|
| `test_config.py` | 14 unique sources; paths correct; **every path exists** in real generated output |
| `test_naming.py` | spec examples; collision error |
| `test_schemas.py` | **contract test**: schema fields == real JSON keys (Spark silently drops or nulls mismatches) |
| `test_bronze.py` | all 14 sources: Spark count == file count == manifest; metadata; **truncation drill as a unit test** |
| `test_spark_env.py` | Spark's Python workers start with the right interpreter |
| `test_generator.py` | + control files, + generator only deletes what it owns, + LF line endings everywhere |

## 5. What went wrong, and how it was caught
Each item is a real problem found during the build.

| # | Problem | How it was caught | Fix |
|---|---|---|---|
| 1 | Folder named `databricks/` would clash with Databricks' own `databricks` Python package | Reviewing the spec before building | Package named `lakeview/` (ADR-013) |
| 2 | `to_date('')` raises in ANSI mode, so reference files would crash | Testing spec claims against real Spark | `nullif` first |
| 3 | Sanitizing after adding metadata would rename `_source_file` | Thinking through step order | Sanitize first |
| 4 | `extract_date=None` silently in a path | Code review | Raise `ValueError` |
| 5 | Empty file counted as −1 rows | Code review | Floor at 0 |
| 6 | Spark workers used Python 3.15, the tests 3.12 | Environment check | Pin `PYSPARK_PYTHON` in `conftest.py` |
| 7 | The test for #6 passed **even with the bug** (no Python worker ever started) | Review: *"does this test fail when the bug is present?"* | Test now runs a Python lambda |
| 8 | Generator deleted its whole output folder: fails on a Volume, would wipe a project with `--out .` | Review before the first Databricks run | Delete only owned outputs |
| 9 | **Reconciliation couldn't catch a truncated file**: it compared two counts of the same file | **Testing the failure drill before relying on it** | Sender control totals (ADR-016) |
| 10 | JSON outputs had Windows line endings; "byte-identical across OS" was only true for CSV | Code review; earlier cross-OS checks compared counts, not bytes | `newline` settings + a test |

Patterns worth naming:
- **Verify claims before building on them** (#2, #9): run the check, don't assume it works.
- **A test must be able to fail** (#7).
- **Ask what exactly was compared** (#9, #10): two counts of the same thing prove nothing about the thing.
- **New environments expose hidden assumptions** (#8).

## 7. Facts worth memorizing
- 14 tables · 105 tests · 3 lineage columns · 3-way reconciliation
- EKPO: 2,289 rows; drill: 2,289 / 2,279 / 2,279 → FAILED
- Oracle POs: 676 rows, 1,736 lines after `explode`, 26 duplicate versions
