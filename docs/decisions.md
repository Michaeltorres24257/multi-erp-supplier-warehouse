# Decision Log

Every meaningful design choice, why it was made, and what was rejected.

Format: lightweight Architecture Decision Records (ADRs). New decisions are added
at the bottom; old ones are never deleted, only marked *Superseded*.

---

## ADR-001: Model the project on a multi-ERP manufacturer

**Context.** The target role centers on "data warehouse and application integration
development that involves multiple disparate ERP and business systems."

**Decision.** A fictional aerospace parts maker, *Lakeview Aerospace Components*,
runs **SAP ECC** at its original East plant and **Oracle E-Business Suite** at a West
plant it acquired. A Quality team tracks receiving inspections in a **spreadsheet**.
The warehouse answers procurement questions: *Are suppliers delivering on time?
Is quality acceptable? What's past due?*

**Why.** Two ERPs that disagree on IDs, units, names and formats is the hardest,
most common real problem in this kind of role. Acquisitions are the usual reason
companies end up with two ERPs, so the story is believable. Supplier delivery
and quality are metrics any manufacturing manager understands immediately.

**Rejected.** A generic retail/sales dataset: it's what everyone builds, and it
doesn't show cross-ERP integration.

---

## ADR-002: Generate synthetic data instead of using a public dataset

**Decision.** Write a Python generator that simulates 18 months of purchasing,
then renders it as realistic SAP, Oracle and spreadsheet extracts.

**Why.**
- No public dataset has *the same business* stored in two different ERP formats.
- I can't use real employer data (PHI/confidential). Synthetic data has zero risk.
- **I control the defects**, so I know exactly what the pipeline should catch.
  That makes real testing possible (see ADR-005).
- I can plant a business story (suppliers whose delivery degrades) and prove the
  dashboard surfaces it.

**Rejected.** Kaggle supply-chain datasets (single clean table, no integration
problem); real-looking data from my job (confidentiality).

---

## ADR-003: Simulate the "truth" once, then render each system from it

**Decision.** The generator has layers:
`world.py` (suppliers, parts, who sells what) → `simulate.py` (POs, deliveries,
inspections) → renderers (`erp_a_sap.py`, `erp_b_oracle.py`, `qms.py`).

**Why.** Both ERPs describe *one* real world. If each renderer invented its own
data, the cross-ERP numbers wouldn't reconcile and the integration problem would be
fake. With one truth, the same supplier really does appear in both ERPs under
different IDs and names, and the same part really does have an SAP material number
and an Oracle item number.

---

## ADR-004: Reproduce real ERP quirks deliberately

**Decision.** Each source has the quirks of the real system. Full list in
[`source_systems.md`](source_systems.md). Highlights:

| Quirk | Real-world reason | What the pipeline must do |
|---|---|---|
| SAP `EINDT = '00000000'` | SAP stores empty dates as zeros, not NULL | Convert to NULL, flag line |
| SAP `PEINH` price unit | Fasteners priced per 100 pieces | `unit_price = NETPR / PEINH` |
| SAP units `ST`, `KG`, `M` | SAP uses German/metric unit codes | Convert to EA, LB, FT |
| SAP movement types 101/102/122 | Receipt, reversal, return to vendor | Net them correctly |
| SAP `LOEKZ = 'L'` | Deleted lines stay in the table | Exclude from open orders |
| Oracle nested `LINES` array | API returns header with lines inside | `explode()` to line grain |
| Oracle repeated PO versions | Export fires on every update | Keep latest `LAST_UPDATE_DATE` |
| Oracle MFR part # in `ATTRIBUTE1` | Custom fields live in flexfields | Map flexfield to real name |
| Oracle `-06:00` timestamps | Plant is in Central time | Convert to plant-local date |
| Spreadsheet: 3 date formats, free-text suppliers | Humans type it | Multi-format parse, fuzzy match |

**Why.** These are the exact issues that break real integrations. Being able
to name them (and having handled them) is what separates an engineer who has done
the work from one who has done tutorials.

---

## ADR-005: A manifest and a "truth" folder make the pipeline testable

**Decision.** Every run writes:
- `data/_manifest.json`: row counts per file, plus **every injected defect with
  its count and the exact record keys**.
- `data/_truth/`: the clean simulated reality (true on-time status per PO line, etc.).

The pipeline is **never allowed to read `_truth/`**. Only tests read it.

**Why.** This enables *known-answer testing*: after the pipeline runs we can
assert "the DQ step quarantined exactly the 3 orphan-vendor POs listed in the
manifest" and "gold on-time delivery matches the simulation within rounding."
Most portfolio projects can only say "it ran without errors."

---

## ADR-006: Deterministic output from a seed (and a separate random stream per stage)

**Decision.** `python -m generator --seed 42` always produces byte-identical files.
Each stage (`world`, `simulate`, `sap`, `oracle`, `qms`) gets its own random
generator seeded from `"{seed}:{stage}"`.

**Why.**
- Anyone can reproduce the exact demo; tests are stable.
- Separate streams mean changing the SAP renderer doesn't reshuffle the Oracle or
  QMS output. Changes stay isolated, so diffs stay small and understandable.

---

## ADR-007: Generator uses only the Python standard library

**Decision.** No Faker, no pandas in the generator. Supplier names come from
curated word lists (`catalog.py`).

**Why.**
- Zero install friction: runs anywhere, including a Databricks notebook.
- Faker's company names ("Smith, Jones and Brown") look nothing like aerospace
  suppliers; curated lists produce "Keystone Bearing Technologies Inc."
- Fewer dependencies means fewer things that break.

**Trade-off.** Slightly more code than `Faker().company()`. Worth it.

---

## ADR-008: Landing folders are partitioned by `extract_date=YYYY-MM-DD`

**Decision.** `data/landing/<source>/extract_date=2026-11-20/<file>`.

**Why.** This "Hive-style" folder naming is understood natively by Spark,
Databricks Auto Loader and ADF. It supports daily incremental loads later, makes
reprocessing a single day easy, and makes lineage obvious ("this row came from
the Nov 20 extract").

---

## ADR-009: Canonical units are US customary (EA, LB, FT) and currency is USD

**Decision.** Silver/gold report quantities in EA, LB, FT and money in USD.
SAP's KG and M are converted with a reference table (`uom_conversions.csv`);
EUR/GBP purchase orders convert with monthly FX rates (`fx_rates.csv`) at the
**PO date's month**.

**Why.** Lakeview is a US company. The Oracle plant already uses US units, so only
one side needs conversion. Conversions are *data*, not hard-coded constants, so
finance can maintain them. Using the PO-date rate matches how purchase price
variance is normally reported.

---

## ADR-010: Supplier matching = rules first, steward overrides second

**Decision.** Cross-ERP supplier matching in silver will:
1. **Normalize names** (upper case, strip punctuation, remove legal suffixes such
   as INC/LLC/CORP/INCORPORATED) and match on the result.
2. Apply **`supplier_xref_overrides.csv`**, a data-steward-maintained file for
   suppliers set up under abbreviations/DBA names that no rule can match.
3. Anything still unmatched becomes its own supplier and is **reported**, not hidden.

**Why.** This is how master data management works in practice: automate the
easy 90%, keep humans in charge of the ambiguous rest, and make the exceptions
visible. Fuzzy matching alone risks false merges (two different "Apex" companies),
which is worse than a missed match.

---

## ADR-011: Parts are matched across ERPs on manufacturer part number

**Decision.** SAP `MARA.MFRPN` and Oracle `ATTRIBUTE1` both hold the
manufacturer part number; that's the cross-ERP key for `dim_part`.

**Why.** Internal numbers (SAP `MATNR`, Oracle `SEGMENT1`) are system-specific and
meaningless to each other. The manufacturer's part number is the shared real-world
identifier.

---

## ADR-012: On-time delivery definition

**Decision.** A PO line is **on time** if it is **fully received on or before the
promised date** (SAP `EKPO.EINDT`, Oracle `PROMISED_DATE`). Early counts as on time.
Partial shipments: the line's date is the date of the *last* receipt that completes it.
Cancelled lines and lines without a promised date are excluded (the latter are
flagged as a data quality issue).

**Why.** "Complete and on time to promise" is the standard aerospace supplier
scorecard metric. Writing the definition down matters as much as the code:
most metric arguments are really definition arguments.

*(More ADRs are added as later phases are built.)*

---

## ADR-013: Pipeline code lives in a `lakeview/` package; notebooks in `notebooks/`

**Context.** The original layout put shared code in `databricks/common/`.

**Decision.** Importable, unit-tested logic goes in a top-level package `lakeview/`.
Databricks notebooks go in `notebooks/` and only wire parameters to reads and writes.

**Why.** Databricks' own Python libraries (SDK, Connect) live in a namespace package called
`databricks`. A project folder with the same name would clash with them, so `import databricks.common`
could import the wrong thing or fail, and only on the cluster, not on a laptop. Naming the package
after the project avoids the collision. Keeping logic out of notebooks means it can be tested
locally in seconds.

---

## ADR-014: Generate the source files inside Databricks

**Decision.** A notebook runs the generator and writes straight into the Unity Catalog Volume
`/Volumes/lakeview/landing/files/`. Manual upload is the fallback.

**Why.** It's the payoff of ADR-007 (standard library only): the generator runs anywhere Python
runs, with nothing to install. No manual uploads means the whole demo is reproducible from the repo.

**Outcome.** Worked on the first Databricks run; no manual upload needed.

**Found while doing this:** the generator originally cleared its output with `rmtree(out_root)`.
Pointed at a Volume root, that tries to delete the Volume itself (which Unity Catalog refuses),
and pointed at the wrong local folder (`--out .`) it would delete the project. It now deletes only
what it owns: `landing/`, `_truth/`, `_manifest.json`.

---

## ADR-015: Bronze contract

**Decision.** Bronze tables keep source values unchanged: CSV columns all strings, JSON with an
explicit schema and `FAILFAST`, dates left as strings, nested arrays kept nested. Column names are
sanitized to snake_case (Delta can't store names like `Qty Inspected `). Every row gets
`_source_file`, `_extract_date`, `_ingested_at`. Loads overwrite one `_extract_date` with
`replaceWhere` (idempotent). Each load is reconciled against an independent Python line count and
written to `dq.load_audit`; mismatches fail the job **after** the audit is written.

**Rejected.** A `_row_number` column: Spark has no reliable file-position column for CSV, and
duplicate rows already stay distinct as separate rows. `inferSchema`: guesses types and destroys
leading zeros.

**Found while verifying the spec:** Spark 4 / Databricks serverless run in ANSI mode, where
`to_date('')` raises an error instead of returning NULL. The date parse is wrapped in `nullif`.

---

## ADR-016: Source control totals (three-way reconciliation)

**Context.** After the first successful Databricks run, the planned failure drill (delete 10 lines
from a landing file, expect FAILED) was tested locally first, and it **PASSED**. The ADR-015
reconciliation compares Python's line count with Spark's load count, but both count the same file,
so a truncated file looks consistent. Truncated transfers are one of the most common real failures.

**Decision.** Each source extract folder carries a `_control.json` written by the sender (the
generator), listing the record count of every file. Bronze compares three numbers per table:
`expected_rows` (control) vs `file_rows` (Python) catches truncated or partial files;
`file_rows` vs `loaded_rows` (Delta table) catches parsing and loading problems. A missing control
file fails the load: an extract that can't be verified isn't loaded as if it were fine.
Reference files have no control file (steward-maintained), so `expected_rows` is NULL for them.

**Why.** This is how real integrations work: SAP extracts, EDI batches and bank files ship with
control records or trailers for exactly this reason. A check is only as good as the independence of
what it compares against.

**Rejected.** Using `_manifest.json` as the control: it's a test artifact that also lists planted
defects, so the pipeline must not depend on it. A separate, minimal control file mirrors what a real
sender provides.

---

## ADR-017: Silver data quality: REJECT vs WARN, quarantine, and row conservation

**Decision.** Every silver build step applies named rules with a severity:
- **REJECT:** the row is unusable (no quantity, impossible date order). It goes to
  `dq.quarantine_<silver_table>` with `_dq_rule`, `_dq_reason` and all failing rules.
- **WARN:** the row is real but incomplete (no promised date, unknown supplier). It stays in silver
  with `_dq_warnings` listing what's wrong.

Every step must satisfy **input rows = silver rows + quarantined rows**, checked by tests and by the
notebook. Per-rule counts go to `dq.rule_results` every run.

**Why.** Rejecting everything imperfect loses real business data (a PO with no promised date still
represents real spend). Accepting everything pollutes reports. Severity makes that trade-off explicit
per rule, and conservation guarantees nothing vanishes without a reason.

**Rules name the root cause, and the order puts causes before symptoms (4.6 review).** A unit
factor of 0 makes the quantity 0 *and* the price NULL. A test once required the price rule to "win",
and the quantity rule was special-cased to allow it. Instead, the unit rule now fails on a factor
that is NULL **or ≤ 0**, and it's listed first, so `_dq_rule` names the cause while
`_dq_failed_rules` still lists every symptom. Each rule checks one simple thing.
If passing a test requires special-casing another rule, the test or the rule design is wrong.

---

## ADR-018: Orphan references are warnings, resolved later by an "Unknown" dimension member

**Decision.** A PO line whose supplier isn't in the supplier master (SAP `EKKO.LIFNR` not in `LFA1`)
stays in silver with a WARN. Gold (Phase 5) points it at a `-1 Unknown supplier` row.

**Why.** The purchase really happened. Dropping it understates spend; quarantining it hides it from
every report. The unknown member keeps totals correct and makes the problem visible in one place.

---

## ADR-019: Business dates are plant-local and read from the timestamp text

**Decision.** For Oracle's ISO timestamps (`2025-05-29T22:30:00-06:00`), the business date is the
**local calendar date as written**: `to_date(substring(ts, 1, 10))`. Parsed timestamps are used only
to **order** events (e.g. latest PO version).

**Found while verifying the spec:** in a UTC session, `to_date(to_timestamp(...))` turns that 22:30
Central receipt into **May 30**. Every evening receipt would shift a day and could flip on-time to late.
The generated data happens to keep all times before 18:00, so this bug would have passed every count
check. It's only visible with a deliberately chosen test value.

---

## ADR-020: Safe parsing in ANSI mode, and test tolerances derived from source precision

**Decision.** All parsing goes through `lakeview/parsing.py`: `try_to_timestamp` for dates (because
`try_to_date` doesn't exist in open-source Spark 4.0, and `to_date('00000000')` raises in ANSI mode)
and `try_cast` for numbers. A value that can't be parsed becomes NULL, and a **rule** decides what
that NULL means (REJECT or WARN). Parsing never decides silently.

Known-answer tests use tolerances derived from how the source stores numbers: SAP `NETPR` has 2
decimals per `PEINH` units, so the converted unit price can differ from the true price by up to
`0.005 / (PEINH × unit factor)`. The prototype measured a maximum of exactly that bound.

**Why.** A tolerance picked to make a test pass hides bugs; a tolerance derived from the source's
precision is an argument you can defend.

**Also found (4.4 review):** in ANSI mode `x / 0.0` raises `DIVIDE_BY_ZERO` even for doubles, so one
SAP line with `PEINH = 0` would have crashed the entire silver build. All divisions use
`try_divide`, and a REJECT rule (`*_invalid_price`) catches the NULL it produces, so a bad price is
quarantined with a reason instead of either crashing the job or loading silently without a price.

---

## ADR-021: Matching precedence and "one-to-one or nothing"

**Decision.** Cross-ERP matching applies evidence in order of strength: steward overrides, then
normalized exact names, then truncation-aware names (suppliers); PO line, then the only supplier of
the part, then the part plus name (inspections). A rule only matches when it finds **exactly one**
candidate on each side; otherwise the record stays unmatched and is reported with the reason.
Every output row records its `match_method` / `link_method`.

**Why.** A false merge (two companies treated as one) silently corrupts every metric for both; a
missed match is visible and fixable. People outrank rules because a steward knows things no rule can
(a DBA name). Recording the method makes every match auditable.

**Measured (seed 42):** suppliers 16 exact + 3 truncation + 3 override = all 22 shared, 0 false merges;
inspections 1,699 PO line + 104 single supplier + 88 part and name, 6 on quarantined lines, 2 left
unresolved on purpose (one ambiguous, one typo), 0 wrong.

---

## ADR-022: Data-team mappings live in the repo as reviewed seed files

**Decision.** The commodity crosswalk (SAP material group / Oracle category → one commodity list) is a
CSV in `lakeview/reference_data/`, loaded by the pipeline. Business-owned decisions (the supplier
overrides) stay with the business as source files.

**Why.** No rule can derive `RAW.METALS` → *Bar Stock*; it's a decision. Keeping it in version control
means every change is reviewed and traceable to a commit. (dbt calls these "seeds".)

---

## ADR-023: Stable natural keys for conformed entities

**Decision.** `supplier_id` is `SAP-<lifnr>` when a SAP record exists, else `ORA-<vendor_id>`;
`part_id` is the manufacturer part number. No row numbers or random IDs in silver.

**Why.** The same input always produces the same key, so reruns, joins and history stay consistent.
Gold (Phase 5) may add integer surrogate keys for the star schema, derived from these.

---

## ADR-024: Stage boundaries are table boundaries

**Context.** Spark DataFrames are lazy: each carries its full recipe back to the source files. In the
4.4 review, joining four silver DataFrames built straight from bronze (one long recipe) ran the local
driver out of memory *while planning*. The same join on inputs that look like table reads planned in
0.3 s.

**Decision.** Each stage (bronze → silver → conformed → gold) **reads the previous stage's saved
tables** and writes its own. Build functions take plain DataFrames, not another stage's in-memory
build object. Tests reproduce this by materializing each stage once in a session fixture.

**Why.** Short plans, predictable performance, stages that can be rerun independently, and tests that
behave like production. It's also why `.cache()` isn't needed (it isn't available on serverless).

---

## ADR-025: Gold surrogate keys are hashes of natural keys; unknown members are -1

**Decision.** Dimension keys are `xxhash64(natural_key)` (e.g. `xxhash64(supplier_id)`); each
dimension has one Unknown row with key `-1`; facts use `COALESCE(key, -1)`.

**Why.** `row_number()` keys depend on the set of rows: add one supplier and every key after it
shifts, silently re-pointing facts built earlier. A hash of a stable natural key is identical on every
run. The Unknown row keeps facts (and their spend) in every total instead of dropping them in a join.

**Trap (verified):** `xxhash64(NULL)` returns `42`, not NULL, so `COALESCE(xxhash64(id), -1)` silently
produces a key that matches no dimension row. Missing keys are handled with `CASE WHEN id IS NULL THEN -1`.

---

## ADR-026: "Fully received" allows 0.01 canonical units of rounding

**Decision.** A PO line is complete when cumulative received quantity `>= ordered_qty - 0.01`. The
final receipt date is the first receipt date at which that's true.

**Why.** SAP stores quantities with 3 decimals in KG or M; the order and each receipt are converted to
LB/FT separately, so sums can fall short by fractions of a thousandth (1,249.9998 vs 1,250). With exact
comparison, 17 SAP lines never completed. Partial shipments are whole units short, so 0.01 can't
complete a line early. Verified: line-level on-time equals truth on all 3,379 completed lines.

---

## ADR-027: Gold models are SELECT-only SQL files run by a small runner

**Decision.** Each gold table is one `SELECT` in `sql/gold/<model>.sql`, using two-part names
(`silver.x`, `gold.x`) and named parameters (`:extract_date`, `:as_of_date`). `lakeview/gold.py` runs
them in dependency order and writes the tables (Delta on Databricks after `USE CATALOG lakeview`,
parquet locally).

**Why.** Spark doesn't allow parameters inside `CREATE ... AS`, so table creation belongs in the runner.
Two-part names make the same SQL run in local tests and in Databricks. It's the same idea as dbt
models, without adding a tool.

---

## ADR-028: Develop and test inside WSL 2 (Linux) on Windows

**Context.** Phases 0–4 ran on Windows. As tests started writing local tables (Phase 5), Spark needed
Hadoop's `winutils.exe`; the first workaround generated a fake `winutils.exe` and
shadowing Hadoop's `NativeIO$Windows` class so permission checks always passed. Separately, the full
suite took 10–12 minutes on Windows against ~2.5 on Linux.

**Decision.** Development happens in WSL 2 (Ubuntu 24.04) with the repo in the Linux file system.
The Windows workaround was deleted (`conftest.py` −293 lines).

**Why.** Databricks, and later CI, run on Linux; local tests should behave the same (the ADR-024
principle: tests like production). A test suite that patches security-related Java classes is fragile
and alarming in code review. Result: the suite runs in ~7 minutes on the same laptop, with no platform
code in the repo.

**Rejected.** Keeping the workaround; downloading a community `winutils.exe` (unvetted binary on the
dev machine); rewriting tests to avoid local tables only for Windows' sake.

---

## ADR-029: Databricks Workflows runs the pipeline; ADF orchestrates it over the REST API

**Decision.** A Databricks Job (`lakeview_daily`, defined as JSON in the repo) runs bronze → silver →
conform → gold as dependent tasks. An Azure Data Factory pipeline triggers it with `extract_date`,
polls until it finishes, fails with the Databricks error, and alerts. ADF reaches Databricks with Web
activities calling the Jobs and Repos APIs; the token is in Azure Key Vault, read by ADF's managed
identity.

**Why.** Task order, retries and run history belong next to the code (Databricks); scheduling,
parameters, secrets, monitoring and alerting belong in the enterprise orchestration layer (ADF). ADF's
native Databricks Notebook activity requires an Azure Databricks workspace in your subscription;
Databricks Free Edition isn't one, and the REST pattern works with any workspace.

**Rejected.** Calling each notebook from ADF separately (ADF would duplicate the dependency logic the
job already has); storing the token in a linked service or pipeline parameter (it would land in Git).

---

## ADR-030: Orchestration failure handling: fail early, retry only what is safe, stop on every final state

**Context.** The Phase 6 failure drill (an `extract_date` with no data) showed three things: Databricks
can end a failed run in `INTERNAL_ERROR` rather than `TERMINATED`; bronze died on Spark's raw
`PATH_NOT_FOUND` inside its loop; and ADF's defaults are a 12-hour timeout with no retries.

**Decision.**
1. Bronze calls `require_extract` before reading or writing anything: every extract folder must have its
   `_control.json`, or the notebook fails with one sentence naming the missing sources.
2. ADF's wait loop ends on any terminal life-cycle state (`TERMINATED`, `SKIPPED`, `INTERNAL_ERROR`);
   success is decided only by `result_state == 'SUCCESS'`, read defensively.
3. Calls that are safe to repeat (Key Vault reads, the repo pull, status checks) retry twice; starting a
   run never retries. Every call times out after 5 minutes.
4. The Databricks host is a Key Vault secret like the token, so the public pipeline JSON names no workspace.
5. The branch the run pulls is a parameter (`git_branch`, default `main`), so a branch can be tested end
   to end before merging.

**Why.** A missing day must not write anything and must be obvious to whoever is on call. A loop that
waits only for `TERMINATED` would have hung for an hour on the drill. Retrying a non-idempotent call can
start a duplicate run.

**Rejected.** Letting Spark's error stand (correct but unclear, and late); retrying every activity; a
hard-coded host in the pipeline.

---

## ADR-031: Power BI imports gold into a PBIP model; workspace details never reach Git

**Decision.** The report uses Import mode against the Databricks SQL warehouse, saved as a Power BI
Project (`.pbip`, model in TMDL). The workspace host and warehouse path are Power Query parameters whose
values a Git clean filter replaces with placeholders on commit; a pre-commit check blocks workspace hosts
and tokens. Power BI has its own Databricks token. Supplier display names and "latest run" DQ summaries
are built in gold, not in the report.

**Why.** The data is small and daily, so Import is faster and simpler than DirectQuery and needs no
running warehouse. PBIP makes measures and relationships reviewable in PRs. Logic in gold is tested once
and reused by every consumer; logic in a report is invisible to everyone else.

**Rejected.** DirectQuery (no size or freshness need); `.pbix` in Git (binary, unreviewable); fixing names
or deduplicating DQ rows in Power Query.

---

## ADR-032: Additive schema evolution for daily partitioned tables

**Context.** The Databricks run after the display-name change failed in `04_conform` with `DELTA_METADATA_MISMATCH`.
`conformed_suppliers` had gained a `display_name` column, and the daily write (`mode("overwrite")`
plus `replaceWhere` on `_extract_date`) does not allow a schema change. The same write was copied in
`notebooks/02_bronze_ingest.py`, `notebooks/03_silver_build.py` and `notebooks/04_conform.py`, so any
added column would fail the same way.

**Decision.** Daily partitioned tables go through `lakeview.writes.write_daily_partition`. The first
load creates the table. Later loads overwrite that one `_extract_date` and set `mergeSchema`, so a new
column is added and rows already stored for other dates read it as NULL. A type change is still refused.
Reference tables keep a full overwrite with `overwriteSchema`. `extract_date` must be a real `YYYY-MM-DD`
date before it is interpolated into the `replaceWhere` predicate.

**Why.** A new column on one day's frame is a normal code change. The other days are still valid; they
have no value for that column, which is what NULL means. One function keeps the three notebooks from
drifting apart the next time a column is added.

**Rejected.** `spark.databricks.delta.schema.autoMerge.enabled` for the whole session (every write would
accept new columns, including ones that should fail). `overwriteSchema` on daily tables (it would drop
other dates' rows). A manual `ALTER TABLE` before each change (easy to forget, and the job still fails
until someone runs it).

---

## ADR-033: Headline on-time delivery counts past-due open lines as late

**Context.** OTD was defined on completed lines (on-time ÷ completed = 69.8%), which matches the
generator's truth. While designing the KPI cards it became clear that this leaves out the 175 open lines
that are already past due. Those lines can no longer arrive on time, so the headline overstated
performance (66.4% with them counted), and the monthly trend rose at the end because recent late lines
were still open (survivorship bias).

**Decision.** The report's headline OTD, its monthly trend and the supplier trend (prior/recent, change,
z-score, "Declining") use lines with a known outcome: completed lines plus open lines already past due,
which count as late. Open lines not yet due are excluded: their outcome is unknown. The completed-only
measure stays in the model as the truth-verified reference and on the hidden Checks page.

**Why.** A metric should not look better because bad news hasn't arrived yet. One definition across the
page avoids a headline and a table that disagree.

**Rejected.** Keeping completed-only as the headline (overstates OTD by 3.4 points); dropping the newest
months from the trend (hides real, known misses); showing both definitions side by side everywhere
(confusing).
