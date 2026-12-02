# Incident: conform failed with DELTA_METADATA_MISMATCH after a new column

**Date:** 2026-11-29 (US Eastern) · **Severity:** low (no wrong data reached reports) · **Status:** resolved
**Format:** blameless; times are approximate, from the ADF and Databricks run history.

## Summary
The first pipeline run after merging the supplier display-name change failed in the `conform` task. The change added a
`display_name` column to `silver.conformed_suppliers`; the daily write (overwrite with `replaceWhere` on
`_extract_date`) does not allow a schema change, so Delta rejected it. The job stopped, gold was skipped, and
both alerts fired. A fix (ADR-032) was merged about 40 minutes later and the next run was green.

## Impact
- **Reports:** none. `gold` was skipped, so Power BI kept the previous consistent build.
- **Data:** the failing day's conform output was incomplete until the recovery run rewrote that `_extract_date`.
- **Time to detect:** minutes (alerts). **Time to resolve:** about 40 minutes.

## Timeline (Eastern)
| Time | Event |
|---|---|
| ~20:41 | Change merged: supplier display names, latest-run DQ models |
| ~20:52 | ADF `pl_lakeview_daily` triggered with defaults (`main`) |
| ~20:54 | Databricks `conform` fails, retried once by Databricks, fails again; `gold` skipped |
| ~20:56 | ADF fails with `DatabricksJobFailed`; Databricks failure email; Azure Monitor alert follows |
| ~21:00 | Task output read: `[DELTA_METADATA_MISMATCH] … schema mismatch … conformed_suppliers`, data schema has `display_name` |
| ~21:05 | Root cause confirmed in `04_conform.py`; same write pattern copied in bronze, silver and quarantine |
| ~21:22 | Fix merged: one `write_daily_partition` with `mergeSchema`, used by all four write sites (ADR-032) |
| ~21:24–21:31 | Recovery run: all tasks green |

## Detection
Both alert paths worked: the Databricks job's failure email and the Azure Monitor alert on failed ADF runs.
The ADF failure message linked straight to the Databricks run.

## Root cause
Adding a column to an existing Delta table needs schema evolution to be allowed. The daily partition write used
`mode("overwrite")` + `replaceWhere` without `mergeSchema`, copied into four notebooks.

**Why the tests didn't catch it:** the local tests create every table from scratch, so there is never an "old"
table with the previous columns, and the local Spark has no Delta, so Delta's schema check can't run locally.

## Resolution
`lakeview/writes.py`: one function for daily partitioned writes, with `mergeSchema` (adds columns; type changes
are still refused) and validation of `extract_date` before it is put into the `replaceWhere` predicate. All four
write sites use it. Reference tables keep `overwriteSchema`. Contract tests check the options.

## What went well
- Alerts fired on both layers; the failure stopped before gold, so no report showed inconsistent data.
- The fix removed duplication instead of patching one notebook.

## What didn't
- The schema change was merged without a pipeline run against the existing tables.

## Follow-ups
- [x] One writer with schema evolution (ADR-032).
- [ ] Before merging a schema change, run the pipeline from the branch (`git_branch` parameter) against the
      existing tables. (A separate dev workspace would make this routine.)
- [ ] Optional: run a Delta-enabled local test (`delta-spark`) that writes twice with an added column.
