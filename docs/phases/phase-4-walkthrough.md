# Phase 4 Walkthrough: Conforming across ERPs

**Status:** ✅ Built, tested (205 tests) and run twice in Databricks.
**Goal of this doc:** explain how SAP and Oracle records become one supplier, one part, one
commodity list, and how every inspection is tied to them, and why the pipeline refuses to guess.

---

## 1. What it does, in one paragraph
SAP and Oracle describe the same suppliers and parts with different IDs, names, codes and spellings.
Phase 4 decides which records are the same real thing, using the strongest evidence available and
**only when there is exactly one candidate**. Everything it can't decide safely stays unmatched and
is reported, because a wrong merge silently corrupts every report about both companies.

## 2. Results (seed 42)

| Table (`lakeview.silver.*`) | Rows | How |
|---|---|---|
| `conformed_suppliers` | 60 | 16 exact name · 3 truncation-aware · 3 steward override · 22 SAP-only · 16 Oracle-only |
| `conformed_parts` | 400 | 109 in both ERPs (by manufacturer part number), commodity from the crosswalk |
| `ref_commodity_crosswalk` | 16 | reviewed seed file, 8 SAP groups + 8 Oracle categories |
| `inspection_links` | 1,899 | 1,699 PO line · 6 on quarantined PO lines · 104 only supplier of the part · 88 part + name · 2 unresolved |

Against truth: **0 false supplier merges, all 22 shared suppliers found, every commodity correct,
0 wrong inspection links.**

## 3. The flow
```
silver tables (read from Delta, one extract date)
  → conformed_suppliers   overrides → exact name → truncated name → single-source
  → conformed_parts       full outer join on manufacturer part number + commodity crosswalk
  → inspection_links      PO line → quarantined PO line → only seller → part + name → unresolved
build_conformed() runs it; notebook 04 writes the 4 tables, shows both summaries, reads counts back
```

## 4. File by file

### `lakeview/matching.py`
- `canonical_name`: upper case → `&` becomes `AND` (**before** punctuation is removed) → punctuation
  to spaces → collapse spaces → strip **all** trailing legal suffixes (INC, INCORPORATED, CORP, …).
  Longer suffixes are listed first in the regex so `INC` can't eat the start of `INCORPORATED`.
- `truncated_prefix`: only for SAP names exactly 35 characters long; drops the last (possibly cut)
  word: `GREAT LAKES FASTENER SUPPLY CORPORA` → `GREAT LAKES FASTENER SUPPLY`.
- `starts_with_words`: whole-word prefix only. `APEX BEARINGS SUPPLY` does **not** start with
  `APEX BEARING`.

### `lakeview/conform_suppliers.py`
Steps in strict order, each only seeing what earlier steps didn't match: steward override → exact
canonical name → truncation-aware name → SAP-only / Oracle-only. Name steps keep a pair only if it's
the **only candidate on both sides** (window counts per SAP vendor and per Oracle vendor).
`supplier_id` = `SAP-<lifnr>` or `ORA-<vendor_id>`: the same on every run.

### `lakeview/conform_parts.py` + `reference_data/commodity_crosswalk.csv`
Full outer join on manufacturer part number (290 + 219 − 109 = 400). Commodity from the reviewed
crosswalk. If SAP and Oracle **disagree** on commodity or unit, the value is **NULL** with a warning:
we don't know which is right, and NULL shows up as "unknown" instead of silently misfiling spend.

### `lakeview/conform_inspections.py`
Evidence in order of strength: the PO number (a system key) beats a typed name (a person's memory).
50 of the 53 typo'd names resolve through their PO number without the name ever mattering. Inspections
on PO lines quarantined in Phase 3 are linked to that fact, not dropped. One output row per inspection.

### `lakeview/conform_build.py`, `notebooks/04_conform.py`
`build_conformed` takes plain DataFrames (table reads in Databricks), never another stage's in-memory
build object (ADR-024).

## 5. What went wrong, and how it was caught

| # | Problem | How it was caught | Fix |
|---|---|---|---|
| 1 | SAP cuts vendor names at 35 characters, so name rules miss 3 suppliers | Phase 1 build-guide check; measured in the prototype | Truncation-aware rule (3 matches, 0 false) |
| 2 | Commodity names differ between ERPs (`RAW.METALS` = *Bar Stock*) | Prototype | Reviewed crosswalk seed (ADR-022) |
| 3 | Plain prefix matching could merge `APEX BEARING` with `APEX BEARINGS SUPPLY` | Spec review | Whole-word prefix; verified same counts |
| 4 | Supplier matching took **58 s** for 82 suppliers: self-joins copied the plan into itself (3,543-line plan) | Test timings (`--durations`) | Window counts: 661-line plan, 5× faster, identical results |
| 5 | Spark's default 200 shuffle partitions made local tests 3.5× slower | Measured | `spark.sql.shuffle.partitions = 1` in tests only |
| 6 | Inspection linking on the lazy silver chain **ran out of memory while planning** | Building 4.4; measured plan size on short inputs (620 lines, 0.3 s) | Stage boundaries are table boundaries (ADR-024) |
| 7 | Conflicting commodity/unit: picking SAP's value would be a hidden guess | Raised during the build; decided in review | NULL + warning |
| 8 | Windows runs the suite ~12× slower than Linux | Timings | Run the section's tests while iterating; full suite at the end |

Patterns:
- **Refuse to guess:** one-to-one or nothing; NULL on conflict; unresolved with a reason.
- **Strongest evidence first:** steward > rule; PO number > name.
- **Performance problems in Spark are usually plan problems.** Look at the plan, not just the clock.

## 7. Facts worth memorizing
- 60 suppliers (22 shared: 16 + 3 + 3) · 400 parts (109 shared) · 16 crosswalk rows · 1,899 links
- 0 false merges · 0 wrong links · 2 deliberately unresolved
- Plan 3,543 → 661 lines; suite 3.5× faster with 1 shuffle partition
