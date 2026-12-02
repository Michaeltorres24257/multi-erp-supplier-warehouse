# Phase 5 Walkthrough: Gold Star Schema

**Status:** ✅ Built, tested (29 gold tests, none skipped) and run in Databricks.
**Goal of this doc:** explain the star schema, every business definition in it, and the traps found
while building it.

---

## 1. What it does, in one paragraph
Gold turns conformed silver data into a **star schema** Power BI can read directly: four dimensions
(date, plant, supplier, part) and three facts (PO lines, receipts, inspections). It's also where the
**business metrics are defined in code**: when a PO line counts as fully received, on time, past due,
and how much it's worth in USD. Each model is one `SELECT` in `sql/gold/`, run by `lakeview/gold.py`.

## 2. Results (seed 42)

| Model | Rows | Grain |
|---|---|---|
| `dim_date` | 1,095 | calendar day, 2025–2027 |
| `dim_plant` | 3 | plant + Unknown |
| `dim_supplier` | 61 | real supplier + Unknown |
| `dim_part` | 401 | manufacturer part + Unknown |
| `fact_po_line` | 3,938 | PO line, SAP + Oracle |
| `fact_receipt` | 3,931 | receipt event |
| `fact_inspection` | 1,899 | QMS inspection |

**Business answers:**
- On-time delivery **69.8%** (2,359 of 3,379 completed lines); **matches truth on every line**.
- 110 cancelled / 3,404 closed / 424 open; **175 past due** as of 2026-11-20.
- Ordered spend (non-cancelled): **$57,534,477.68**.
- **The three degrading suppliers** (all real, cross-ERP): Liberty Alloys 79.4% → 47.8%, Lakeland
  Wire & Cable 74.6% → 48.2%, Oakridge Foundry Systems 78.7% → 57.1%.

## 3. The star

```mermaid
erDiagram
    dim_date ||--o{ fact_po_line : "po / promised / final receipt date"
    dim_supplier ||--o{ fact_po_line : supplies
    dim_part ||--o{ fact_po_line : ordered
    dim_plant ||--o{ fact_po_line : "ordered by"
    fact_po_line ||--o{ fact_receipt : "received as"
    fact_po_line ||--o{ fact_inspection : "inspected"
    dim_supplier ||--o{ fact_inspection : ""
```

## 4. Model by model

### Dimensions
- **`dim_date`**: rows generated with `explode(sequence(start, end, INTERVAL 1 DAY))` from Jan 1 of the
  earliest year to Dec 31 of the latest year in the data. **Trap:** Spark's `dayofweek()` is 1 = Sunday;
  the model uses `weekday(date) + 1` for 1 = Monday.
- **`dim_plant`**: a three-row `VALUES` list.
- **`dim_supplier`, `dim_part`**: `xxhash64(natural_key)` surrogate keys plus an **Unknown member (-1)**.
  `dim_part.commodity` uses `'UNKNOWN'` instead of NULL so reports group every row.

### `fact_po_line` (the heart)
CTEs: **lines** (SAP ∪ Oracle) → **receipts** (SAP net receipts ∪ Oracle RECEIVE) → **running**
(cumulative quantity per line, a window `SUM`) → **completion** (`final_receipt_date` = earliest date the
running total reaches `ordered_qty - 0.01`) → keys and metrics.
- `line_status`: CANCELLED, else CLOSED if fully received, else OPEN.
- `is_on_time`: `final_receipt_date <= promised_date`, only for CLOSED lines with a promised date.
- `is_past_due`: OPEN and promised before `:as_of_date`.
- `extended_amount_usd = ordered_qty * unit_price_usd`.

### `fact_receipt`, `fact_inspection`
- Receipts take supplier, part and plant keys **from `fact_po_line`** (one place computes them).
- A receipt or inspection whose PO line was **quarantined** keeps its row with `po_line_key = NULL` and
  dimension keys `-1`: counted, visible, never dangling.

## 5. What went wrong, and how it was caught

| # | Problem | How it was caught | Fix |
|---|---|---|---|
| 1 | 17 SAP lines never "complete": KG/M rounding (1,249.9998 vs 1,250) | Prototype vs truth | 0.01 tolerance derived from SAP's precision (ADR-026) |
| 2 | Correlated subqueries crashed Spark with an internal error | Prototype | Joins + `GROUP BY` (spec rule) |
| 3 | Named parameters aren't allowed inside `CREATE ... AS` | Prototype | SELECT-only models + a runner (ADR-027) |
| 4 | **`xxhash64(NULL)` returns 42**, so `COALESCE(xxhash64(id), -1)` silently creates a key matching nothing | Checked before writing facts | `CASE WHEN id IS NULL THEN -1` (ADR-025) |
| 5 | 14 receipts point at PO lines quarantined in Phase 3 | The FK test failed | NULL `po_line_key` + `-1` keys; spec corrected |
| 6 | Local tests needed `winutils.exe`; the first workaround **patched Hadoop internals** to work around it | Code review of 5.1 | Moved development to WSL; workaround deleted |
| 7 | Files copied from Windows were marked executable | `git ls-tree` file modes | `chmod -x` |
| 8 | Scratch/diagnostic scripts kept appearing in the repo | `git status` before every commit | Rule in `docs/conventions.md`; explicit `git add` |
