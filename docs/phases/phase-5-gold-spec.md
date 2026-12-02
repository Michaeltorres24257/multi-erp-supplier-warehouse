# Phase 5 Spec: Gold Star Schema (you write the SQL)

**Status:** 📋 Ready to build
**Branch:** `phase-5-gold`
**Read first:** `docs/data_model.md`, `docs/decisions.md` (ADR-012, ADR-018, ADR-024 to ADR-027)
**Proves (job posting):** *data warehousing*, *SQL*, reporting-ready modeling, business metric definitions

---

## 1. Goal
Build the star schema Power BI will read, in `lakeview.gold`:

| Model | Grain | Rows (seed 42) |
|---|---|---|
| `dim_date` | calendar day, 2025-01-01 to 2027-12-31 | **1,095** |
| `dim_plant` | plant (+ Unknown) | **3** |
| `dim_supplier` | real supplier (+ Unknown) | **61** |
| `dim_part` | manufacturer part number (+ Unknown) | **401** |
| `fact_po_line` | PO line (SAP + Oracle) | **3,938** |
| `fact_receipt` | receipt event (SAP net receipts + Oracle RECEIVE) | **3,931** |
| `fact_inspection` | QMS inspection | **1,899** |

**Who builds what:**
- **5.1:** the runner, the local test setup, and **all the tests, written first.**
- **5.2–5.8 (you):** one `SELECT` per model in `sql/gold/<model>.sql`. Run that model's tests until
  green.

## 2. Verified facts (prototype against seed 42 and truth)
- **On-time delivery matches truth on every line:** 3,379 completed lines with a promised date,
  0 disagreements; overall **69.8%** (2,359 on time).
- PO lines: 3,938 = 110 cancelled + 3,404 closed + 424 open; **175 past due** as of 2026-11-20.
- Ordered spend (non-cancelled): **$57,534,477.68**.
- **Completion needs a tolerance:** with exact `>=`, 17 SAP lines never "complete" because SAP stores
  3 decimals in KG/M and each value is converted to LB/FT separately (e.g. 1,249.9998 vs 1,250).
  `received_qty >= ordered_qty - 0.01` fixes all 17 and can't falsely complete a line (partial
  shipments are always whole units short). (ADR-026)
- 5 Oracle lines never complete: their receipts were quarantined in Phase 3 (dated before the PO).
  That's correct: a rejected receipt doesn't count.
- The 3 planted degrading suppliers are the top 3 decliners across both ERPs: Liberty Alloys
  79.4% → **47.8%**, Lakeland Wire & Cable 74.6% → **48.2%**, Oakridge Foundry Systems 78.7% → **57.1%**
  (promised before vs on/after 2026-05-24). Liberty Alloys is only one supplier because of the
  Phase 4 steward override.
- Spark SQL: **correlated subqueries crashed** with an internal error on this data; joins + `GROUP BY`
  work. Named parameters (`:extract_date`) work in `SELECT`s, unused ones are ignored, but **not inside
  `CREATE ... AS`**, which is why model files are SELECT-only (ADR-027).
- `xxhash64(...)` is available locally and on Databricks.

---

## 3. Conventions for every model (ADR-025, ADR-027)
- A model file is **one `SELECT` statement** (CTEs welcome). No `CREATE`, no `;`.
- Read inputs with **two-part names**: `silver.<table>`, `gold.<model>`. The runner sets the catalog
  (`USE CATALOG lakeview` on Databricks; a local catalog in tests), so the same SQL runs in both.
- Filter every dated silver input with `WHERE _extract_date = :extract_date`. Use `:as_of_date` for
  "as of" logic (past due).
- **Surrogate keys:** `xxhash64(<natural key>)`, never `row_number()`. Unknown members use key `-1`.
- Facts point to the Unknown member (`-1`) when a dimension can't be found.
  ⚠️ **`xxhash64(NULL)` returns `42`, not NULL** (verified), so `COALESCE(xxhash64(id), -1)` never gives
  `-1`. Use `CASE WHEN id IS NULL THEN -1 ELSE xxhash64(id) END`, or join the dimension and take
  `COALESCE(dim.<key>, -1)`. A fact keyed `42` would match no dimension row and silently drop out of reports.
  Date keys are `INT` `yyyyMMdd` (`CAST(date_format(d, 'yyyyMMdd') AS INT)`); a missing date stays NULL
  ("not happened yet" is real information, not an error).
- Style per `docs/conventions.md`: uppercase keywords, one column per line, CTEs over nested subqueries,
  joins + `GROUP BY` instead of correlated subqueries.

---

## 4. Build sections

### 5.1 Runner, local lakehouse, and tests first
- `lakeview/gold.py`:
  - `GOLD_MODELS = ("dim_date", "dim_plant", "dim_supplier", "dim_part", "fact_po_line",
    "fact_receipt", "fact_inspection")` (dependency order).
  - `model_sql(name) -> str`: reads `sql/gold/<name>.sql` (path relative to the repo root).
  - `run_gold_models(spark, extract_date, *, table_format="delta", models=GOLD_MODELS, stop_at_missing=False) -> dict[str, int]`:
    for each model, `spark.sql(sql, args={"extract_date": extract_date, "as_of_date": extract_date})`,
    write to `gold.<name>` (`mode("overwrite")`, `overwriteSchema`, given format), read back the row
    count. With `stop_at_missing=True`, stop quietly at the first model whose file doesn't exist yet.
- `tests/conftest.py`:
  - the `spark` fixture gets `spark.sql.warehouse.dir` set to a session temp folder;
  - new session fixture `lakehouse`: creates local databases `silver` and `gold`, saves every
    `silver_tables` table plus the 3 conformed tables (`build_conformed`) as **parquet** tables in
    `silver`, then calls `run_gold_models(..., table_format="parquet", stop_at_missing=True)` and returns
    the dict of built models.
- `tests/test_gold.py`: every check in sections 5.2–5.8, grouped per model. **A model's tests call
  `pytest.skip("sql/gold/<model>.sql not written yet")` when that model isn't in `lakehouse`.** So you see
  skipped → failing → passing as you write each file.
- `sql/gold/README.md`: the conventions in Section 3.
- `notebooks/05_gold_build.py`: widget `extract_date`; `spark.sql("USE CATALOG lakeview")`;
  `run_gold_models(spark, extract_date)`; display the counts. Raise if any expected model is missing.

### 5.2 `dim_date.sql`
One row per day from Jan 1 of the earliest year to Dec 31 of the latest year found in any silver date
(PO, promised, receipt, transaction, inspection dates, filtered to `:extract_date`). Hint:
`explode(sequence(start, end))`.
Columns: `date_key` (INT yyyyMMdd), `date`, `year`, `quarter`, `month`, `month_name`, `year_month`
(`'2026-05'`), `week_of_year`, `day_of_week` (1 = Monday), `is_weekend`.
**Tests:** 1,095 rows; `date_key` unique; 2026-11-20 → `20261120`, `is_weekend` false; 2026-11-21 weekend.

### 5.3 `dim_plant.sql`
A `VALUES` list: `plant_key` (`1000`, `204`, `-1`), `plant_code`, `plant_name`
(`Niagara Falls, NY (East Plant)`, `Wichita, KS (West Plant)`, `Unknown plant`), `source_erp`
(`SAP ECC`, `Oracle EBS`, NULL).
**Tests:** 3 rows; keys unique.

### 5.4 `dim_supplier.sql`
From `silver.conformed_suppliers`: `supplier_key = xxhash64(supplier_id)`, `supplier_id`, `supplier_name`,
`country`, `city`, `sap_lifnr`, `oracle_vendor_id`, `match_method`, `is_unknown = FALSE`;
`UNION ALL` one Unknown row (`-1`, `'UNKNOWN'`, `'Unknown supplier'`, …, `is_unknown = TRUE`).
**Tests:** 61 rows; keys unique; exactly one `-1`.

### 5.5 `dim_part.sql`
From `silver.conformed_parts`: `part_key = xxhash64(part_id)`, `part_id`, `description`,
`commodity` (`COALESCE(commodity, 'UNKNOWN')`: a readable bucket for reports), `canonical_uom`,
`sap_matnr`, `oracle_item_number`, `in_sap`, `in_oracle`; plus an Unknown row (`-1`).
**Tests:** 401 rows; keys unique; 109 with both `in_sap` and `in_oracle`; commodity never NULL.

### 5.6 `fact_po_line.sql`: the heart of the warehouse
Build in CTEs, roughly:
1. `lines`: SAP lines (`'SAP'`, `po_number`, `po_line` as `line_ref`, `lifnr`, `matnr`, …) `UNION ALL`
   Oracle lines (`'ORACLE'`, `po_number`, `CAST(po_line_id AS STRING)` as `line_ref`, `vendor_id`, `item_id`, …).
2. `receipts`: SAP `sap_receipts` `UNION ALL` Oracle `oracle_receiving_transactions` with
   `transaction_type = 'RECEIVE'` (joined to Oracle lines for `po_number`).
3. `running`: cumulative received quantity per line ordered by receipt date (a window `SUM`).
4. `completion`: per line, `received_qty` (total) and `final_receipt_date` = the **earliest** receipt date
   where cumulative quantity `>= ordered_qty - 0.01`.
5. Join keys from the dimensions (supplier via `sap_lifnr`/`oracle_vendor_id`; part via
   `sap_matnr`/`oracle_item_id`; plant via source system).

Columns: `po_line_key = xxhash64(source_system, po_number, line_ref)`, `source_system`, `po_number`,
`line_ref`, `supplier_key`, `part_key`, `plant_key`, `po_date_key`, `promised_date_key`,
`final_receipt_date_key`, `ordered_qty`, `received_qty` (0 when none), `canonical_uom`, `currency`,
`unit_price_usd`, `extended_amount_usd` (`ordered_qty * unit_price_usd`), `line_status`
(`CANCELLED` if cancelled; else `CLOSED` if `final_receipt_date` is not NULL; else `OPEN`),
`is_on_time` (`final_receipt_date <= promised_date`; NULL unless CLOSED with a promised date),
`days_late` (`datediff(final_receipt_date, promised_date)`), `is_past_due` (OPEN and
`promised_date < :as_of_date`), `has_dq_warning` (`size(_dq_warnings) > 0`).

**Tests:** 3,938 rows; key unique; CANCELLED 110 / CLOSED 3,404 / OPEN 424; past due 175;
`is_on_time` true 2,359 of 3,379 non-NULL (69.8%); 3 rows with `supplier_key = -1`; spend
(non-cancelled `extended_amount_usd`) = 57,534,477.68 ± 0.01; **truth: per line, `is_on_time` equals
`_truth/po_lines.csv` `on_time` for all 3,379 lines**; the 17 SAP rounding lines are CLOSED (test the
tolerance on a hand-built row: ordered 1250.0, received 1249.9998 → CLOSED).

### 5.7 `fact_receipt.sql`
One row per receipt event: SAP `sap_receipts` + Oracle RECEIVE transactions. `receipt_key`
(`xxhash64(source_system, receipt reference)`: SAP `po_number|po_line|receipt_date`, Oracle
`transaction_id`), `po_line_key` (same formula as 5.6), `supplier_key`, `part_key`, `plant_key`,
`receipt_date_key`, `received_qty`, `source_system`.
**Receipts on quarantined PO lines (found while building 5.7):** 14 SAP receipts belong to 12 PO lines
quarantined in Phase 3 for zero quantity. The goods arrived, so the receipts stay (ADR-018), but their PO
line isn't in `fact_po_line`: `po_line_key` is **NULL** (not a key that points nowhere) and supplier, part
and plant keys are `-1`. Same pattern as `fact_inspection`.

**Tests:** 3,931 rows (2,283 + 1,648); key unique; every **non-NULL** `po_line_key` exists in `fact_po_line`;
exactly **14** rows have a NULL `po_line_key`, all SAP, all on manifest `zero_quantity` lines.

### 5.8 `fact_inspection.sql`
From `silver.qms_inspections` joined to `silver.inspection_links`: `inspection_key = xxhash64(inspection_id)`,
`inspection_id`, `supplier_key` (via `supplier_id`; `-1` when NULL), `part_key`, `plant_key`
(from `plant_code`), `po_line_key` (when linked: same formula as 5.6 with `source_system`, `po_number`,
`po_line_key` from the links), `inspection_date_key`, `qty_inspected`, `qty_rejected`, `result`,
`defect_code`, `link_method`.
**Tests:** 1,899 rows; key unique; `supplier_key = -1` for 9 rows (6 quarantined + 2 unresolved +
1 vendor not in master); every non-NULL `po_line_key` exists in `fact_po_line`.

### 5.9 Run in Databricks
Run `05_gold_build` twice (identical counts), then the acceptance queries below.

---

## 5. Acceptance criteria
- [ ] `pytest -q` passes, none of the gold tests skipped.
- [ ] All 7 gold tables in Databricks with Section 1 counts; two runs identical.
- [ ] Query: OTD by supplier shows the three degrading suppliers' drop (screenshot for the PR).
- [ ] Query: past-due backlog by plant and supplier (175 lines).
- [ ] You can explain every line of every SQL file (the post-project study round rewrites the key ones from scratch).
