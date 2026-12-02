# Phase 3 Spec: Silver (clean, type, standardize, quarantine)

**Status:** 📋 Ready to build
**Branch:** `phase-3-silver`
**Read first:** `docs/conventions.md`, `docs/source_systems.md`, `docs/decisions.md` (ADR-009, ADR-012, ADR-017 to ADR-020)
**Proves (job posting):** SQL/PySpark transformation, data quality, root cause analysis, ERP data knowledge

---

## 1. Goal
Turn bronze (raw strings, as received) into **silver**: one clean, typed row per business entity,
in **canonical units (EA/LB/FT) and USD**, with every SAP/Oracle/spreadsheet quirk handled.

Every bronze row ends up in exactly one place:
- **silver**, if it's valid (possibly with *warnings*), or
- a **quarantine** table, with the rule it failed and why.

> **Row conservation:** for every silver build step, `input rows = silver rows + quarantined rows`.
> Nothing disappears silently. This is the central test of the phase (ADR-017).

Phase 3 does **not** match suppliers or parts *across* ERPs, or map commodities to one list.
That's Phase 4. Each silver table here describes **one** source system.

## 2. Verified platform facts (tested against PySpark 4.0.5 before writing this spec)

| Fact | Consequence |
|---|---|
| `try_to_date` **does not exist** in open-source Spark 4.0 (only in Databricks) | Use `F.to_date(F.try_to_timestamp(col, F.lit(fmt)))` everywhere |
| `to_date('00000000','yyyyMMdd')` **raises** in ANSI mode | `try_to_timestamp` returns NULL for it, as needed for SAP empty dates |
| `col.cast("double")` on `'abc'` **raises** in ANSI mode | Use `F.col(c).try_cast("double")` (exists in 4.0) |
| `to_date(to_timestamp("2025-05-29T22:30:00-06:00"))` = **2025-05-30** in a UTC session | Plant-local date must be read from the text: `to_date(substring(c, 1, 10))` (ADR-019) |
| QMS formats `MM/dd/yyyy`, `yyyy-MM-dd`, `dd-MMM-yy` all parse with `try_to_timestamp`; impossible dates → NULL | `coalesce` of three `try_to_timestamp`s |
| Two-digit years: `'03-Aug-99'` → **2099**-08-03 | Known limitation; fine for this data (years 25–26). Document it |
| SAP `NETPR` has 2 decimals per `PEINH` units | Converted price error ≤ `0.005 / (PEINH × factor)`; verified max = exactly that bound |
| `x / 0.0` **raises `DIVIDE_BY_ZERO`** in ANSI mode, even for doubles (found in the 4.4 review) | Every division uses `F.try_divide(a, b)` (NULL on a zero divisor), and a REJECT rule catches the resulting NULL price |

---

## 3. Silver tables and verified row counts (seed 42)

| Silver table (`lakeview.silver.*`) | From bronze | Grain | Rows | Quarantined |
|---|---|---|---|---|
| `ref_uom_conversions` | ref_uom_conversions | source system + unit | 9 | 0 |
| `ref_fx_rates` | ref_fx_rates | month + currency | 63 | 0 |
| `ref_supplier_xref_overrides` | ref_supplier_xref_overrides | Oracle vendor | 3 | 0 |
| `sap_suppliers` | sap_lfa1 | vendor | 44 | 0 |
| `sap_parts` | sap_mara + sap_t023t | material | 290 | 0 |
| `sap_po_lines` | sap_ekpo + sap_ekko | PO line | **2,274** | **15** (zero qty) |
| `sap_goods_movements` | sap_mseg | material document line | **2,423** | **36** (duplicates) |
| `sap_receipts` | sap_goods_movements | PO line + posting date (net) | **2,283** | n/a (derived) |
| `oracle_suppliers` | oracle_ap_suppliers | vendor | 38 | 0 |
| `oracle_parts` | oracle_items | item | 219 | 0 |
| `oracle_po_lines` | oracle_purchase_orders (exploded) | PO line | **1,664** | **72** lines = 26 old PO versions |
| `oracle_receiving_transactions` | oracle_rcv_transactions | transaction | **1,697** | **5** (receipt before PO) |
| `qms_inspections` | qms_inspections | inspection | **1,899** | **9** (3 blank, 2 duplicate, 4 rejected > inspected) |

Warnings (row stays in silver, flagged in `_dq_warnings`):
`sap_po_lines`: **27** missing promised date, **3** unknown supplier (orphan vendor).

Truth checks (verified with the prototype):
- `sap_receipts` matches `_truth/receipts.csv` (system A) **exactly**: 2,283 rows, 0 mismatches.
- `oracle_po_lines` matches `_truth/po_lines.csv` (system B) **exactly**: 1,664 rows, 0 mismatches.

---

## 4. Build sections (one at a time, in order)

### 4.1 `lakeview/dq.py`: the data quality framework
```python
Severity = Literal["REJECT", "WARN"]

@dataclass(frozen=True)
class Rule:
    name: str          # e.g. "sap_po_zero_quantity"
    severity: Severity
    condition: Column  # TRUE means the row FAILS the rule
    reason: str        # plain-English explanation stored with the row
```
```python
def apply_rules(df, rules) -> tuple[DataFrame, DataFrame]
```
- A row fails a rule when `coalesce(condition, False)` is true (a NULL condition is not a failure).
- **REJECT:** the row goes to the quarantine DataFrame. Add `_dq_rule` (the **first** failing REJECT
  rule, in list order), `_dq_reason`, and `_dq_failed_rules` (array of **all** failing REJECT rules).
- **WARN:** the row stays in the clean DataFrame; `_dq_warnings` = array of failing WARN rule names
  (empty array if none). Rejected rows don't get `_dq_warnings`.
- Returns `(clean_df, quarantine_df)`.

```python
def split_duplicates(df, keys: list[str], order_by: list[Column], rule_name: str, reason: str)
    -> tuple[DataFrame, DataFrame]
```
- Within each group of `keys`, keep row number 1 by `order_by`; all other rows go to the second
  DataFrame with `_dq_rule = rule_name`, `_dq_reason = reason`, `_dq_failed_rules = [rule_name]`.
- `order_by` must make the choice **deterministic** (same input → same kept row, every run).

```python
def rule_results(clean_df, quarantine_df, table: str, rules, extra_rule_names=()) -> DataFrame
```
- One row per rule: `table_name, rule_name, severity, failed_rows`, counted in **one** aggregation
  pass (REJECT counts from `_dq_failed_rules` in quarantine; WARN counts from `_dq_warnings` in clean).
  `extra_rule_names` covers duplicate rules from `split_duplicates`.

**Tests (`tests/test_dq.py`):** tiny hand-built DataFrames for: REJECT moves the row; WARN keeps it
and flags it; a row failing two REJECT rules gets the first as `_dq_rule` and both in
`_dq_failed_rules`; NULL condition doesn't fail; `split_duplicates` keeps a deterministic row;
`rule_results` counts; **conservation** (`clean + quarantine == input`).

### 4.2 `lakeview/parsing.py`: safe parsers (one place, fully tested)
| Function | Behavior |
|---|---|
| `sap_date(col)` | `yyyyMMdd` → DATE; `'00000000'`, blank, invalid → NULL |
| `oracle_local_date(col)` | ISO timestamp with offset → **plant-local** DATE from the first 10 characters |
| `oracle_timestamp(col)` | ISO timestamp → TIMESTAMP (an instant; use only for **ordering**, never for dates) |
| `qms_date(col)` | `MM/dd/yyyy`, `yyyy-MM-dd`, `dd-MMM-yy` → DATE; else NULL |
| `to_double(col)`, `to_int(col)` | `try_cast`; invalid → NULL |
| `clean_text(col)` | `trim`; empty string → NULL |

**Tests (`tests/test_parsing.py`):** every row of the Section 2 table, including
`"2025-05-29T22:30:00-06:00"` → **2025-05-29** (and a comment showing why `to_date(to_timestamp(...))`
would give 2025-05-30).

### 4.3 Reference and master data → `lakeview/silver_reference.py`, `lakeview/silver_master.py`
- `ref_uom_conversions`: `multiply_by` → DOUBLE. `ref_fx_rates`: `usd_per_unit` → DOUBLE,
  `rate_month` stays `'YYYY-MM'` text. `ref_supplier_xref_overrides`: `oracle_vendor_id` → BIGINT,
  `approved_on` → DATE.
- `sap_suppliers`: `lifnr` (string, keep zeros), `supplier_name` (`clean_text(name1)`), `country`,
  `city`, `created_date` (`sap_date(erdat)`).
- `sap_parts`: `matnr`, `description` (maktx), `material_group` (matkl), `material_group_name`
  (t023t `wgbez`, left join), `source_uom` (meins), `canonical_uom` (join SAP UOM ref),
  `mfr_part_number` (mfrpn).
- `oracle_suppliers`: `vendor_id`, `supplier_number` (segment1, string), `supplier_name`, `country`,
  `city`, `created_date` (`oracle_local_date`).
- `oracle_parts`: `item_id`, `item_number` (segment1), `description`, `item_category`,
  `source_uom` (primary_uom_code), `canonical_uom` (join ORACLE UOM ref), `mfr_part_number` (attribute1).
- All master tables keep `_extract_date`.

### 4.4 `sap_po_lines` → `lakeview/silver_sap.py`
1. `ekpo` **left join** `ekko` on `ebeln` (header fields: `lifnr`, `bedat`, `waers`).
2. Join SAP UOM ref on `meins` → `factor`, `canonical_uom`.
3. Columns: `po_number` (ebeln), `po_line` (ebelp, keep `'00010'` text), `lifnr`, `matnr`, `plant` (werks),
   `po_date` (`sap_date(bedat)`), `currency` (waers), `ordered_qty` = `to_double(menge) × factor`,
   `canonical_uom`, `unit_price` (PO currency, per canonical unit) = `try_divide(try_divide(to_double(netpr), to_double(peinh)), factor)`
   (plain `/` would crash the whole job on a single `PEINH` of 0),
   `usd_per_unit` (fx join on `date_format(po_date,'yyyy-MM')` + currency), `unit_price_usd`,
   `promised_date` (`sap_date(eindt)`), `is_cancelled` (`loekz = 'L'`), `_extract_date`.
4. Rules:

| Rule | Severity | Fails when | Expected |
|---|---|---|---|
| `sap_po_missing_header` | REJECT | no matching `ekko` row | 0 |
| `sap_po_unknown_uom` | REJECT | `factor` NULL or ≤ 0 (missing or invalid unit) | 0 |
| `sap_po_zero_quantity` | REJECT | `ordered_qty` NULL or ≤ 0 | **15** |
| `sap_po_missing_fx_rate` | REJECT | `usd_per_unit` is NULL | 0 |
| `sap_po_invalid_price` | REJECT | `unit_price` NULL or < 0 (blank `NETPR`, or `PEINH`/factor of 0 via `try_divide`) | 0 |
| `sap_po_missing_promised_date` | WARN | `promised_date` is NULL | **27** |
| `sap_po_unknown_supplier` | WARN | `lifnr` not in `sap_suppliers` | **3** |

`sap_po_unknown_supplier` is a WARN, not a REJECT: dropping a real PO would understate spend.
Phase 5 maps it to an "Unknown supplier" dimension row (ADR-018).

### 4.5 `sap_goods_movements` and `sap_receipts` → `lakeview/silver_sap.py`
1. `split_duplicates` on `(mblnr, mjahr, zeile)`, ordered by `_source_file` then all business
   columns → 36 to quarantine, rule `sap_mseg_duplicate_row`.
2. Columns: `material_doc` (mblnr), `doc_year`, `doc_line`, `movement_type` (bwart), `movement_category`
   (`101` RECEIPT, `102` RECEIPT_REVERSAL, `122` RETURN_TO_VENDOR), `po_number`, `po_line`, `matnr`, `plant`,
   `quantity` (canonical, via UOM ref), `canonical_uom`, `posting_date` (`sap_date(budat)`), `_extract_date`.
3. Rules: `sap_mseg_unknown_movement_type` (REJECT, not 101/102/122): 0; `sap_mseg_unknown_uom`
   (REJECT): 0; `sap_mseg_missing_posting_date` (REJECT): 0.
4. `sap_receipts` (derived, no quarantine): from RECEIPT and RECEIPT_REVERSAL rows, group by
   `po_number, po_line, posting_date`, `net_quantity = Σ101 − Σ102`; **drop groups that net to 0**
   (a receipt fully reversed and not re-posted). Rename `posting_date` → `receipt_date`.
   Expected **2,283** rows. Returns (122) are **not** subtracted (ADR-012: returns are quality, not delivery timing).

### 4.6 `oracle_po_lines` → `lakeview/silver_oracle.py`
1. **Explode first**, so all checks are at line grain: one row per (header version × line), carrying
   header fields. 1,736 rows.
2. `split_duplicates` keyed on `(po_header_id, po_line_id)`, ordered by
   `oracle_timestamp(last_update_date)` **descending** → keeps the latest version. 72 rows quarantined
   (26 distinct `po_header_id`s, matching the manifest), rule `oracle_po_superseded_version`.
3. Columns: `po_header_id`, `po_number` (segment1), `po_line_id`, `line_number`, `vendor_id`, `item_id`,
   `po_date` (`oracle_local_date(creation_date)`), `currency`, `ordered_qty` (× factor from ORACLE UOM ref
   on `unit_meas_lookup_code`), `canonical_uom`, `unit_price` (÷ factor), `usd_per_unit`, `unit_price_usd`,
   `promised_date` (`oracle_local_date`), `is_cancelled` (`cancel_flag = 'Y'`), `authorization_status`, `_extract_date`.
4. Rules: `oracle_po_unknown_uom` (factor NULL or ≤ 0), `oracle_po_zero_quantity`, `oracle_po_missing_fx_rate`, `oracle_po_invalid_price`
   (all REJECT, 0 each). `unit_price` = `try_divide(unit_price, factor)` (never plain `/`).

### 4.7 `oracle_receiving_transactions` → `lakeview/silver_oracle.py`
1. Join the **silver** `oracle_po_lines` (latest version) on `po_line_id` for `po_date`.
2. Columns: `transaction_id`, `transaction_type` (RECEIVE / RETURN TO VENDOR), `po_header_id`, `po_line_id`,
   `quantity` (canonical), `canonical_uom`, `transaction_date` (`oracle_local_date`), `_extract_date`.
3. Rules: `oracle_rcv_before_po_date` (REJECT, RECEIVE with `transaction_date < po_date`): **5**, keys
   = manifest `receipt_before_po`; `oracle_rcv_unknown_po_line` (REJECT): 0; `oracle_rcv_unknown_uom` (REJECT): 0.

### 4.8 `qms_inspections` → `lakeview/silver_qms.py`
Order matters:
1. **Blank rows** (all business columns NULL/empty) → REJECT `qms_blank_row`: **3**.
2. `split_duplicates` on `inspection_id` (deterministic order by all business columns) →
   `qms_duplicate_inspection_id`: **2**. (The copies differ only in `notes`.)
3. Columns: `inspection_id`, `inspection_date` (`qms_date`), `supplier_text` (raw typed name, trimmed;
   matched in Phase 4), `po_number` (`clean_text`), `part_ref` (`clean_text`), `plant_code` (mapped),
   `qty_inspected`, `qty_rejected` (`to_int`), `result` (mapped), `defect_code`, `inspector`, `notes`, `_extract_date`.
4. Mappings (put both in a small dict in code, with a comment that unmapped values are rejected, not guessed):
   - Plant: `East`, `East Plant`, `NF`, `Plant 1000` → `1000`; `West`, `West Plant`, `Wichita`, `Plant 204` → `204`.
   - Result (case-insensitive): `pass`, `accepted` → PASS; `conditional`, `cond. accept`, `uai` → CONDITIONAL;
     `fail`, `rejected`, `reject` → FAIL.
5. Rules (REJECT): `qms_unparseable_date`: 0; `qms_unknown_plant`: 0; `qms_unknown_result`: 0;
   `qms_invalid_quantity` (NULL or negative): 0; `qms_rejected_exceeds_inspected`: **4**.

### 4.9 `lakeview/silver_build.py`: build everything, in order, tested end to end
Sections 4.4–4.8 each tested one builder. This section adds **one pure function** that builds the
whole silver layer in dependency order, so the notebook makes a single call and **the build order
itself is tested locally**, not discovered in Databricks.

```python
@dataclass(frozen=True)
class SilverBuild:
    tables: dict[str, DataFrame]        # 13 silver tables, keyed by silver table name
    quarantine: dict[str, DataFrame]    # the 5 tables that have REJECT rules
    inputs: dict[str, DataFrame]        # the frame that ENTERED each of those 5 steps
    rule_results: DataFrame             # every table's rule_results, unioned

def build_silver(bronze: dict[str, DataFrame]) -> SilverBuild
def conservation_report(build: SilverBuild) -> list[dict]
    # per quarantining table: table_name, input_rows, clean_rows, quarantined_rows, balanced
```
- Order: reference → master → `sap_po_lines` → `sap_goods_movements` → `sap_receipts`
  → `oracle_po_lines` → `oracle_receiving_transactions` (uses the clean Oracle PO lines) → `qms_inspections`.
- `inputs["oracle_po_lines"]` is the **exploded** frame (1,736 rows), so make the explode helper
  public (`explode_oracle_po_lines`). Other inputs are the bronze tables.
- `rule_results` table names are the silver table names (e.g. `sap_po_lines`).
- No I/O, no `_truth/`, no date filtering (the notebook filters inputs to one date first).

**Tests (`tests/test_silver_build.py`)**, built once per session from the `bronze` fixture:
1. All 13 tables exist with the Section 3 counts; the 5 quarantine frames have 15, 36, 72, 5, 9 rows.
2. `conservation_report`: every table `balanced`, inputs 2,289 / 2,459 / 1,736 / 1,702 / 1,908.
3. `rule_results`: one row per rule (26 rules), non-zero exactly for: `sap_po_zero_quantity` 15,
   `sap_po_missing_promised_date` 27, `sap_po_unknown_supplier` 3, `sap_mseg_duplicate_row` 36,
   `oracle_po_superseded_version` 72, `oracle_rcv_before_po_date` 5, `qms_blank_row` 3,
   `qms_duplicate_inspection_id` 2, `qms_rejected_exceeds_inspected` 4; every other rule 0.
4. Sum of REJECT `failed_rows` (137) equals total quarantined rows (137). This holds only because no
   row in this data fails two REJECT rules; the test says so in a comment.

### 4.10 Notebook and audit → `notebooks/03_silver_build.py` + setup
- `00_setup.sql`: add
  ```sql
  CREATE TABLE IF NOT EXISTS lakeview.dq.rule_results (
      table_name STRING, rule_name STRING, severity STRING,
      failed_rows BIGINT, extract_date DATE, checked_at TIMESTAMP);
  ```
  (Run that one statement once in your workspace, since the table is new.)
- Notebook (widget `extract_date`): read bronze tables for the date, call the `lakeview` functions,
  write each silver table (`replaceWhere` on `_extract_date`; reference tables full overwrite), write each
  quarantine DataFrame to `lakeview.dq.quarantine_<silver_table>` (`replaceWhere`), append
  `rule_results`, then **check conservation** per table and raise if it doesn't hold (after writing results).
- **Filter every bronze and silver input to the one `extract_date` before building.** The build
  functions join on business keys only (e.g. `ebeln`); if a table held two extract dates, every join
  would match twice and silently double rows. (Spotted in the 4.4 review.)
- No business logic in the notebook.

---

## 5. Acceptance criteria
- [ ] `pytest -q` passes locally (all Phase 1–3 tests).
- [ ] All silver tables exist with Section 3 counts; quarantine tables hold exactly the expected rows.
- [ ] `dq.rule_results` has one row per rule per table per run, matching Section 3.
- [ ] Running `03_silver_build` twice leaves every silver and quarantine count unchanged.
- [ ] Spot check: `SELECT * FROM lakeview.dq.quarantine_sap_po_lines` shows 15 rows, all
      `_dq_rule = 'sap_po_zero_quantity'`, with a readable `_dq_reason`.
- [ ] Spot check: an Oracle receipt at a late-evening timestamp keeps its local date.
- [ ] PR with screenshots of `rule_results` and one quarantine table.

---

## 6. Why these rules
- **REJECT vs WARN:** some problems make a row unusable (no quantity); others make it *incomplete
  but real* (no promised date: the PO exists and its spend counts; only on-time can't be measured).
  Dropping real business data is its own data quality failure.
- **Conservation:** "where did row X go?" always has an answer: silver, or quarantine with a reason.
- **Deterministic dedupe:** the same input must always keep the same row, or reruns change results.
- **Plant-local dates:** a timestamp is an instant; a business date is a calendar day *somewhere*.
  Converting to UTC first moves evening receipts to the next day and quietly breaks on-time delivery.
- **Parsers in one module:** every date in silver goes through one tested function per format.
- **Known-answer tests:** silver is checked against the simulation's truth, with tolerances derived
  from *how the source rounds*, not picked to make tests pass.
