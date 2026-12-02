# Phase 4 Spec: Conforming across ERPs (suppliers, parts, commodities, inspections)

**Status:** 📋 Ready to build
**Branch:** `phase-4-conform`
**Read first:** `docs/conventions.md`, `docs/source_systems.md`, `docs/decisions.md` (ADR-010, ADR-011, ADR-018, ADR-021 to ADR-023)
**Proves (job posting):** *"integration development that involves multiple disparate ERP and business systems"*, master data, data quality

---

## 1. Goal
SAP and Oracle describe the same suppliers and parts with different IDs, names, codes and spellings.
Phase 4 decides **which records are the same real thing**, without ever guessing:

| Output (`lakeview.silver.*`) | Grain | Rows (seed 42) |
|---|---|---|
| `conformed_suppliers` | one real supplier | **60** |
| `conformed_parts` | one manufacturer part number | **400** |
| `ref_commodity_crosswalk` | source system + category code | **16** |
| `inspection_links` | one clean QMS inspection | **1,899** |

Phase 5 (gold) builds `dim_supplier`, `dim_part` and the inspection fact from these.

## 2. Principles (ADR-021)
1. **Steward decisions first.** `ref_supplier_xref_overrides` is applied before any rule. A person's
   decision outranks an algorithm.
2. **Strongest evidence next.** For inspections, a PO number beats a typed supplier name.
3. **One-to-one or nothing.** If a rule finds 0 or 2+ candidates, it does not match. An ambiguous
   match is left unresolved and reported. **A missed match is fixable; a false merge silently
   corrupts every report about both companies.**
4. **Every result says how it was reached** (`match_method` / `link_method`).

## 3. Verified facts (prototype against seed 42 and the truth files)
- Suppliers: SAP 44, Oracle 38, truly shared 22. Rules: **16** exact canonical name + **3**
  truncation-aware; overrides: **3**; **0 false merges**; overrides never conflict with rule matches.
  13 SAP names are exactly 35 characters (the `NAME1` field width); 3 of them need the truncation rule.
- Parts: SAP 290, Oracle 219, shared manufacturer part numbers **109**, distinct **400**.
  No QMS `part_ref` maps to two different parts.
- Commodities: SAP groups and Oracle categories don't share names
  (`ELECTRICAL.COMPONENTS` = SAP *Electronics*, `RAW.METALS` = SAP *Bar Stock*). A mapping is required.
- Inspections (1,899 clean):
  - 1,705 have a PO number (930 SAP, 775 Oracle). **1,699** link to a clean PO line.
    **6** point at SAP lines quarantined for zero quantity in Phase 3.
    **1** links to a PO whose vendor isn't in the SAP vendor master (supplier unknown, ADR-018).
  - 194 have no PO number: **104** resolved because only one supplier sells that part at that plant;
    **88** resolved by name among that part's suppliers; **2** unresolved on purpose
    (`Oakridge Foundry` matches two companies selling that part; one name is a typo).
  - **0 wrong links** against truth. 50 of the 53 typo'd supplier names resolve through their PO number.

---

## 4. Build sections

### 4.1 `lakeview/matching.py`: name normalization (pure Spark expressions)
```python
SAP_NAME1_WIDTH = 35
LEGAL_SUFFIXES = ("INC", "INCORPORATED", "CORP", "CORPORATION", "CO", "COMPANY",
                  "LLC", "LTD", "LIMITED", "GMBH")

def canonical_name(col) -> Column
    # upper -> '&' becomes ' AND ' -> every non [A-Z0-9 ] char becomes a space
    # -> collapse spaces/trim -> strip ALL trailing legal suffix tokens -> trim. NULL/blank -> NULL.

def truncated_prefix(col) -> Column
    # For a SAP NAME1 exactly SAP_NAME1_WIDTH long: canonical form with the LAST token removed
    # (that token may be cut mid-word, e.g. "CORPORA"). Shorter names -> NULL (not truncated).
```
def starts_with_words(a, b) -> Column
    # TRUE when a == b, or a starts with b followed by a space (whole-word prefix).
    # "APEX BEARINGS SUPPLY" does NOT start with the words "APEX BEARING".

Do the normalization with `regexp_replace`/`upper`/`trim` (no Python UDFs, per `docs/conventions.md`).
Every "starts with" in Phase 4 uses `starts_with_words`, never a plain `startswith`: a partial-word
prefix could merge two different companies. (Verified: same counts as plain prefix on seed 42.)

**Tests (`tests/test_matching.py`):**
| Input | `canonical_name` |
|---|---|
| `Apex Precision Components, Inc.` | `APEX PRECISION COMPONENTS` |
| `APEX PRECISION COMPONENTS INC` | `APEX PRECISION COMPONENTS` |
| `Apex Precision Components Incorporated` | `APEX PRECISION COMPONENTS` |
| `Summit Bolt & Screw Industries Co.` | `SUMMIT BOLT AND SCREW INDUSTRIES` |
| `Summit Bolt and Screw Industries Co` | `SUMMIT BOLT AND SCREW INDUSTRIES` |
| `Stuttgart Seal Systems GmbH` | `STUTTGART SEAL SYSTEMS` |
| `''` / NULL | NULL |

`truncated_prefix("GREAT LAKES FASTENER SUPPLY CORPORA")` = `GREAT LAKES FASTENER SUPPLY` (35 chars);
`truncated_prefix("APEX BEARING INC")` = NULL. Also assert a DBA name (`LA Components`) does **not**
canonicalize to its legal name: rules can't solve that; the steward file does.
`starts_with_words`: `("APEX BEARING TECHNOLOGIES", "APEX BEARING")` → true;
`("APEX BEARINGS SUPPLY", "APEX BEARING")` → false; equal strings → true; NULL → false.

### 4.2 `lakeview/conform_suppliers.py`: `build_conformed_suppliers(sap_suppliers, oracle_suppliers, overrides)`
Order (each step only considers suppliers not matched by an earlier step):
1. **STEWARD_OVERRIDE:** join overrides on `oracle_vendor_id` and `sap_lifnr`. An override naming an
   unknown ID is not applied (count it in the match summary).
2. **NAME_EXACT:** `canonical_name(sap_name) = canonical_name(oracle_name)`, **one-to-one only**.
3. **NAME_TRUNCATED:** `truncated_prefix(sap_name)` is not NULL and
   `starts_with_words(canonical_name(oracle_name), truncated_prefix(sap_name))`, **one-to-one only**.
4. Remaining: **SAP_ONLY** / **ORACLE_ONLY**.

"One-to-one only": a candidate pair counts only if the SAP side has exactly one candidate **and**
the Oracle side has exactly one candidate in that step. Otherwise both stay unmatched.

Columns: `supplier_id` (**stable natural key**: `SAP-<lifnr>` if there's a SAP record, else
`ORA-<vendor_id>`; ADR-023), `sap_lifnr`, `oracle_vendor_id`, `supplier_name`, `sap_name`,
`oracle_name`, `country`, `city` (SAP first, else Oracle), `match_method`, `_extract_date`.
`supplier_name`: the Oracle name if the match was by name rule or Oracle-only (mixed case, never
truncated); otherwise the SAP name (override matches exist because the Oracle name is an abbreviation).

Also `def supplier_match_summary(conformed) -> DataFrame`: counts per `match_method`.

**Tests (`tests/test_conform_suppliers.py`):** 60 rows, unique `supplier_id`; methods
NAME_EXACT 16 / NAME_TRUNCATED 3 / STEWARD_OVERRIDE 3 / SAP_ONLY 22 / ORACLE_ONLY 16; every matched
(lifnr, vendor_id) pair equals a pair in `_truth/suppliers.csv` (**0 false merges**) and all 22 true
pairs are found; hand-built: one SAP name whose canonical form equals **two** Oracle names → no match
(both sides stay single-source); an override wins over a conflicting name match.

### 4.3 Commodities and `lakeview/conform_parts.py`
- Seed file **`lakeview/reference_data/commodity_crosswalk.csv`** (ADR-022), 16 rows:
  `source_system,source_code,commodity`. SAP rows map `material_group` (`FAST01`→`FASTENERS`,
  `BRNG01`→`BEARINGS`, `SEAL01`→`SEALS`, `ELEC01`→`ELECTRONICS`, `WIRE01`→`WIRE`, `CAST01`→`CASTINGS`,
  `RAW01`→`BAR_STOCK`, `HYD01`→`HYDRAULICS`); ORACLE rows map `item_category`
  (`HARDWARE.FASTENERS`, `MECHANICAL.BEARINGS`, `MECHANICAL.SEALS`, `ELECTRICAL.COMPONENTS`→`ELECTRONICS`,
  `ELECTRICAL.WIRE`, `MECHANICAL.CASTINGS`, `RAW.METALS`→`BAR_STOCK`, `FLUID.HYDRAULICS`).
- `load_commodity_crosswalk(spark) -> DataFrame`: read the CSV with Python's `csv` module from a path
  relative to the module file, then `spark.createDataFrame` (works locally and in a Databricks Git folder).
- `build_conformed_parts(sap_parts, oracle_parts, crosswalk)`: full outer join on `mfr_part_number`.
  Columns: `part_id` (= `mfr_part_number`), `description` (Oracle's if present, else SAP's: SAP's is
  upper case and cut at 40 characters), `commodity`, `canonical_uom`, `sap_matnr`, `oracle_item_id`,
  `oracle_item_number`, `in_sap`, `in_oracle`, `_dq_warnings` (`commodity_unmapped` if NULL,
  `commodity_conflict` if SAP and Oracle disagree, `uom_conflict` likewise), `_extract_date`.

**Tests (`tests/test_conform_parts.py`):** 400 rows, unique `part_id`; 109 in both; no warnings on
seed 42; commodity equals `_truth/parts.csv` commodity for all 400; hand-built conflict → warning.

### 4.4 `lakeview/conform_inspections.py`: `build_inspection_links(...)`
Inputs: silver `qms_inspections`, clean `sap_po_lines`, clean `oracle_po_lines`, the `sap_po_lines`
**quarantine** frame, `sap_parts`, `oracle_parts`, `conformed_suppliers`.

1. **part_id:** `part_ref` matches SAP `matnr` with leading zeros removed, **or** Oracle `item_number`,
   **or** a `mfr_part_number`. (Verified unambiguous; still guard: 2+ parts → treat as unmatched.)
2. **Source system** from `plant_code` (`1000` → SAP, `204` → ORACLE).
3. **PO_LINE:** `po_number` found in that system's clean PO lines **and** a line on that PO has this
   part → link `po_number`, `po_line_key` (SAP `po_line`; Oracle `po_line_id` as text), and the supplier
   from that line's vendor via `conformed_suppliers`. Vendor not in the master → `supplier_id` NULL,
   `link_note` "supplier not in vendor master".
4. **PO_LINE_QUARANTINED:** `po_number` + part found in the SAP **quarantine** → no supplier;
   `link_note` names the quarantine rule.
5. Otherwise (blank or unknown PO number): **sellers** = conformed suppliers with a clean PO line for
   this part in this system.
   - exactly one seller → **PART_SINGLE_SUPPLIER**
   - else `canonical_name(supplier_text)` and a seller's canonical SAP or Oracle name, where either
     `starts_with_words` the other, for **exactly one** seller → **PART_AND_NAME**
   - else **UNRESOLVED**, `link_note` = "ambiguous name: N candidates" or "no supplier match".

Columns: `inspection_id`, `supplier_id`, `part_id`, `source_system`, `po_number`, `po_line_key`,
`link_method`, `link_note`, `_extract_date`.

**Tests (`tests/test_conform_inspections.py`):** 1,899 rows, unique `inspection_id`; methods
PO_LINE 1,699 / PO_LINE_QUARANTINED 6 / PART_SINGLE_SUPPLIER 104 / PART_AND_NAME 88 / UNRESOLVED 2;
1 PO_LINE row has NULL supplier (vendor master); **truth:** every non-NULL `supplier_id` is the true
supplier of that inspection (via `_truth/inspections` → receipts → po_lines → suppliers, mapping truth
supplier ids to `supplier_id` through `sap_lifnr`/`oracle_vendor_id`): **0 wrong**; every PO_LINE row's
PO line is the true one; the 6 quarantined links are exactly inspections on manifest zero-quantity lines;
hand-built: two sellers whose names both start with the typed text → UNRESOLVED (no guess).

### 4.5 `lakeview/conform_build.py` + `notebooks/04_conform.py`
**Stage boundaries are table boundaries (ADR-024).** Found in the 4.4 review: joining the lazy silver
chain four ways ran the local driver out of memory while *planning*, but with inputs that look like
table reads, the same linking plans in 0.3 s (620-line plan) and runs in 4 s. So:

- `build_conformed(spark, silver: dict[str, DataFrame], sap_po_lines_quarantine: DataFrame) -> ConformedBuild`
  takes **plain DataFrames keyed by silver table name**, never a `SilverBuild`. In Databricks they are
  `spark.table(...)` reads filtered to one `_extract_date` (short lineage, like every stage so far).
  `ConformedBuild` (frozen dataclass): the 4 tables, `supplier_summary`, `inspection_summary`
  (count per `link_method`).
- **Tests:** add ONE session-scoped fixture to `tests/conftest.py`, `silver_tables`, that runs
  `build_silver` once from the `bronze` fixture and **materializes** every clean table and the
  `sap_po_lines` quarantine as short frames: `spark.createDataFrame(df.collect(), df.schema)`.
  `tests/test_conform_build.py` uses it and checks every Section 1/3 count, both summaries and the
  truth checks end to end. Existing conform test files may switch to this fixture (faster), with no
  assertion changes.
- **Notebook** (widget `extract_date`): read the silver tables and `lakeview.dq.quarantine_sap_po_lines`
  for the date, call `build_conformed`, write the 4 tables to `lakeview.silver` (`replaceWhere` on
  `_extract_date`; the crosswalk is a full overwrite), display both summaries, read back row counts,
  raise only after writing if any differs. No `.cache()` (not supported on serverless).

## 5. Acceptance criteria
- [ ] `pytest -q` passes (all phases).
- [ ] The four tables exist in Databricks with the Section 1 counts; two runs, identical results.
- [ ] Supplier summary: 16 / 3 / 3 / 22 / 16. Inspection summary: 1,699 / 6 / 104 / 88 / 2.
- [ ] Spot check: the 3 NAME_TRUNCATED suppliers, showing SAP's cut name beside Oracle's full name.
- [ ] PR with screenshots of both summaries.

## 6. Why these rules
- **False merges are worse than misses.** Two companies merged into one corrupts spend, delivery and
  quality for both, silently. An unmatched supplier shows up in a report where someone can fix it.
- **Humans outrank rules.** The steward file encodes knowledge no algorithm has (DBA names).
- **Strongest evidence first.** A PO number is a system key; a typed name is a human's memory.
- **Truncation awareness** comes from knowing the source: SAP `NAME1` is 35 characters.
- **Mappings that can't be derived are data.** No rule turns `RAW.METALS` into *Bar Stock*; a reviewed
  file does, in version control where changes get code review.
- **Stable keys.** `SAP-0000100637` is the same on every run; a row number isn't.
