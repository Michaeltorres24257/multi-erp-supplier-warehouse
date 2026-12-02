# Phase 3 Walkthrough: Silver (clean, type, standardize, quarantine)

**Status:** ✅ Built, tested (180 tests, Windows and Linux) and run twice in Databricks.
**Goal of this doc:** explain every silver module, the data quality design, and the real problems
found while building it.

---

## 1. What it does, in one paragraph
Silver turns bronze's raw text into **one typed row per business entity**, in canonical units
(EA/LB/FT) and USD, with every source quirk handled: SAP's empty dates, price units, metric units
and movement types; Oracle's nested lines, repeated PO versions and time-zone offsets; the
spreadsheet's date formats, spellings and blank rows. Every bronze row lands in **exactly one
place**: silver (possibly with a warning) or quarantine (with the rule it failed and why).

## 2. Results (seed 42)

| Silver table | Rows | Quarantined | Warnings |
|---|---|---|---|
| `sap_po_lines` | 2,274 | 15 zero quantity | 27 missing promised date, 3 unknown supplier |
| `sap_goods_movements` | 2,423 | 36 duplicate rows | |
| `sap_receipts` (net of reversals) | 2,283 | n/a | |
| `oracle_po_lines` | 1,664 | 72 lines = 26 superseded PO versions | |
| `oracle_receiving_transactions` | 1,697 | 5 received before PO existed | |
| `qms_inspections` | 1,899 | 3 blank, 2 duplicate, 4 rejected > inspected | |
| reference + master (6 tables) | 9 / 63 / 3 / 44 / 290 / 38 / 219 | 0 | |

- **Conservation:** input = silver + quarantine for all 5 quarantining steps (137 rows quarantined).
- **Truth:** SAP net receipts (2,283), Oracle PO lines (1,664), Oracle receipts (1,648) and QMS
  inspections (1,899) match the simulation's truth **exactly**. SAP prices match within SAP's own
  rounding bound.
- **Databricks:** two runs, identical rule results (9 non-zero rules each), quarantine still 15 rows
  after the second run (idempotent).

## 3. The flow
```
bronze (one extract date)
  → reference: units, FX, steward overrides          (silver_reference.py)
  → master: SAP/Oracle suppliers and parts           (silver_master.py)
  → SAP PO lines → goods movements → net receipts    (silver_sap.py)
  → Oracle PO lines → receiving transactions         (silver_oracle.py)
  → QMS inspections                                  (silver_qms.py)
build_silver() runs all of it in order               (silver_build.py)
notebook 03 writes silver + quarantine + rule_results, then reads back and checks conservation
```

## 4. File by file

### `lakeview/dq.py`: the data quality framework
- `Rule(name, severity, condition, reason)`: a condition that is **true when the row fails**.
- `apply_rules`: REJECT → quarantine with `_dq_rule` (first failure), `_dq_reason`, `_dq_failed_rules`
  (all failures); WARN → stays, listed in `_dq_warnings`. `coalesce(condition, False)`: a NULL never
  fails by accident, so every rule states explicitly whether NULL counts (e.g. "NULL or ≤ 0").
- `split_duplicates`: `row_number()` over a **complete** ordering, so the same row is always kept.
- `rule_results`: counts from the arrays **stored on the rows**, in one aggregation pass; zero-count
  rules are listed, so "passed" is explicit.

### `lakeview/parsing.py`: every conversion in one tested place
`sap_date`, `oracle_local_date`, `oracle_timestamp`, `qms_date`, `iso_date`, `to_double`, `to_int`,
`to_long`, `clean_text`. All are ANSI-safe: `try_to_timestamp` and `try_cast` return NULL instead of
crashing; a rule decides what the NULL means.

### `silver_reference.py`, `silver_master.py`
Typed reference tables; suppliers and parts per ERP. All lookups are **left joins**, so an unknown
material group or unit shows up as NULL rather than a vanished row.

### `silver_sap.py`
- **PO lines:** `ordered_qty = MENGE × factor`; `unit_price = try_divide(try_divide(NETPR, PEINH), factor)`;
  USD at the **PO month's** rate. 7 rules (4 REJECT before 2 WARN, causes before symptoms).
- **Goods movements:** duplicate documents quarantined; movement types 101/102/122 categorized.
- **Receipts:** Σ101 − Σ102 per PO line and day; fully reversed days dropped; returns (122) **not**
  subtracted (a quality event, not delivery timing, per ADR-012).

### `silver_oracle.py`
- **PO lines:** explode nested lines **first**, then keep the latest version per line by parsed
  `last_update_date` (ordering is the one place parsed timestamps belong).
- **Receiving:** joined to the **clean** PO lines; a RECEIVE strictly before the PO date is rejected;
  same-day receipts and returns are allowed.

### `silver_qms.py`
Order matters: blank rows → duplicates → typing → rules. Plant and result spellings are mapped with
an explicit `when` chain; an unknown spelling is **rejected, never guessed**.

### `silver_build.py` + `notebooks/03_silver_build.py`
`build_silver` builds everything in dependency order (tested locally); the notebook filters inputs to
one date, writes, appends rule results, reads counts **back from the tables**, and raises only after
everything is written.

## 5. What went wrong, and how it was caught

| # | Problem | How it was caught | Fix |
|---|---|---|---|
| 1 | `try_to_date` doesn't exist in open-source Spark 4.0 | Prototype before the spec | `try_to_timestamp` |
| 2 | `to_date('00000000')` crashes in ANSI mode | Prototype | Safe parsers return NULL |
| 3 | **A 22:30 Central receipt became the next day** when converted to UTC first; no count would catch it (generated times all end before 18:00) | Prototype with a chosen test value | Plant-local date from the text (ADR-019) |
| 4 | Two-digit year `99` parses as 2099 | Prototype | Documented limitation and test |
| 5 | SAP prices off by up to 1.6% from truth | Prototype; **worked out why** before setting a tolerance | Tolerance = SAP's 2-decimal rounding bound (ADR-020) |
| 6 | **Division by zero crashes the whole job** in ANSI mode, even for decimals | Code review: "what if PEINH is 0?" | `try_divide` + `invalid_price` rule |
| 7 | Joins on business keys would **double rows** if two extract dates were loaded | Code review | Notebook filters to one date |
| 8 | A test forced the quantity rule to be special-cased | Code review | Unit rule catches factor ≤ 0; causes listed first |
| 9 | IDs parsed as 32-bit ints would silently become NULL above 2.1 billion | Code review | `to_long` + a test with 3,000,000,000 |
| 10 | An Oracle parser used on a non-Oracle file | Code review (readability) | `iso_date` |
| 11 | A scratch probe file almost got committed | `git status` before commit | Rule in `docs/conventions.md` |
| 12 | `sap_receipts` dropped `_extract_date`, which would break the Databricks write | Code review before Databricks | Group by `_extract_date` too |
| 13 | A dictionary lookup on an unknown key can raise in ANSI mode | Code review | `when` chain |
| 14 | Delta rejects case-insensitive duplicate column names | Checked all 18 output schemas locally **before** the Databricks run | Nothing to fix; confirmed safe |

Patterns:
- **Prototype first:** five problems (1–5) were found before any spec was written.
- **Ask "what if" in review:** zero divisor, two dates, huge IDs (6, 7, 9).
- **Silent failures are the dangerous ones:** 3, 5, 6, 7, 9 and 12 would all have run without
  errors, or failed far from their cause.
- **A rule should name the root cause** (8).

## 7. Facts worth memorizing
- 13 silver tables · 5 quarantine tables · 26 rules · 137 quarantined rows · 180 tests
- Exact truth matches: 2,283 SAP receipts, 1,664 Oracle lines, 1,648 Oracle receipts, 1,899 inspections
- Rule counts: 15 · 27 · 3 · 36 · 72 · 5 · 3 · 2 · 4
