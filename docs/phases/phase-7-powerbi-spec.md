# Phase 7 Spec: Power BI Supplier Scorecard, DQ Page and Paginated Report

**Status:** ✅ Done. See the [walkthrough](phase-7-walkthrough.md) for results, the design pass and what changed
(ADR-032 schema evolution, ADR-033 on-time definition, 3-sigma trend).
**Branch:** `phase-7-powerbi`
**Proves (job posting):** *Power BI / SSRS reporting*, data modeling for BI, data quality reporting

---

## 1. Goal
Business users can answer the three questions from the README without SQL:
**who delivers on time and who is getting worse, what is past due, and who has quality problems**, and
the data team can see **whether the data behind it is healthy**. Every number on the report must match
the gold SQL exactly (section 5).

```
Databricks SQL warehouse ── Import ──► Power BI semantic model (star, DAX measures)
   gold.dim_* / gold.fact_*                ├─ Report: Scorecard · Supplier detail · Data quality
   gold.dq_rule_summary / dq_load_summary  └─ Paginated report (Report Builder): Past-due lines by supplier → PDF
```

## 2. Design decisions (ADR-031)
- **Import mode, not DirectQuery.** About 10,000 fact rows: Import is fast, needs no running warehouse
  while people use the report, and supports every DAX feature. DirectQuery is for data too big or too
  fresh to copy; neither applies.
- **Power BI Project format (`.pbip`), not `.pbix`.** `.pbix` is a binary zip; `.pbip` saves the model as
  text (TMDL) and the report as JSON, so measures and relationships are reviewed in PRs like code.
- **The workspace host and warehouse path never reach Git.** They are Power Query parameters; a Git
  *clean filter* replaces their values with placeholders on every commit, and a pre-commit check blocks
  any `cloud.databricks.com` or `dapi` string (7.3).
- **A separate Databricks token for Power BI** (`powerbi-lakeview`, 90 days), so ADF's and Power BI's
  access can be revoked independently.
- **Supplier names are fixed in the pipeline, not in Power BI.** Display logic in DAX or Power Query
  would be invisible to every other consumer; one tested column in gold serves all of them.
- **DQ tables are append-only; the report reads "latest run" gold models.** `dq.rule_results` and
  `dq.load_audit` get new rows on every run (6 successful runs so far), so summing them directly would
  multiply every count.

## 3. Verified facts
**Step 7.0 (in your accounts):** Serverless Starter Warehouse (2X-Small, auto stop after 10 min); token
`powerbi-lakeview`; Power BI Desktop imports from `lakeview.gold` with the Databricks connector; PBIP
save is available; Power BI **Pro** license (workspaces, sharing and paginated reports in the Service);
Power BI Report Builder installed. The Navigator shows the 64-bit hash keys as `7.35E+18`: 7.4 must
confirm they load as **whole numbers**, because a decimal type keeps only ~15 significant digits and could
merge different keys without an error.

**Prototyped against `_truth/suppliers.csv`:**
- 44 suppliers get their name from SAP (22 SAP-only, plus matched ones). SAP stores `NAME1` in upper case,
  cut at 35 characters (e.g. `BLUEWATER SENSOR TECHNOLOGIES INCOR`).
- The display rule in 7.1 gives the **exact legal name for 39 of 44**. The other 5 can't be recovered from
  SAP because the information isn't there (e.g. `RIVERSIDE FLUID POWER TECHNOLOGIES` is 34 characters:
  the "Inc." was cut off completely). That's reported, not hidden.
- Known answers from Phase 5 (seed 42, as of 2026-11-20): OTD **69.8%** (2,359 / 3,379), **175** past due,
  ordered spend **$57,534,477.68**, 137 rejected rows; degrading suppliers before/after 2026-05-24:
  Liberty Alloys 79.4 → 47.8, Lakeland Wire & Cable 74.6 → 48.2, Oakridge Foundry Systems 78.7 → 57.1.

---

## 4. Steps

### 7.0 Verify the assumptions (≈ 20 min)
1. **SQL warehouse:** Databricks → SQL Warehouses. Is there one (Free Edition: "Serverless Starter
   Warehouse")? Open it → **Connection details**: note *Server hostname* and *HTTP path* (not in chat).
2. **Token:** Settings → Developer → Access tokens → `powerbi-lakeview`, 90 days.
3. **Desktop connects:** Get data → **Databricks** → hostname + HTTP path → Import → Personal Access Token
   → the navigator lists `lakeview` → `gold` → preview `fact_po_line`. Cancel (no model yet).
4. **PBIP:** File → Save as → can you choose **Power BI project (*.pbip)**? If not: Options → Preview
   features → enable it.
5. **Service license:** app.powerbi.com → profile icon → what license does it show (Free, Pro, PPU)?
   This decides where we publish and whether the paginated report can go to the Service (7.8).
6. **Power BI Report Builder** installed (free download from Microsoft).

If 1 or 3 fails, stop and report: the fallback is a Databricks SQL dashboard, documented as an ADR.

### 7.1 Supplier display names
- `lakeview/`: a Spark column function `supplier_display_name(name)`:
  - names that aren't all upper case (Oracle spellings) are returned unchanged;
  - words are title-cased; `&` kept; legal forms mapped: CORPORATION→Corporation, CORP→Corp.,
    INCORPORATED→Incorporated, INC→Inc., COMPANY→Company, CO→Co., LLC, LTD→Ltd, LIMITED→Limited, GMBH→GmbH;
  - if the name is exactly 35 characters (cut by SAP) and its last word is not a whole legal form, the
    last word is completed when **exactly one** legal form starts with it (INCOR→Incorporated, LL→LLC,
    G→GmbH, CORPORA→Corporation); otherwise it keeps the fragment and appends `…`.
- `conformed_suppliers` gets `display_name`; `supplier_name` stays as is (lineage).
- `sql/gold/dim_supplier.sql` exposes `supplier_display_name` (Unknown member: `Unknown supplier`).
- Tests: the examples above; Oracle names unchanged; **known answer: 39 of the 44 SAP-named suppliers
  equal `legal_name` in `_truth/suppliers.csv`, and no display name is all upper case.**

### 7.2 DQ "latest run" gold models
- `sql/gold/dq_rule_summary.sql`: one row per (`table_name`, `rule_name`, `extract_date`) from
  `dq.rule_results`, keeping the latest `checked_at` (a `ROW_NUMBER` window, not a correlated subquery).
- `sql/gold/dq_load_summary.sql`: one row per (`table_name`, `extract_date`) from `dq.load_audit`, latest
  `checked_at`, with `file_rows`, `expected_rows`, `loaded_rows`, `status`.
- Registered in `GOLD_MODELS`; tests with hand-built tables holding **two runs**: only the second is kept.
- Then: PR → merge → **run the ADF pipeline** (Trigger now, defaults) so gold has the new columns and tables.

### 7.3 Keep the workspace out of Git
- `.gitattributes`: `powerbi/**/*.tmdl filter=dbhost`.
- `scripts/setup_git_filters.sh`: configures the clean filter (replaces `dbc-…cloud.databricks.com` with
  `<workspace-host>` and `/sql/1.0/warehouses/<id>` with `/sql/1.0/warehouses/<warehouse-id>`) and
  installs a pre-commit hook running `scripts/check_no_secrets.sh` (blocks staged `cloud.databricks.com`
  or `dapi[0-9a-f]`). `.gitignore`: `powerbi/**/.pbi/localSettings.json`, `powerbi/**/.pbi/cache.abf`.
- Tests: the clean filter turns a sample `expressions.tmdl` into placeholders; the check fails on a
  staged host.

### 7.4 The semantic model (you build it in Desktop; I explain each part)
- Parameters `DatabricksHost`, `DatabricksHttpPath` (text) used by every query.
- Tables: `dim_date`, `dim_plant`, `dim_supplier`, `dim_part`, `fact_po_line`, `fact_receipt`,
  `fact_inspection`, `dq_rule_summary`, `dq_load_summary`, all Import. Keep the Unknown (`-1`) rows so
  totals include lines with no known supplier or part.
- Relationships (single direction, many-to-one): facts → `dim_supplier`, `dim_part`, `dim_plant`;
  `fact_po_line[promised_date_key]` → `dim_date[date_key]` **active** (OTD is judged by when the line was
  due), `po_date_key` and `final_receipt_date_key` **inactive** (used with `USERELATIONSHIP`);
  `fact_inspection[inspection_date_key]`, `fact_receipt` date key → `dim_date`.
- Every `_key` column must be **Whole number** (Int64) in Power Query; check: 3,938 distinct `po_line_key`.
- Mark `dim_date` as date table; hide all `_key` columns; sort `month_name` by `month`.
- A `_Measures` table with display folders. Core measures:
```DAX
As Of Date = MAX ( dq_load_summary[extract_date] )
Ordered Spend USD = CALCULATE ( SUM ( fact_po_line[extended_amount_usd] ), fact_po_line[line_status] <> "CANCELLED" )
Completed Lines = CALCULATE ( COUNTROWS ( fact_po_line ), NOT ISBLANK ( fact_po_line[is_on_time] ) )
On-Time Lines = CALCULATE ( COUNTROWS ( fact_po_line ), fact_po_line[is_on_time] = TRUE () )
OTD % = DIVIDE ( [On-Time Lines], [Completed Lines] )
OTD % Recent =
    VAR Cutoff = [As Of Date] - 180
    RETURN CALCULATE ( [OTD %], dim_date[date] >= Cutoff )
OTD % Prior =
    VAR Cutoff = [As Of Date] - 180
    RETURN CALCULATE ( [OTD %], dim_date[date] < Cutoff )
Completed Lines Recent =
    VAR Cutoff = [As Of Date] - 180
    RETURN CALCULATE ( [Completed Lines], dim_date[date] >= Cutoff )
Completed Lines Prior =
    VAR Cutoff = [As Of Date] - 180
    RETURN CALCULATE ( [Completed Lines], dim_date[date] < Cutoff )
OTD Change (pts) =
    VAR MinLines = 10
    RETURN IF ( [Completed Lines Recent] >= MinLines && [Completed Lines Prior] >= MinLines,
                ( [OTD % Recent] - [OTD % Prior] ) * 100 )
OTD Decline z =
    VAR n1 = [Completed Lines Prior]
    VAR n2 = [Completed Lines Recent]
    VAR p1 = [OTD % Prior]
    VAR p2 = [OTD % Recent]
    VAR StdError = SQRT ( p1 * ( 1 - p1 ) / n1 + p2 * ( 1 - p2 ) / n2 )
    RETURN IF ( n1 >= 10 && n2 >= 10 && StdError > 0, ( p2 - p1 ) / StdError )
Delivery Trend =
    VAR z = [OTD Decline z]
    RETURN SWITCH ( TRUE (), ISBLANK ( z ), "Too few lines", z <= -3, "Declining", z >= 3, "Improving", "Stable" )
Past Due Lines = CALCULATE ( COUNTROWS ( fact_po_line ), fact_po_line[is_past_due] = TRUE () )
Reject Rate = DIVIDE ( SUM ( fact_inspection[qty_rejected] ), SUM ( fact_inspection[qty_inspected] ) )
Rejected Rows = CALCULATE ( SUM ( dq_rule_summary[failed_rows] ), dq_rule_summary[severity] = "REJECT" )
Load Checks Failed = CALCULATE ( COUNTROWS ( dq_load_summary ), dq_load_summary[status] = "FAILED" )
```
  Raw change alone ranks small suppliers by noise (the first check put Pinnacle Sealing, 25/34 lines,
  and Keystone Hardware, 12/31, above Oakridge Foundry). `OTD Decline z` divides the change by its
  standard error; `Delivery Trend` flags |z| ≥ 3, the 3-sigma rule from statistical process control.
  (`As Of Date − 180` = 2026-05-24, the same split Phase 5 used. The change needs ≥ 10 completed lines in
  both periods: otherwise one late line moves a tiny supplier from 100% to 0%, and a blank period would be
  read as 0% because DAX treats blank as 0 in subtraction.)
- Save as **`powerbi/lakeview_scorecard/lakeview_scorecard.pbip`**.

### 7.5 Report pages
1. **Scorecard:** KPI cards (OTD %, Past Due Lines, Ordered Spend USD, Reject Rate, As Of Date); OTD % by
   `year_month` (line); supplier table (display name, OTD %, OTD Change (pts) with red/green conditional
   formatting, Past Due Lines, Spend, Reject Rate) sorted by OTD Change; slicers: plant, commodity.
2. **Supplier detail** (drillthrough on supplier): OTD trend, open and past-due lines, inspections.
3. **Data quality:** Rejected Rows, Load Checks Failed, rejected/warned rows by rule (bar), load audit
   table (expected vs file vs loaded), last load time.
Consistent colors, titles that state the question ("Who is getting worse?"), no 3-D, no pie charts.

### 7.6 Known answers (the report's test)
`sql/checks/powerbi_known_answers.sql`: one query returning the expected value for every KPI and for the
three degrading suppliers. Run it in the SQL editor; **every card and table cell must match.** A mismatch
means the DAX or a relationship is wrong, not "close enough".

### 7.7 Publish
Publish to the Service; set the semantic model's data source credentials (the `powerbi-lakeview` token);
refresh once; scheduled refresh **off** (the warehouse would start for nothing). Optional stretch:
row-level security role per plant, tested with "View as".

### 7.8 Paginated report (SSRS skills)
Power BI Report Builder → **Past-Due PO Lines by Supplier**: parameter *Plant* (multi-value), grouped by
supplier with subtotals, page header and footer (as-of date, page X of Y), repeat headers, export to PDF.
Data source: the published semantic model if the license allows (7.0 step 5); otherwise Databricks
directly. Save `powerbi/paginated/past_due_by_supplier.rdl`; the PDF goes in the PR.

## 5. Acceptance criteria
- [x] 7.0 passed; display names fixed with the 39/44 known-answer test; DQ summary models tested.
- [x] PBIP in the repo; **no workspace host, warehouse ID or token in any committed file.**
- [x] Every KPI matches `powerbi_known_answers.sql`; the three degrading suppliers are the only "Declining" ones
      (by z-score, not raw change: see the walkthrough).
- [x] Report published and refreshed in the Service once (copy removed afterwards; next: a personal tenant);
      paginated report exported to PDF.
- [x] Walkthrough; README roadmap row 7.
