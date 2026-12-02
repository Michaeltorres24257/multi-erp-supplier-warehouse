# Phase 7 Walkthrough: Power BI Scorecard, Data Quality Page and Paginated Report

**Status:** ✅ Built, verified against SQL, design pass done, paginated report exported to PDF.
**Goal of this doc:** explain what the report shows, how each number is defined and proven, the design
decisions, and everything that went wrong on the way.

---

## 1. What it does, in one paragraph
A Power BI report answers the three business questions from the README for buyers and managers:
**who delivers on time and who is getting worse, what is past due, and who has quality problems**, and a
data-quality page tells the data team whether the numbers can be trusted. A paginated (SSRS-style) report
lists every past-due PO line by supplier as a printable PDF. Every number on every page is checked against a
SQL query on the gold layer (`sql/checks/powerbi_known_answers.sql`).

## 2. The pieces

| Piece | Where | Notes |
|---|---|---|
| Semantic model + report | `powerbi/lakeview_scorecard/` (PBIP, model in TMDL) | Import from the Databricks SQL warehouse; 9 tables, 14 relationships, 27 measures |
| Theme | `powerbi/themes/lakeview_theme.json` | Navy/gray; red and green only for status |
| Paginated report | `powerbi/paginated/past_due_by_supplier.rdl` | Power BI Report Builder, ODBC DSN `Lakeview`; dataset `sql/reports/past_due_by_supplier.sql` |
| Known answers | `sql/checks/powerbi_known_answers.sql` | KPIs + supplier trend; every card must match |
| Pipeline changes | `lakeview/display.py`, `sql/gold/dq_*_summary.sql`, `lakeview/writes.py` | Display names, latest-run DQ models, schema evolution (ADR-031, ADR-032) |
| Git hygiene | `scripts/dbhost_clean.sh`, `scripts/check_no_secrets.sh`, `.gitattributes` | Workspace host, warehouse id and tokens can't be committed |

## 3. The pages

**Scorecard.** KPI cards (on-time delivery with the completed-only value as reference, suppliers getting
worse, past-due lines, ordered spend, reject rate, with sparklines where a time series makes sense); OTD by
due month with past-due lines as columns; top 10 suppliers by past-due lines; the "Who is getting worse?"
table sorted by trend strength, with "Declining" in red. Slicers: plant, commodity.

**Supplier detail** (drillthrough, hidden page). Same KPIs for one supplier, its delivery history, its
past-due lines (oldest first), its inspections (newest first) and defects by code.

**Data quality.** Load checks failed, rows quarantined (REJECT), rows with warnings (WARN), data as of, last
pipeline run (UTC); rejected/flagged rows by rule; the three-way load reconciliation per bronze table
(expected from the control file, rows in the file, rows loaded, PASSED/FAILED).

**Checks** (hidden). The measures next to each other, to compare with the SQL at any time.

**Paginated report "Past-Due PO Lines by Supplier".** Landscape Letter, plant parameter (multi-value),
grouped by supplier with subtotals (line count, longest overdue, open quantity, line value), grand total,
repeated column headers, "As of / Plant" header, "Page X of Y" footer.

## 4. Definitions that matter

| Measure | Definition | Why |
|---|---|---|
| **On-time delivery (headline)** | on-time lines ÷ (completed lines + open lines already past due) | A past-due line can no longer arrive on time; leaving it out flatters the number (ADR-033) |
| OTD % (completed lines) | on-time ÷ completed | Matches the generator truth; kept as the reference label and on the Checks page |
| OTD % Prior / Recent | Headline OTD for lines due before / on-or-after as-of − 180 days (2026-05-24) | The active relationship is the promised date: a line belongs to the month it was due |
| OTD Change (pts) | (Recent − Prior) × 100, only with ≥ 10 known lines in both periods | Blank, not 0, when there isn't enough data |
| **OTD Decline z / Delivery Trend** | change ÷ standard error of the difference of two proportions; ≤ −3 = Declining | The 3-sigma rule from statistical process control; raw change ranks small suppliers by noise |
| Past Due Lines | open, not cancelled, promised before the as-of date | |
| Rejected / Warned Rows | `failed_rows` from `gold.dq_rule_summary` (latest run only) | The DQ tables are append-only |

## 5. Results (seed 42, as of 2026-11-20)

| Check | SQL | Report |
|---|---|---|
| PO lines / distinct `po_line_key` | 3,938 / 3,938 | 3,938 / 3,938 (the 64-bit keys survived Import) |
| OTD (completed lines) | 69.8% | 69.8% |
| **OTD incl. past due (headline)** | **66.4%** (2,359 ÷ 3,554) | **66.4%** |
| Past-due lines / ordered spend | 175 / $57,534,477.68 | 175 / $57.5M |
| Reject rate / rejected / warned rows | 0.85% / 137 / 30 | same |
| Declining suppliers | Liberty Alloys z −4.3, Lakeland Wire & Cable −3.5, Oakridge Foundry Systems −3.5 | same; next is −2.2 |
| Paginated report total | 175 lines, $2,503,555 | 175 lines, $2,503,555 (13 PDF pages) |

The three "Declining" suppliers are exactly the three the generator planted.

## 6. Design decisions
- **Import, PBIP/TMDL, parameters for the workspace** (ADR-031): measures reviewed in PRs, no data or
  workspace address in Git (a clean filter + pre-commit check enforce it).
- **Business logic in gold, not in the report:** display names (39 of 44 SAP names reproduce the legal name;
  the other 5 lost information in SAP itself) and the latest-run DQ models.
- **One definition of on-time across the page** (ADR-033).
- **Color carries meaning:** navy for data, gray for context, red only for "Declining"/failed, green only for
  passed. No donuts, no decorative color.
- **Sparkline only where honest:** none on the OTD card (the large chart is the OTD trend), none on counts
  without a time series.
- **Supplier detail is a hidden drillthrough page:** opened directly it would show all suppliers under one name.
- **Paginated report over ODBC with a DSN:** the `.rdl` contains `Dsn=Lakeview` only; the token lives in the
  Windows ODBC configuration. One Databricks token per tool, so each can be revoked alone.

## 7. What went wrong, and how it was caught

| # | Problem | How it was caught | Fix / lesson |
|---|---|---|---|
| 1 | DQ tables are append-only: summing them would show 137 × number of runs | Reading the pipeline before building the page | `gold.dq_rule_summary` / `dq_load_summary` keep the latest run |
| 2 | **Production run failed: `DELTA_METADATA_MISMATCH`** after adding `display_name` | ADF alert, conform task | Local tests create tables fresh, so they never saw an "old" table. One daily writer with `mergeSchema` (ADR-032) |
| 3 | Auto-detected relationships included two fact-to-fact links | Reading `relationships.tmdl` in the PR | Deleted; facts meet only through dimensions |
| 4 | Both fact tables hidden as a whole (table-level eye icon) | `isHidden` lines in TMDL | Unhid tables, hid keys only |
| 5 | Auto date/time created six hidden calendar tables | `git status` listing `LocalDateTable_*` | Turned off; `dim_date` is the date table |
| 6 | Eight queries still had the hostname typed in | `grep` for the host pattern before the first commit | Switched to the two parameters |
| 7 | **Line chart sorted by value, not by month**: the line always fell | Axis labels out of order | Sort axis by `year_month` ascending |
| 8 | **Survivorship bias:** OTD rose in the last months | Recent late lines were still open, not yet counted | Past-due columns in the chart, then the headline definition itself (ADR-033) |
| 9 | Raw change ranked suppliers with 12 lines as top decliners | Known-answer query showed Pinnacle and Keystone above Oakridge | ≥ 10 lines per period and the 3-sigma z-score |
| 10 | DAX treats blank as 0: a supplier with no recent lines showed a −50 pt "drop" | The first SQL check sorted NULLs first | `IF` without else returns blank; the SQL uses `HAVING` |
| 11 | Two OTD definitions disagreed (card 69.8%, table on completed lines) | Asking whether the card shows reality | ADR-033, applied to card, chart, table and z-score; SQL re-verified |
| 12 | Combo chart columns ignored the color set per measure | Legend gray, columns navy | Also needs a default `dataPoint` color without a selector |
| 13 | Cards: field in "Categories" made a strip of mini-cards; values clipped by the divider | Screenshots | Field in "Value"; top alignment; 26 pt values |
| 14 | Paginated report: empty filter, two accidental sum rows, Times New Roman, wrapping footer | Report Builder error; reading the `.rdl` and the PDF | Fixed in the `.rdl`; the file is text, so it was reviewed like code |
| 15 | Credentials stored in a cloud tenant that wasn't a personal one | Reviewing where the report was published | Removed the published copy and revoked the token; one token per tool from then on |

## 8. Known limitations and next steps
- **No published copy right now.** Publishing and a Service refresh were verified once; the next step is a
  personal tenant (or Fabric trial), then a refresh triggered by the ADF pipeline instead of a schedule.
- **No row-level security.** A plant-level role would be the first addition for a multi-plant rollout.
- **Paginated report runs locally over ODBC.** In the Service it would use the published semantic model.
- **`dq_rule_summary` keeps a removed rule's last result** ("latest per rule", not "latest run").
- **Display names come from a Python UDF** (fine for ~60 rows; a SQL `CASE` would be needed at scale).
- **The newest due months are still immature** even with past-due lines counted (lines not yet due).
