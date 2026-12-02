# Power BI

| Path | What it is |
|---|---|
| `lakeview_scorecard/` | Power BI Project (PBIP). Open `lakeview_scorecard.pbip` in Power BI Desktop. Model in TMDL, report pages as JSON |
| `themes/lakeview_theme.json` | Report theme (registered in the report) |
| `paginated/past_due_by_supplier.rdl` | Paginated report for Power BI Report Builder |

## First-time setup
1. `bash scripts/setup_git_filters.sh` once per clone: a Git clean filter keeps the Databricks workspace host
   and warehouse path out of commits, and a pre-commit check blocks hosts and tokens (ADR-031).
2. Open the `.pbip`, then **Transform data → Manage parameters**: set `DatabricksHost` and `DatabricksHttpPath`
   to your SQL warehouse's connection details. Sign in with a Databricks personal access token. Refresh.
3. Paginated report: create a 64-bit ODBC System DSN named `Lakeview` with the Databricks ODBC driver
   (host, port 443, HTTP path, SSL, a token). The `.rdl` only references `Dsn=Lakeview`.

## Verifying
`sql/checks/powerbi_known_answers.sql` returns the expected value of every KPI and the supplier trend. The
hidden **Checks** page shows the same measures side by side.

Details: [Phase 7 walkthrough](../docs/phases/phase-7-walkthrough.md), ADR-031 to ADR-033.
