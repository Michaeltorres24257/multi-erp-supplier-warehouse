# Runbook: Lakeview supplier performance pipeline

For someone who didn't build it. Background: [architecture](architecture.md), phase walkthroughs, ADRs.

## 1. The system in one picture
```
ADF pl_lakeview_daily (extract_date, git_branch)
  └─ Key Vault: databricks-host, databricks-token (managed identity)
  └─ Databricks Git folder ← pull git_branch (default main)
  └─ Databricks job lakeview_daily: bronze → silver → conform → gold
        └─ dq.load_audit, dq.rule_results, quarantine tables
Power BI (Import from the SQL warehouse) · Paginated report (ODBC DSN "Lakeview")
```

## 2. Run and rerun
| Task | How |
|---|---|
| Normal run | ADF Studio → `pl_lakeview_daily` → **Add trigger → Trigger now** (defaults: `extract_date` 2026-11-20, `git_branch` main) |
| Rerun a date | Same, with that `extract_date`. Every write replaces only that `_extract_date` (`replaceWhere`), so reruns are safe |
| Run a branch before merging | `git_branch` = the branch name **in the dialog only**; never change the default |
| Run without ADF | Databricks → Jobs & Pipelines → `lakeview_daily` → Run now |
| Refresh the report | Power BI Desktop → Refresh (the warehouse starts on its own, stops after 10 minutes) |

The daily schedule trigger `tr_daily` exists but is **stopped**; start it only for a demo.

## 3. Alerts: what they mean, first three checks
**Databricks email "A run of this job has terminated with error"** and/or **Azure Monitor "alert-pipeline-failed"**
(the Azure one arrives 4–5 minutes later; metric delay).
1. Open the run link in the ADF error message → click the red task → read the first line of the error.
2. Match it to section 4.
3. Gold is skipped whenever an earlier task fails, so reports still show the last good build. Say so to users.

**Data quality page shows "Load checks failed" > 0:** a table's expected (control file), file and loaded counts
disagree. Check `gold.dq_load_summary` for the table; usually a short file from the sender. Ask for a resend; rerun the date.

**"Rows quarantined" jumps:** check `gold.dq_rule_summary` by rule; look at the matching `dq.quarantine_*` table.

## 4. Common failures
| Error (first line) | Cause | Fix |
|---|---|---|
| `ValueError: No extract for <date>: control file missing for …` | The extract for that date didn't arrive (or partly) | Confirm with the sender; rerun when the files land. Nothing was written |
| `DELTA_METADATA_MISMATCH` | A new column without schema evolution | Writes must go through `lakeview.writes.write_daily_partition` (ADR-032); see the incident write-up |
| ADF `UpdateRepo` 403 `GIT_CREDENTIAL_NO_WRITE_PERMISSION` | Git folder on a branch that was deleted | Databricks → Git folder → switch to `main`. Don't widen the Git token |
| ADF `GetHost`/`GetToken` 403 | Factory lost its Key Vault role | Vault → Access control → `adf-lakeview-<initials>` needs *Key Vault Secrets User* |
| ADF `RunJob` / any Databricks call 401 | Databricks token expired or revoked | Section 5 |
| Run `SKIPPED` | Another run was still active (`max_concurrent_runs: 1`) | Wait, rerun |
| Power BI refresh: authentication error | `powerbi-desktop` token expired | Section 5 |

## 5. Tokens and secrets (one per tool; each revocable alone)
| Token | Used by | Stored in | Rotate |
|---|---|---|---|
| Databricks `adf-lakeview` | ADF | Key Vault secret `databricks-token` | New token → new secret version in Key Vault → revoke the old token |
| Databricks `powerbi-desktop` | Power BI Desktop | Power BI data source settings | New token → Data source settings → Edit permissions |
| Databricks `report-builder` | Report Builder | Windows ODBC DSN `Lakeview` | New token → ODBC Data Sources → Configure |
| GitHub fine-grained (read-only) | Databricks Git folder | Databricks Git credentials | Regenerate on GitHub → update in Databricks |
| GitHub `wsl-laptop` (fine-grained, this repo only: Contents + **Workflows** read/write) | Your WSL git push | `gh` credential store | Regenerate → `gh auth login --with-token`. Without *Workflows*, pushes that change `.github/workflows/` are rejected |

All Databricks tokens were created with a 90-day lifetime: check *Settings → Developer → Access tokens*. Never
put a token in a file, a pipeline definition or a chat; the pre-commit check and CI scan block it in Git.

## 6. Before deleting a merged branch
Make sure the Databricks Git folder is on `main` (and that no ADF default points at the branch).

## 7. Cost and cleanup
- Azure (`rg-lakeview`): budget alert at $5. Keep until the demo video, then delete the resource group.
- Then also: revoke `adf-lakeview`; revoke the AzureDataFactory OAuth app in GitHub (Settings → Applications).
- Databricks Free Edition and Power BI Desktop cost nothing.
