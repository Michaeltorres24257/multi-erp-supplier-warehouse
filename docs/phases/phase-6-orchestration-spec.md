# Phase 6 Spec: Orchestration (Databricks Job + Azure Data Factory)

**Status:** ✅ Done. See the [walkthrough](phase-6-walkthrough.md) for results and what changed during the build.
**Branch:** `phase-6-orchestration`
**Proves (job posting):** *Integration development – Azure Data Factory*, operations, failure handling

---

## 1. Goal
Run the whole pipeline (bronze → silver → conform → gold) **as one scheduled, parameterized unit**
that stops on the first failure, records why, and alerts someone. No more clicking "Run all".

```
Azure Data Factory  pl_lakeview_daily (parameter: extract_date)
  1. Web: Databricks Repos API   → update the Git folder to the latest `main`   (deploy)
  2. Web: Databricks Jobs API    → run-now job "lakeview_daily" with extract_date
  3. Until: poll runs/get every 30 s until the run finishes (timeout 60 min)
  4. If: result_state = SUCCESS ? done : Fail activity with the Databricks error  → alert email
        ▲                                                     │
        └── Azure Key Vault holds the Databricks token ───────┘ (never in pipeline JSON)

Databricks Job  lakeview_daily (job parameter: extract_date)
  bronze (02) → silver (03) → conform (04) → gold (05)        each task depends on the previous
```

## 2. Why this design (ADR-029)
- **Databricks Workflows runs the notebooks; ADF orchestrates.** The job gives task order, retries and
  run history inside Databricks; ADF gives the enterprise layer: parameters, schedule, secrets in Key
  Vault, monitoring and alerts. This is a common real-world split.
- **ADF calls Databricks through the REST API (Web activities), not the native "Databricks Notebook"
  activity.** The native activity needs an **Azure Databricks** workspace in your own Azure
  subscription; Databricks **Free Edition** isn't one. The REST pattern works with any Databricks
  workspace, and it's worth knowing: it's how ADF calls almost any service.
- **The token lives in Key Vault**, read by ADF's managed identity at run time. A secret in pipeline JSON
  would end up in Git.
- **ADF is connected to this GitHub repo**, so every pipeline change is saved as JSON under `adf/` and
  reviewed in a PR, like the code.

## 3. Verified facts
Step 6.0 passed in Databricks Free Edition: serverless jobs, personal access tokens and the REST API all
work. Changes made during the build (details in the walkthrough and ADR-030):
- The workspace **host** is also a Key Vault secret (`databricks-host`), so the public pipeline JSON
  names no workspace.
- Pipeline parameter **`git_branch`** (default `main`) chooses the branch UpdateRepo pulls.
- The wait loop also stops on `INTERNAL_ERROR`/`SKIPPED`; the drill hit `INTERNAL_ERROR`.
- Bronze now fails **before** any read or write when the extract is missing (`require_extract`). Before
  that, the drill failed on Spark's `PATH_NOT_FOUND`, not on the control file as 6.5 predicted.
- Retries only on idempotent calls; 5-minute timeouts.

---

## 4. Steps

### 6.0 Verify the assumptions (≈ 20 min, no Azure signup yet)
In Databricks:
1. **Jobs:** Jobs & Pipelines → Create → Job. Can you create a job with a notebook task on
   **Serverless** compute? (Create a throwaway one with `notebooks/02_bronze_ingest`; don't run it; delete it.)
2. **Personal access token:** Settings → Developer → Access tokens → Generate. Is it allowed?
   (Name `adf-lakeview`, 90 days. Copy it somewhere safe **temporarily**; it goes into Key Vault in 6.3.)
3. **API reachable:** from WSL, with the token in an environment variable (never typed into chat):
   ```bash
   read -s DATABRICKS_TOKEN && export DATABRICKS_TOKEN
   curl -s -H "Authorization: Bearer $DATABRICKS_TOKEN" https://<your-workspace-host>/api/2.2/jobs/list | head -c 300
   ```
   The workspace host is the start of your Databricks browser URL. Expect JSON, not an error page.

If 1 or 2 is blocked by Free Edition, stop and report: the fallback is Databricks Workflows' own
scheduler plus alerts (no ADF), documented as an ADR, with ADF demonstrated separately.

### 6.1 The Databricks job, as code 
- `databricks/jobs/lakeview_daily.json`: a Jobs API 2.2 definition: job parameter `extract_date`
  (default `2026-11-20`); four notebook tasks pointing at the Git folder paths
  (`/Workspace/Users/<you>/multi-erp-dw/notebooks/02_bronze_ingest` … `05_gold_build`), each
  `depends_on` the previous; serverless; `max_concurrent_runs: 1`; email on failure to you.
- `scripts/deploy_job.sh`: creates the job if missing, otherwise resets it to the JSON (`jobs/create` /
  `jobs/reset` via `curl`, token from `$DATABRICKS_TOKEN`). The job is defined in Git, not by clicking.
- Run it once from the Databricks UI with `extract_date = 2026-11-20`: all four tasks green, counts as in
  Phases 2–5.

### 6.2 Azure foundations (the day you start this step: the free credit's 30 days begin)
1. Azure free account. **Immediately**: Cost Management → Budgets → **$5 budget with an email alert.**
2. Resource group `rg-lakeview` (one region, e.g. East US) holding everything below, so cleanup is one delete.
3. Data Factory `adf-lakeview-<initials>`, Key Vault `kv-lakeview-<initials>`.
4. Key Vault secret `databricks-token` = the token from 6.0. Grant the Data Factory's **managed identity**
   the **Key Vault Secrets User** role on the vault (least privilege: read secrets, nothing else).

### 6.3 ADF Git integration
ADF Studio → Manage → Git configuration → **GitHub**, repo `multi-erp-dw`, collaboration branch
`phase-6-orchestration` (switch to `main` after merge), root folder **`/adf`**. From now on ADF saves
every change as JSON in the repo.

### 6.4 The ADF pipeline (you build it in ADF Studio; I explain each activity)
`pl_lakeview_daily`, parameter `extract_date` (string, default `2026-11-20`):
1. **Web `GetToken`**: GET the Key Vault secret with the managed identity
   (`https://<vault>.vault.azure.net/secrets/databricks-token?api-version=7.4`, authentication
   *System-assigned managed identity*, resource `https://vault.azure.net`). Mark output **Secure** so the
   token never appears in run logs.
2. **Web `UpdateRepo`**: PATCH `/api/2.0/repos/<repo_id>` body `{"branch": "main"}` (pulls the latest
   code into the Git folder). Header `Authorization: Bearer <token from step 1>`, input marked Secure.
3. **Web `RunJob`**: POST `/api/2.2/jobs/run-now`
   `{"job_id": <id>, "job_parameters": {"extract_date": "@{pipeline().parameters.extract_date}"}}`.
4. **Until `WaitForRun`** (timeout 1 h): Wait 30 s → Web GET `/api/2.2/jobs/runs/get?run_id=...`; stop when
   `state.life_cycle_state` is `TERMINATED`, `INTERNAL_ERROR` or `SKIPPED`.
5. **If `Succeeded`**: `state.result_state == 'SUCCESS'` → done; else **Fail** activity with
   `state.state_message` and the run's `run_page_url`.
6. **Alert:** Azure Monitor alert rule on *Failed pipeline runs* → email you.
7. **Schedule trigger** daily, **created but stopped** (start it only for the demo, then stop: credit).

### 6.5 Drills (the evidence)
- **Happy path:** run with `2026-11-20` → ADF green, Databricks job green, gold counts unchanged.
- **Failure:** run with `2026-11-21` (no extract exists) → bronze fails (missing control file, ADR-016) →
  the job stops before silver → ADF fails with the Databricks error → **you get the alert email.**
  Screenshot every hop: ADF run, Databricks run, email.

### 6.6 Cleanup and cost
After the screenshots: stop the trigger. Keep the resource group until Phase 9 (demo video), then delete it,
revoke the AzureDataFactory OAuth app in GitHub and the `adf-lakeview` Databricks token.

## 5. Acceptance criteria
- [x] Job JSON + deploy script in the repo; job runs all four tasks green.
- [x] ADF pipeline JSON in `adf/` via Git integration; token only in Key Vault.
- [x] Happy-path and failure drills done, with an alert email received.
- [x] Budget alert set; trigger stopped; Azure spend under $5.
