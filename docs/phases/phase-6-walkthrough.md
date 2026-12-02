# Phase 6 Walkthrough: Orchestration (Databricks Job + Azure Data Factory)

**Status:** ✅ Built, merged and run from `main`. Happy path and failure drill passed in Databricks and ADF; alert email received.
**Goal of this doc:** explain how one pipeline run works end to end, why it's built this way, what the
failure drill found, and what you'd change next.

---

## 1. What it does, in one paragraph
One ADF pipeline, `pl_lakeview_daily`, runs the whole warehouse for one `extract_date`. It reads the
Databricks host and token from **Key Vault** (with its own managed identity, no password), pulls the
latest code into the Databricks Git folder, starts the job **`lakeview_daily`** (bronze → silver →
conform → gold), **waits** for it, and checks the result. A success ends green. Anything else fails the
pipeline with Databricks' message and a link to the run, and **Azure Monitor emails** whoever is on call.
The job definition, the deploy script and the ADF pipeline are all JSON in this repo.

## 2. The pieces

| Piece | Where | Role |
|---|---|---|
| Job `lakeview_daily` | `databricks/jobs/lakeview_daily.json` | Four notebook tasks, each depending on the previous; parameter `extract_date`; `max_concurrent_runs: 1`; email on failure |
| Deploy script | `scripts/deploy_job.sh` | Creates the job, or resets it if it exists (same job ID every deploy). Token only in the request header |
| Key Vault `kv-lakeview-<initials>` | Azure | Two secrets: `databricks-host`, `databricks-token`. Nothing else |
| Data Factory `adf-lakeview-<initials>` | Azure, Git-connected to `/adf` | Pipeline `pl_lakeview_daily`, trigger `tr_daily` (created **stopped**) |
| Alert `alert-pipeline-failed` | Azure Monitor | Failed pipeline runs ≥ 1 in 5 min → action group → email |
| Budget | Cost Management | $5/month with email alerts |

## 3. The pipeline, activity by activity

```
GetHost → GetToken → UpdateRepo → RunJob → WaitForRun ─────────────→ GetFinalRun → CheckResult
 (Key Vault, managed identity)  (Repos API) (Jobs API)  │ Wait30s → GetRun → SetRunState │              └ False: FailPipeline
                                                        └── until TERMINATED / SKIPPED / INTERNAL_ERROR ┘
```

| Activity | What it does | Settings that matter |
|---|---|---|
| `GetHost` | Reads `databricks-host` from Key Vault | Auth: system-assigned managed identity, resource `https://vault.azure.net` |
| `GetToken` | Reads `databricks-token` | **Secure output**: the token never appears in run history |
| `UpdateRepo` | `PATCH /api/2.0/repos/{repo_id}` with `{"branch": git_branch}`: checks out and pulls the branch | Secure input (header has the token) |
| `RunJob` | `POST /api/2.2/jobs/run-now` with `job_id` and `extract_date`; returns `run_id` | **Retry 0** (see 4) |
| `WaitForRun` | Until loop, 1 h timeout: wait 30 s → `GET runs/get` → store `life_cycle_state` | Stops on **any** terminal state |
| `GetFinalRun` | Reads the finished run once more | Activities outside a loop can't read outputs from inside it |
| `CheckResult` | `result_state == 'SUCCESS'`? (guarded with `?.` and `coalesce`) | False → `FailPipeline` with code `DatabricksJobFailed` |

**Parameters:** `extract_date` (default `2026-11-20`), `job_id` and `repo_id` (IDs, not secrets),
`git_branch` (default `main`). `job_id` is a String because ADF's Int is 32-bit and the ID has 15 digits;
the body puts it outside quotes so the API receives a number.

## 4. Design decisions (ADR-029, ADR-030)
- **Databricks runs the steps; ADF orchestrates.** Task order and run history stay next to the code; ADF
  adds schedule, parameters, secrets, monitoring and alerts. ADF calls Databricks over REST because its
  native Databricks activity needs an Azure Databricks workspace, which Free Edition isn't.
- **Secrets and the host live in Key Vault.** The pipeline JSON is public, so it names only the vault.
  ADF's identity has *Key Vault Secrets User* on that one vault: read secrets, nothing else. Your own
  account has *Secrets Officer* to write them. Owner alone can't read or write secret values (control
  plane vs data plane).
- **Retries only where repeating is harmless.** Key Vault reads, the repo pull and status checks retry
  twice (idempotent). `RunJob` never retries: if the request reached Databricks but the response was lost,
  a retry would start a second run. Every call times out after 5 minutes instead of ADF's 12-hour default.
- **Every terminal state ends the loop.** The drill proved why (section 6).
- **Fail before writing.** Bronze checks that every extract folder has its control file before reading
  anything, so a missing day leaves all tables untouched and says so in one sentence.
- **Branch as a parameter.** `git_branch` lets a feature branch be tested end to end before merging. Its
  default must stay `main`; a separate dev factory would be the safer production setup (rows 12–14).

## 5. Results

| Run | Parameters | Result |
|---|---|---|
| Job from the Databricks UI (6.1) | `2026-11-20` | ✅ 5m 30s: bronze 1m 48s, silver 1m 43s, conform 1m 17s, gold 37s |
| ADF, first four activities | `2026-11-20` | ✅ ADF's `run_id` matched the Databricks run ID |
| ADF, full pipeline | `2026-11-20` | ✅ about 6 min; loop ran ~12 times, `TERMINATED` → `SUCCESS` |
| **Drill 1** | `2026-11-21`, `main` | ❌ as intended: bronze failed, 3 tasks skipped, ADF failed, **both emails** |
| **Drill 2** (after the fix) | `2026-11-21`, `phase-6-orchestration` | ❌ as intended, now with `ValueError: No extract for 2026-11-21: control file missing for erp_a_sap, erp_b_oracle, qms` |
| Happy path on the branch | `2026-11-20`, `phase-6-orchestration` | ✅ 7m 4s: the new check lets a real extract through |
| **Final run after merging** | `2026-11-20`, `main` | ✅ 7m 9s: `main` runs the merged code end to end |

After every failed run, gold still had **3,938 / 3,931 / 1,899 / 61** rows (`fact_po_line`,
`fact_receipt`, `fact_inspection`, `dim_supplier`): a bad day never touches good data.

**Alert timing (drill 1):** job started 13:28:53 UTC → Databricks email within ~1 min → Azure Monitor
email at 13:33 UTC. The Monitor email is slower because ADF metrics reach Azure Monitor with a delay.

## 6. What went wrong, and how it was caught

| # | Problem | How it was caught | Fix / lesson |
|---|---|---|---|
| 1 | The Repos API list returned nothing | Empty output | It searches `/Repos` by default, and newer Git folders report as directories. Looked the folder up by path; its object ID is the repo ID (`repos.get` confirmed) |
| 2 | Couldn't create `databricks-token` again after deleting it | Generic portal error | **Soft delete** keeps the name reserved. Purged the deleted secret, recreated it |
| 3 | An unrelated GitHub token was stored in the same vault | Secrets list review | Removed: ADF's role can read **every** secret in the vault. One vault per app |
| 4 | "Invalid URL" on validation | ADF validator | Expressions were typed as plain text. Strings starting with `@` are still evaluated at run time, but the validator checks URL fields, so dynamic content is the right way |
| 5 | Default 12 h timeout, 0 retries | Reading the saved JSON | 5 min; retries only on idempotent calls |
| 6 | Alert threshold "≥ 0" | Review before saving | Would fire every minute. Set to ≥ 1, all failure types |
| 7 | `MissingSubscriptionRegistration` | Creating the action group | New subscriptions must register `Microsoft.Insights` (Azure Monitor) once |
| 8 | Azure alert email seemed missing | Waited | Normal metric delay (~4–5 min). Debug runs never count, only triggered runs |
| 9 | **Databricks reported `INTERNAL_ERROR`, not `TERMINATED`**, for a failed task | Drill 1 | The loop already treated all terminal states as final, so ADF failed in under 2 min instead of polling for an hour |
| 10 | Bronze died on Spark's `PATH_NOT_FOUND`, deep in the loop, with no audit row | Drill 1, bronze output | Added `require_extract` (3 tests): checks control files first and fails with one sentence |
| 11 | The first rerun still showed `PATH_NOT_FOUND` | Comparing the notebook in the run with the branch | `git_branch` was left at `main`, so the old code ran. Reran with the branch set. Lesson: verify which code a run used |
| 12 | The `git_branch` **default** had been changed to the feature branch for testing, and was merged that way | Trigger now dialog after the merge | Reset to `main`, saved, published. Lesson: revert test defaults before merging, or test in a dev factory |
| 13 | ADF couldn't publish after the merge | Publish greyed out | ADF's **collaboration branch** was still the deleted feature branch and can't be edited in place: disconnected and reconnected Git with `main` (no change to the repo or the live factory) |
| 14 | UpdateRepo failed with **403 "write access not granted"** | Runs after the branch was deleted | The Databricks Git folder was still on the deleted branch; with a read-only Git credential it couldn't switch away. Switched the folder to `main`. Lesson: move Git folders to `main` before deleting a branch |
| 15 | The Trigger now dialog still showed the old default after publishing | Comparing with `adf_publish` | ADF Studio caches the published state from page load; reload (F5). The dialog's values apply to one run only |

## 7. Known limitations and next steps
- **The ADF failure message shows Databricks' job summary** ("Workload failed, see run output"), not the
  task's own error. Next step: a Filter activity to find the failed task in `GetFinalRun.output.tasks`,
  then `GET /api/2.2/jobs/runs/get-output?run_id=<task run>` and put its `error` into the message.
- **`extract_date` is a fixed default.** In production it would come from the trigger:
  `@formatDateTime(trigger().scheduledTime, 'yyyy-MM-dd')`. The generated data has only one day.
- **If `WaitForRun` times out, the Databricks run keeps going.** A production version would call
  `runs/cancel` on timeout.
- **One environment.** Real teams promote ADF from dev to test to prod with the ARM templates in
  `adf_publish` and per-environment parameters (vault name, job ID).
- **The Databricks token expires after 90 days.** A service principal with OAuth would avoid personal tokens.
- **Public endpoints** for ADF and Key Vault; a company would likely require private endpoints.

## 8. Cleanup and cost (6.6)
- [x] Trigger `tr_daily` created **stopped**; started only for the demo.
- [ ] After Phase 9 (demo video): delete resource group `rg-lakeview` (factory, vault, alert, action group).
- [ ] Revoke the **AzureDataFactory** OAuth app: GitHub → Settings → Applications → Authorized OAuth Apps.
- [ ] Revoke the Databricks token `adf-lakeview` (Settings → Developer → Access tokens).
- [ ] Check Cost Management: spend should stay well under the $5 budget.
