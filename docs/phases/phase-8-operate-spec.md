# Phase 8 Spec: Prove It and Operate It

**Status:** ✅ Done. See the [walkthrough](phase-8-walkthrough.md).
**Branch:** `phase-8-operate`
**Proves (job posting):** root cause analysis, documentation, post-implementation support, testing

---

## 1. Goal
Anyone (a reviewer, a new teammate, you in six months) can see that the project **works, keeps working, and
can be operated**: every PR is tested automatically, the report's business logic is tested against the
generator's truth, real incidents are written up, and a runbook says what to do when something breaks.

## 2. Design decisions
- **CI runs the full suite on every PR and on `main`.** The 268 tests run real Spark; a reviewer should never
  have to trust "it passed on my laptop". GitHub Actions is free for this repo's size.
- **A fast local loop and a complete CI loop.** Integration tests (generator → bronze → silver → gold) are
  marked `slow`; `pytest -m "not slow"` is the inner loop while coding, CI always runs everything.
- **The report's logic gets known-answer tests, not just the SQL behind it.** The 3-sigma "Declining" rule and
  the headline OTD definition (ADR-033) live in DAX and in a SQL check run by hand; Phase 8 puts the same logic in
  a tested SQL model so CI proves it against `_truth/` (the planted degrading suppliers).
- **Incidents are written up from real events, not invented ones.** Phases 6 and 7 produced two real failures
  with timelines, alerts and fixes; a blameless write-up of each is worth more than a staged drill.
- **One runbook, written for someone who didn't build it.**

## 3. Verified facts
- `_truth/suppliers.csv` marks exactly three suppliers `degrades = True`: Lakeland Wire & Cable (SAP
  `0000100187`, Oracle `3123`), Oakridge Foundry Systems (`0000100490`, `3262`), Liberty Alloys Components
  (`0000100600`, `3333`; matched across ERPs by a steward override).
- In Databricks, the report's z-score flags exactly those three (z −4.3, −3.5, −3.5; the next is −2.2).
- Known answers from Phase 7: headline OTD 66.4% (2,359 ÷ 3,554), past-due report 175 lines and $2,503,555.

---

## 4. Steps

### 8.0 Check (5 min)
1. Repo → **Settings → Actions → General**: Actions allowed.
2. Your plan's free Actions minutes (Settings → Billing): private repos on GitHub Free get a monthly allowance;
   one run is about 10–15 minutes.
3. Branch protection ("require CI to pass before merging") on a private repo needs a paid plan; it becomes
   available when the repo goes public in Phase 9. Until then, the rule is: don't merge a red PR.

### 8.1 Report logic as a tested SQL model
- `sql/analysis/supplier_delivery_trend.sql`: SELECT-only, two-part names, named parameter `:as_of_date`. One row
  per supplier with ≥ 10 known lines in both periods: known lines prior/recent, OTD prior/recent, change (pts),
  z, `delivery_trend` (Declining ≤ −3, Improving ≥ 3, else Stable). Same definition as the DAX measures and
  `sql/checks/powerbi_known_answers.sql` query 2 (ADR-033).
- Tests (`tests/test_report_logic.py`, local lakehouse):
  - the set of "Declining" suppliers equals the truth's `degrades = True` set (match on `sap_lifnr` or
    `oracle_vendor_id`): exactly three;
  - headline OTD = 2,359 / 3,554 (66.4%), completed-only = 2,359 / 3,379 (69.8%);
  - `sql/reports/past_due_by_supplier.sql` (catalog prefix stripped for the local run) returns 175 rows and a
    line value of $2,503,555 (rounded to the dollar).

### 8.2 Fast local loop
- Register a `slow` marker in `pyproject.toml`; mark every test that uses `silver_tables` or `lakehouse`.
- Record in the walkthrough: `pytest -q` (full) vs `pytest -q -m "not slow"` durations on your machine.
- `docs/conventions.md` Testing section: inner loop `-m "not slow"`, full suite before commit.

### 8.3 CI
- `.github/workflows/ci.yml`, on `pull_request`, `push` to `main`, `workflow_dispatch`; cancel superseded runs.
  - Job **secrets-scan** (fast): `scripts/scan_repo_for_secrets.sh` scans all tracked files for the same patterns
    as the pre-commit check (workspace host, warehouse id, Databricks token) and prints file + pattern only.
  - Job **tests**: Ubuntu, Python 3.12, Java 17 (Temurin), pip cache, `pip install -r requirements-dev.txt`,
    `pytest -q --durations=15 --junitxml=…`, upload the JUnit file as an artifact; timeout 30 minutes.
- README: CI status badge.
- Evidence: one green run on the PR; one deliberately red run (a temporary failing assertion on a throwaway
  branch, never merged) to show CI blocks a bad change.

### 8.4 Incident write-ups
`docs/incidents/`, blameless format (summary, impact, timeline, detection, root cause, resolution, what went
well, what didn't, follow-ups):
- `2026-11-29-delta-schema-mismatch.md`: conform failed after the display-name column was added (ADR-032).
- `2026-11-29-git-folder-orphaned-branch.md`: UpdateRepo 403 after a merged branch was deleted while the
  Databricks Git folder still pointed at it.

### 8.5 Runbook
`docs/runbook.md`: system overview; how to run and rerun a date; what each alert means and the first three
things to check; common failures and fixes (missing extract, schema mismatch, Git folder 403, token expiry, Key
Vault access); token rotation (all four tokens, where each lives, expiry dates); cost and cleanup.

### 8.6 Wrap-up
Walkthrough, README roadmap row 8, PR with the green CI run and the red-run screenshot.

## 5. Acceptance criteria
- [x] CI green on the PR; secrets scan job in place; badge in the README; a deliberate red run shown.
- [x] Report logic tested against truth: "Declining" = the three planted suppliers; OTD 66.4% / 69.8%; report total.
- [x] `pytest -m "not slow"` gives a faster inner loop (4:19 vs 8:24; durations recorded).
- [x] Two incident write-ups and a runbook, reviewed by you.
