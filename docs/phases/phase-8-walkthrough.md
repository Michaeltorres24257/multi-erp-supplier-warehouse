# Phase 8 Walkthrough: Prove It and Operate It

**Status:** ✅ CI green on every PR, report logic tested against truth, incidents written up, runbook in place.
**Goal of this doc:** what makes the project trustworthy and operable, and how each piece was proven.

---

## 1. What it does, in one paragraph
Every pull request now runs two checks on GitHub: a scan of every tracked file for workspace hosts, warehouse
ids and Databricks tokens, and the full test suite on a clean Ubuntu machine with real Spark. The report's
business logic (headline on-time delivery, the 3-sigma "Declining" rule, the past-due report) has its own tests
against the generator's truth. Two real incidents from Phases 6 and 7 are written up in a blameless format, and
a runbook tells someone who didn't build the system how to run it, read its alerts and fix the common failures.

## 2. The pieces

| Piece | Where |
|---|---|
| CI workflow | `.github/workflows/ci.yml`: `secrets-scan` + `tests` on PRs, pushes to `main`, manual runs; `contents: read`; JUnit report as an artifact |
| Shared secret patterns | `scripts/secret_patterns.py`, used by the pre-commit check and the repo scan so they can't drift |
| Report logic as SQL | `sql/analysis/supplier_delivery_trend.sql`, run by `lakeview/queries.py` |
| Truth tests | `tests/test_report_logic.py` |
| Fast loop | `slow` marker (strict) on tests that build silver or the lakehouse |
| Incidents | `docs/incidents/2026-11-29-delta-schema-mismatch.md`, `…-git-folder-orphaned-branch.md` |
| Runbook | `docs/runbook.md` |

## 3. Results

**Report logic vs truth (seed 42, as of 2026-11-20):**
- "Declining" = exactly the three suppliers with `degrades = True` in `_truth/suppliers.csv` (Liberty Alloys,
  Lakeland Wire & Cable, Oakridge Foundry Systems); none "Improving".
- Headline OTD 2,359 / 3,554 = 66.4%; completed-only 2,359 / 3,379 = 69.8%.
- Past-due report: 175 rows, $2,503,555.

**Test times:**

| Run | Tests | Time |
|---|---|---|
| Laptop (WSL), full | 272 | 8 min 24 s |
| Laptop, `-m "not slow"` | 223 (49 deselected) | 4 min 19 s |
| GitHub Actions, full | 272 | ~5 min (first run) |

**CI evidence:**
- PR for this phase: `secrets-scan` passed in 6 s, `tests` in 5 min.
- Deliberate failure on a throwaway branch (`_PAST_DUE_ROWS = 176`): `tests` failed with
  `assert 175 == 176` in `test_past_due_report_rows_and_value`, `1 failed, 273 passed`. Draft PR closed, branch deleted.

## 4. Design decisions
- **Run everything in CI.** The fast loop is for coding; CI never skips the slow tests.
- **Test the report's logic, not just the SQL check.** DAX can't run in CI; the same definition as a SQL model
  can, and its test compares against the planted truth, not against numbers we computed ourselves.
- **Least privilege again:** the workflow token can only read; the scan prints file and pattern name, never
  the secret.
- **Write up real incidents.** Both had alerts, timelines and fixes; a staged drill would be weaker evidence.

## 5. What went wrong, and how it was caught

| # | Problem | How it was caught | Fix / lesson |
|---|---|---|---|
| 1 | Push rejected: *refusing to allow a Personal Access Token to create or update workflow* | First push of `ci.yml` | Workflow files need their own token permission (**Workflows: read/write**). GitHub separates it because a workflow runs code with access to secrets. Runbook updated |
| 2 | The branch was created locally from `main`, so it lacked the spec commits | The spec file was missing | `git branch --set-upstream-to` + `git pull --rebase` |
| 3 | No "Run workflow" button for the red-run demo | Empty Actions list | `workflow_dispatch` only works once the workflow is on the default branch; used a draft PR into the feature branch instead |
| 4 | A red PR still shows "Merging can be performed automatically" | The red-run PR | Branch protection needs a public repo or a paid plan: enable it in Phase 9; until then, never merge red |
| 5 | The "fast" loop only halves the time | Timing both modes | Most cost is bronze/silver tests that build their own data; next step: `--durations` and shared fixtures |

## 6. Known limitations and next steps
- **Branch protection** ("require CI to pass") once the repo is public.
- **No Delta in local tests**, so schema evolution is proven only in Databricks (see the incident follow-ups).
- **Notebooks and ADF aren't tested in CI**; they're exercised by the pipeline runs.
- **The fast loop** could go further with shared session fixtures for bronze/silver.
