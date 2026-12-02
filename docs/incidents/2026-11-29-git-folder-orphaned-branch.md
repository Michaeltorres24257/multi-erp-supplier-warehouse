# Incident: UpdateRepo 403 after a merged branch was deleted

**Date:** 2026-11-29 (US Eastern) · **Severity:** low (no data changed) · **Status:** resolved
**Format:** blameless; times are approximate, from the ADF run history.

## Summary
After the Phase 6 PR was merged and its branch deleted, two pipeline runs failed in the first Databricks step
(`UpdateRepo`) with HTTP 403 "write access not granted". The Databricks Git folder was still checked out on the
deleted branch; switching away from a branch that no longer exists on the remote needed a write operation, and
the Git credential is deliberately read-only.

## Impact
No data changed: the job never started. Daily pipeline unavailable for about an hour.

## Timeline (Eastern)
| Time | Event |
|---|---|
| ~17:37 | Phase 6 PR merged; `phase-6-orchestration` deleted on GitHub |
| ~17:57 | Run fails in `UpdateRepo` (403) after two retries |
| ~18:25 | Second run, same error; error text: `GIT_CREDENTIAL_NO_WRITE_PERMISSION` |
| ~18:30 | Third run cancelled while diagnosing |
| ~18:35 | Git folder switched to `main` in the Databricks UI; pipeline default `git_branch` reset to `main` and published |
| ~18:38–18:46 | Run green on `main` |

## Root cause
Three things lined up:
1. The pipeline's `git_branch` **default** had been changed to the feature branch for testing and was merged that way.
2. So the Git folder was left on the feature branch, which was then deleted on GitHub.
3. Switching away from an orphaned branch triggers a write; the Databricks Git credential is read-only (least privilege).

## Resolution
Switched the Git folder to `main`, reset the default to `main`, published. The read-only credential stayed read-only.

## What went well
- Retries and the failure alert behaved as designed; nothing ran on stale code.
- The error text named the cause (`GIT_CREDENTIAL_NO_WRITE_PERMISSION`).

## What didn't
- A test-only default was merged.
- Branch deletion wasn't coordinated with the Git folder.

## Follow-ups
- [x] Runbook: before deleting a merged branch, make sure every Git folder is on `main`.
- [x] Lesson recorded in the Phase 6 walkthrough (rows 12–14).
- [ ] Use a separate dev workspace or factory for branch tests instead of overriding defaults.
