# lakeview_daily

`lakeview_daily` runs one extract date through the warehouse on serverless compute: bronze, then silver, then conform, then gold. Each task is one notebook and starts only after the previous task succeeds. `max_concurrent_runs` is 1, so a second run waits instead of overlapping the first. On failure, Databricks emails `ALERT_EMAIL`.

The checked-in JSON has no workspace URL, token, email, or notebook folder. The only placeholders are `${GIT_FOLDER}` and `${ALERT_EMAIL}`. `scripts/deploy_job.sh` fills them, then creates the job. If a job named `lakeview_daily` already exists, the script resets that job instead of creating another one, and prints the `job_id`.

The job parameter `extract_date` defaults to `2026-11-20`, the same default as the notebook widgets. Each task passes it to the widget of that name with `{{job.parameters.extract_date}}`. Override the parameter when you start a run.

This folder is job JSON, not a Python package. Do not add `__init__.py`. The notebooks put the repo root on `sys.path`, and a `databricks` package here would hide Databricks' own library (ADR-013).

## Environment variables

| Variable | Meaning |
|---|---|
| `DATABRICKS_HOST` | Workspace URL, including `https://`, with no path. Example shape: `https://<workspace-host>` |
| `DATABRICKS_TOKEN` | Personal access token. The script sends it in the `Authorization` header and never prints it. |
| `GIT_FOLDER` | Absolute workspace path of this repo's Git folder, starting with `/` and with no trailing slash. Notebooks resolve as `${GIT_FOLDER}/notebooks/<name>`. |
| `ALERT_EMAIL` | Address notified when a run fails. |

`envsubst` (from the `gettext` package) and `python3` must be on `PATH`.

## Deploy

```bash
export DATABRICKS_HOST="https://<workspace-host>"
read -s DATABRICKS_TOKEN && export DATABRICKS_TOKEN   # paste the token; it is not shown or saved in history
export GIT_FOLDER="/Workspace/<git-folder>"
export ALERT_EMAIL="<alert-email>"
bash scripts/deploy_job.sh
```

Run the script again after a change to the definition. It updates the same job.
