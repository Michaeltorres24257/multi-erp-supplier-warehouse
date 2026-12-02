# Azure Data Factory

ADF Studio writes this folder through its **Git integration** (collaboration branch, root folder `/adf`).
Change the pipeline in ADF Studio and save; don't hand-edit unless you paste the result back through
ADF's code view.

| Path | What it is |
|---|---|
| `pipeline/pl_lakeview_daily.json` | Reads the Databricks host and token from Key Vault, pulls the Git folder, runs job `lakeview_daily`, polls until it finishes, fails with Databricks' message if it didn't succeed |
| `trigger/tr_daily.json` | Daily schedule, kept **Stopped** (started only for demos) |
| `publish_config.json` | Tells ADF to publish ARM templates to the `adf_publish` branch (generated; never merged) |

No secrets are stored here: the pipeline names only the Key Vault, and reads `databricks-host` and
`databricks-token` at run time with the factory's managed identity.

How it works and why: [Phase 6 walkthrough](../docs/phases/phase-6-walkthrough.md), ADR-029 and ADR-030.
