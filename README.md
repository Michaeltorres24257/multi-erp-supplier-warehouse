# Multi-ERP Supplier Performance Data Warehouse

[![CI](https://github.com/Michaeltorres24257/multi-erp-supplier-warehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Michaeltorres24257/multi-erp-supplier-warehouse/actions/workflows/ci.yml)

An end-to-end data engineering project: purchasing data from **two ERP systems (SAP ECC and Oracle EBS)**
and a **quality-inspection spreadsheet** is reconciled, cleaned, matched across systems and modeled into a
**Databricks medallion warehouse**, orchestrated by **Azure Data Factory**, and reported in **Power BI**,
with every number tested against a known right answer.

> All data is synthetic. "Lakeview Aerospace Components" and every supplier are fictional.

![Supplier scorecard](docs/images/scorecard.png)

## The problem
Lakeview Aerospace Components runs SAP at its East plant and Oracle at the West plant it acquired. The two
systems disagree on supplier IDs and names, part numbers, units (KG vs LB), currencies, date formats and data
structures, and quality results live in a hand-maintained spreadsheet. Nobody can answer:

- Which suppliers deliver on time, and is anyone getting worse?
- What's past due right now across both plants?
- Which suppliers have quality problems, and can the numbers be trusted?

## Results (seed 42, as of 2026-11-20)

| Question | Answer |
|---|---|
| On-time delivery | **66.4%** of PO lines with a known outcome (69.8% if open past-due lines are ignored; [ADR-033](docs/decisions.md)) |
| Who is getting worse? | Exactly the three suppliers the generator planted as degrading, flagged by a 3-sigma test on the change in on-time rate |
| Past due | 175 PO lines, $2.5M line value, listed by supplier in a printable report ([sample PDF](docs/reports/past_due_by_supplier.pdf)) |
| Data quality | 137 rows quarantined and 30 flagged by data quality rules; every bronze load reconciled three ways (sender's count, file, table) |
| Cross-ERP matching | 60 suppliers and 400 parts conformed, 0 false merges |

## How the numbers are proven
- **Known answers.** The generator records the true outcome of every PO line and every defect it plants. Tests
  compare the warehouse against that truth: on-time status matches on every line, and the report's "Declining"
  flag picks out exactly the planted suppliers.
- **CI on every pull request.** GitHub Actions runs a secrets scan and the full suite (270+ tests, real Spark).
  `main` is protected: changes go in only through pull requests, and only when both checks pass.
- **Report checked against SQL.** Every KPI and the supplier trend match `sql/checks/powerbi_known_answers.sql`.
- **Real failures, written up.** Two production-style incidents with timelines and root causes in
  [`docs/incidents/`](docs/incidents/).

## Architecture
```mermaid
flowchart LR
    SAP["SAP ECC (CSV)"] --> B
    ORA["Oracle EBS (JSON API)"] --> B
    QMS["Quality sheet (CSV)"] --> B
    B["Bronze<br/>raw + lineage<br/>3-way reconciliation"] --> S["Silver<br/>typed, converted,<br/>DQ rules + quarantine"]
    S --> C["Conform<br/>cross-ERP matching"]
    C --> G["Gold<br/>star schema"]
    G --> P["Power BI<br/>scorecard + paginated"]
    S -.-> Q["DQ log"]
    Q --> P
    ADF["Azure Data Factory<br/>Key Vault, alerts"] -. "runs" .-> B
```

| Layer | Tech |
|---|---|
| Orchestration | Azure Data Factory → Databricks Jobs API; token in Key Vault, managed identity, alert on failure |
| Processing | Databricks (serverless), PySpark, Spark SQL, Delta Lake |
| Reporting | Power BI (PBIP/TMDL in Git), Power BI Report Builder |
| Quality | pytest known-answer tests, GitHub Actions CI, pre-commit secrets check |

## Key decisions
| Decision | Why | Record |
|---|---|---|
| Generate synthetic data with a truth folder | So correctness can be tested, not just "it ran" | ADR-002, ADR-005 |
| Bronze keeps every source column as text | Casting destroys keys like `0000100024` silently | ADR-015 |
| Reconcile each load against the sender's control total | Two counts of the same file can't detect a short file | ADR-016 |
| Business dates are plant-local | Converting to UTC first moves evening receipts to the next day | ADR-019 |
| Match suppliers only when exactly one candidate exists | A wrong merge silently corrupts two suppliers' numbers | ADR-021 |
| Hash surrogate keys, Unknown members | Keys don't shift on reruns; unmatched rows still count | ADR-025 |
| ADF orchestrates, Databricks runs | Task order next to the code; schedule, secrets and alerts in ADF | ADR-029, ADR-030 |
| Past-due lines count as late in on-time delivery | Otherwise the metric looks better until bad news arrives | ADR-033 |

All 33 decisions: [docs/decisions.md](docs/decisions.md).

## Documentation
- [Architecture](docs/architecture.md) · [Source systems](docs/source_systems.md) · [Data model](docs/data_model.md)
- [Build guide](docs/BUILD_GUIDE.md): how it was built, phase by phase, and how to rebuild it
- Phase walkthroughs: [1](docs/phases/phase-1-walkthrough.md) · [2](docs/phases/phase-2-walkthrough.md) ·
  [3](docs/phases/phase-3-walkthrough.md) · [4](docs/phases/phase-4-walkthrough.md) ·
  [5](docs/phases/phase-5-walkthrough.md) · [6](docs/phases/phase-6-walkthrough.md) ·
  [7](docs/phases/phase-7-walkthrough.md) · [8](docs/phases/phase-8-walkthrough.md)
- [Runbook](docs/runbook.md) · [Incidents](docs/incidents/) · [Conventions](docs/conventions.md)

| Data quality page | Supplier detail (drillthrough) |
|---|---|
| ![Data quality](docs/images/data_quality.png) | ![Supplier detail](docs/images/supplier_detail.png) |

## Quick start
Spark runs on Linux; on Windows use WSL 2 (Ubuntu 24.04). Python 3.12 and Java 17 required.
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
bash scripts/setup_git_filters.sh   # keeps workspace details out of commits
python -m generator                 # synthetic source extracts into ./data
pytest -q -m "not slow"             # fast loop; `pytest -q` for everything (~8 min)
```
Running it in Databricks, Azure and Power BI: see the [build guide](docs/BUILD_GUIDE.md).

## Repository layout
```
generator/   Synthetic SAP / Oracle / QMS source generator (Python stdlib only)
lakeview/    Unit-tested PySpark transformation package
notebooks/   Databricks notebooks: parameters, reads and writes only
sql/         Gold models, report datasets, known-answer checks
databricks/  Databricks job definition (JSON)
adf/         Azure Data Factory pipeline and trigger
powerbi/     Power BI project (PBIP), theme, paginated report
scripts/     Deploy, Git filter and secrets-scan scripts
tests/       pytest suite
docs/        Architecture, decisions, phase specs and walkthroughs, runbook, incidents
```

## What I'd do next
- Delta-enabled local tests (`delta-spark`), so schema changes are caught before they reach Databricks.
- A dev workspace and factory, so branches are tested without touching shared defaults.
- Service principal (OAuth) instead of personal access tokens.
- Row-level security by plant; refresh the semantic model at the end of the ADF pipeline.
- Slowly changing dimensions (type 2) for supplier attributes.
