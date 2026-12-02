# Build Guide: how this project was built, and how to rebuild it

The project was built in nine phases, each delivered the same way: a written spec, a branch, the build
with tests written alongside, a pull request with review and CI, and a walkthrough of what was learned.

---

## The delivery loop (every phase from 2 onward)

| Step | What |
|---|---|
| **1. Spec** | `docs/phases/phase-N-*-spec.md`: goal, design decisions, steps, acceptance criteria. Anything uncertain about the platform is verified first (a "step N.0") so surprises change the design before the build, not after |
| **2. Branch** | `git checkout -b phase-N-<name>` |
| **3. Build** | One spec section at a time, small diffs, tests with every transformation (see [conventions](conventions.md)) |
| **4. Verify** | `pytest -q`, then the pipeline in Databricks, then every acceptance box in the spec |
| **5. Review** | A pull request per phase; CI runs the secrets scan and the full suite on every PR |
| **6. Write up** | `phase-N-walkthrough.md`: results, decisions, and a table of everything that went wrong and how it was caught |

**Why a PR per phase:** reviewed changes with clear descriptions show how the code was reviewed and
documented, rather than just claiming it.

---

## Phases

| Phase | What was built | Write-up |
|---|---|---|
| 0 | Environment, conventions, architecture and source dictionary | [architecture](architecture.md), [source systems](source_systems.md) |
| 1 | Synthetic SAP / Oracle / QMS generator with planted defects and a truth folder | [walkthrough](phases/phase-1-walkthrough.md), [build order and Python](phases/phase-1-build-and-python-guide.md) |
| 2 | Bronze ingestion with three-way load reconciliation | [walkthrough](phases/phase-2-walkthrough.md) |
| 3 | Silver: typing, units, currency, dedupe, DQ rules, quarantine, row conservation | [walkthrough](phases/phase-3-walkthrough.md) |
| 4 | Cross-ERP supplier, part, commodity and inspection matching | [walkthrough](phases/phase-4-walkthrough.md) |
| 5 | Gold star schema in SQL, on-time delivery matching truth on every line | [walkthrough](phases/phase-5-walkthrough.md) |
| 6 | Databricks job + Azure Data Factory, Key Vault, alerts, failure drills | [walkthrough](phases/phase-6-walkthrough.md) |
| 7 | Power BI scorecard, data quality page, paginated report | [walkthrough](phases/phase-7-walkthrough.md) |
| 8 | CI, report logic tested against truth, incident write-ups, runbook | [walkthrough](phases/phase-8-walkthrough.md) |

---

## Setting up to rebuild it

| # | Task | Notes |
|---|---|---|
| 1 | **Windows: WSL 2 + Ubuntu 24.04** (`wsl --install -d Ubuntu-24.04` as administrator, restart). Linux/macOS: skip | Develop inside Linux (ADR-028) |
| 2 | Inside Linux: `sudo apt install -y python3.12-venv python3-pip openjdk-17-jdk-headless`; set `JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64` | Java is needed for local PySpark tests |
| 3 | Clone into `~/projects`, create `.venv`, `pip install -r requirements-dev.txt`, `bash scripts/setup_git_filters.sh` | Not under `/mnt/c`: Windows files are slow from Linux. The Git filter keeps workspace details out of commits |
| 4 | `python -m generator`, then `pytest -q` (or `pytest -q -m "not slow"`) | About 8 minutes for the full suite |
| 5 | **Databricks Free Edition**: create the catalog with `notebooks/00_setup.sql`, add the repo as a Git folder, deploy the job with `scripts/deploy_job.sh` | See [databricks/jobs/README.md](../databricks/jobs/README.md) |
| 6 | **Azure** (optional): resource group, Data Factory, Key Vault; set a budget alert first | See the [Phase 6 walkthrough](phases/phase-6-walkthrough.md) and the [runbook](runbook.md) |
| 7 | **Power BI Desktop** + **Report Builder** (Windows) | See [powerbi/README.md](../powerbi/README.md) |

---

## How the phases map to the requirements of a data engineering role

| Requirement | Where it's shown |
|---|---|
| Data warehousing | Phase 5, [data model](data_model.md) |
| SQL | Phases 3, 5; `sql/` |
| ETL/ELT | Phases 2, 3 |
| Integration development (ADF; SSIS-style orchestration) | Phase 6; integration logic in Phases 2–4 |
| Reporting: Power BI, SSRS-style paginated reports | Phase 7 |
| Databricks, PySpark, Delta Lake | Phases 2–5 |
| Multiple disparate ERP and business systems | Phases 1, 4 |
| Requirements to technical specs | Every `phase-N-*-spec.md` |
| Root cause analysis | [incident write-ups](incidents/), walkthrough problem tables |
| Testing and code review | CI on every PR, known-answer tests, PR history |
| Documentation | `docs/`, [decision log](decisions.md), [runbook](runbook.md) |
