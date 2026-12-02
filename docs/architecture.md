# Architecture

## The business problem
Lakeview Aerospace Components buys parts from ~60 suppliers for two plants. Each
plant runs a different ERP, and quality results live in a spreadsheet. Nobody
can answer basic questions across the whole company:

- Which suppliers deliver on time? Is anyone getting worse?
- What's past due right now, at both plants?
- Which suppliers have quality problems, and does that correlate with late delivery?
- How much did we spend with each supplier, in one currency?

## Target architecture

```mermaid
flowchart LR
    subgraph Sources
        SAP["SAP ECC<br/>East plant<br/>CSV extracts"]
        ORA["Oracle EBS<br/>West plant<br/>JSON API export"]
        QMS["Quality spreadsheet<br/>CSV"]
        REF["Reference data<br/>UOM, FX, supplier overrides"]
    end

    subgraph Lake["Data lake (Delta tables)"]
        B["BRONZE<br/>raw, as-landed<br/>+ load metadata"]
        S["SILVER<br/>typed, cleaned, deduped<br/>canonical units/currency<br/>cross-ERP matching"]
        Q["QUARANTINE<br/>rows failing DQ rules"]
        G["GOLD<br/>star schema"]
        DQ["DQ results log"]
    end

    PBI["Power BI<br/>Supplier scorecard<br/>Past-due backlog<br/>DQ health"]

    SAP & ORA & QMS & REF -->|ingest| B
    B -->|clean + conform| S
    B -.->|failed rules| Q
    S --> G
    S -.-> DQ
    G --> PBI
    DQ --> PBI
```

### Layers (Medallion Architecture)
| Layer | Contents | Rules |
|---|---|---|
| **Landing** | Files exactly as received, partitioned by `extract_date` | Never modified |
| **Bronze** | One Delta table per source file, all columns as strings, plus `_source_file`, `_extract_date`, `_ingested_at` | No business logic. Re-runnable for any date |
| **Silver** | Typed, cleaned, deduplicated, one row per business entity; canonical units (EA/LB/FT) and USD | DQ rules applied; failures go to quarantine with a reason |
| **Gold** | Star schema: conformed dimensions + facts | Only what reporting needs; documented grain |
| **Quarantine / DQ log** | Rejected rows with rule name; per-run rule counts | Visible in Power BI, never silently dropped |

## Technology choices

| Concern | Tool | Why |
|---|---|---|
| Source simulation | Python (stdlib) | Deterministic, testable (see `decisions.md` ADR-002 to ADR-007) |
| Ingestion/orchestration | **Azure Data Factory** (Phase 6) | Named in the job posting; industry standard for Azure integration |
| Transformation | **Databricks + PySpark + Delta Lake** | Databricks is the posting's preferred skill; Delta gives ACID merges and time travel |
| Warehouse layer | **Spark SQL** on Delta (gold) | SQL-first star schema, readable by any SQL developer |
| Reporting | **Power BI** | Named in the posting; existing certification |
| Tests | pytest | Known-answer tests against `_truth/` |

> **Platform note (to confirm in Phase 2):** The plan is to build on
> **Databricks Free Edition** (no cost) for bronze → gold, and to add Azure Data
> Factory using an **Azure free account** for the orchestration phase. Check each
> product's current free-tier limits before starting Phase 2; if ADF can't trigger
> the Free Edition workspace, the fallback is ADF landing files into ADLS, with
> Databricks Workflows doing the scheduling, documented as a decision.

## Design principles
1. **Re-runnable by date.** Every step takes `extract_date` as a parameter and
   produces the same result if run twice (idempotent: `MERGE`/overwrite-partition, never blind append).
2. **Nothing disappears silently.** Every dropped or changed row is counted in the DQ log.
3. **Definitions are written down** before they're coded (see ADR-012).
4. **Reference data is data.** Units, FX, and supplier overrides live in files, not code.
5. **Provably correct.** Tests compare gold to the generator's truth.
