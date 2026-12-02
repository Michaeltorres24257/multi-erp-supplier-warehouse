# Target Data Model (Gold Star Schema)

Draft. Finalized in Phase 5, but written now so every earlier phase builds toward it.

```mermaid
erDiagram
    dim_supplier ||--o{ fact_po_line : supplies
    dim_part     ||--o{ fact_po_line : ordered
    dim_plant    ||--o{ fact_po_line : "ordered by"
    dim_date     ||--o{ fact_po_line : "promised / ordered"
    fact_po_line ||--o{ fact_receipt : "received as"
    fact_receipt ||--o{ fact_inspection : "inspected in"
    dim_supplier ||--o{ fact_inspection : ""
    dim_part     ||--o{ fact_inspection : ""
```

## Dimensions

**`dim_supplier`**: one row per *real* supplier (merged across ERPs)
| Column | Notes |
|---|---|
| `supplier_key` | Surrogate key (BIGINT) |
| `supplier_name` | Best available name (SAP legal name preferred) |
| `sap_lifnr`, `oracle_vendor_id` | Source ids (nullable: supplier may be in one ERP) |
| `country`, `city` | |
| `match_method` | `NAME_RULE`, `STEWARD_OVERRIDE`, `SINGLE_SOURCE` |
| `is_unknown` | `TRUE` for the "-1 Unknown" row used by orphan facts |

**`dim_part`**: one row per manufacturer part number
| `part_key`, `mfr_part_number`, `description`, `commodity`, `canonical_uom`, `sap_matnr`, `oracle_item_num` |

**`dim_plant`**: 2 rows (+ Unknown)
| `plant_key`, `plant_code` (`1000`/`204`), `plant_name`, `source_erp` |

**`dim_date`**: standard calendar (date, week, month, quarter, fiscal fields).

## Facts

**`fact_po_line`**: grain: **one row per PO line** (accumulating snapshot)
| Column | Notes |
|---|---|
| `po_line_key` | Surrogate |
| `source_system`, `po_number`, `po_line_number` | Degenerate dimensions |
| `supplier_key`, `part_key`, `plant_key` | FKs |
| `po_date_key`, `promised_date_key`, `final_receipt_date_key` | Role-playing `dim_date` |
| `ordered_qty`, `received_qty` | Canonical units |
| `unit_price_usd`, `extended_amount_usd` | Converted at PO-month FX rate |
| `line_status` | `OPEN`, `CLOSED`, `CANCELLED` |
| `is_past_due` | Open and promised date < as-of date |
| `is_on_time` | Per ADR-012; NULL if not complete / no promised date |
| `days_late` | Final receipt − promised (negative = early) |

**`fact_receipt`**: grain: one row per receipt event (net of reversals)
| `receipt_key`, `po_line_key`, `receipt_date_key`, `received_qty`, `source_system`, `source_document` |

**`fact_inspection`**: grain: one row per inspection
| `inspection_key`, `receipt_key` (nullable), `supplier_key`, `part_key`, `plant_key`, `inspection_date_key`, `qty_inspected`, `qty_rejected`, `result`, `defect_code` |

## Headline measures (Power BI)
- **OTD %** = on-time lines ÷ completed lines with a promised date
- **Past-due backlog** = count / $ of open lines past promised date
- **Quality PPM** = rejected ÷ inspected × 1,000,000
- **Lot acceptance rate** = PASS inspections ÷ all inspections
- **Spend (USD)** by supplier, commodity, plant
