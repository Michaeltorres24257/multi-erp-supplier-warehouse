# Source Systems: Data Dictionary and Known Quirks

All sources land in `data/landing/<source>/extract_date=YYYY-MM-DD/`.
Row counts below are from the default run (`--seed 42`); check
`data/_manifest.json` for the exact numbers of any run.

---

## ERP A: SAP ECC (East Plant, plant code `1000`)

**Format:** semicolon-delimited CSV, header row, UTF-8. All values should be read
as **strings** first (keys have leading zeros that numeric parsing would destroy).

| File | SAP table | Grain | Key | Notes |
|---|---|---|---|---|
| `LFA1.csv` | Vendor master | 1 row per vendor | `LIFNR` | `NAME1` upper case, max 35 chars |
| `T023T.csv` | Material group text | 1 row per group | `MATKL` | Commodity lookup |
| `MARA.csv` | Material master | 1 row per material | `MATNR` | `MFRPN` = manufacturer part # (cross-ERP key) |
| `EKKO.csv` | PO header | 1 row per PO | `EBELN` | `LIFNR` vendor, `BEDAT` PO date, `WAERS` currency |
| `EKPO.csv` | PO item | 1 row per PO line | `EBELN`+`EBELP` | Qty, price, promised date |
| `MSEG.csv` | Material document (goods movements) | 1 row per movement | `MBLNR` | Receipts, reversals, returns |

### Column reference

| Column | Meaning | Example | Watch out |
|---|---|---|---|
| `LIFNR` | Vendor number | `0000100027` | 10 chars, zero-padded |
| `NAME1` | Vendor name | `GREAT LAKES FASTENER SUPPLY CORPORA` | **Truncated at 35 chars**, which can cut a legal suffix in half |
| `MATNR` | Material number | `000000000000100011` | 18 chars, zero-padded |
| `MATKL` | Material group | `FAST01` | Join to `T023T` |
| `MEINS` | Unit of measure | `ST`, `KG`, `M` | `ST` = *Stück* (piece) |
| `EBELN` / `EBELP` | PO number / item | `4500000001` / `00010` | Items step by 10 |
| `BEDAT` | PO date | `20250530` | `YYYYMMDD` string |
| `WAERS` | Currency | `USD`, `EUR`, `GBP` | Non-USD for DE/GB vendors |
| `MENGE` | Quantity (in `MEINS`) | `4750.000` | Can be `0` (defect) |
| `NETPR` | Net price **per `PEINH` units** | `10.73` | Not per unit! |
| `PEINH` | Price unit | `1` or `100` | Fasteners are priced per 100 |
| `EINDT` | Promised delivery date | `20250626` | `00000000` = no date |
| `LOEKZ` | Deletion indicator | `L` or blank | `L` = line cancelled |
| `BWART` | Movement type | `101` / `102` / `122` | Receipt / reversal / return |
| `BUDAT` | Posting date | `20250606` | Receipt date |

### Business rules
- **Net received qty** = Σ`101` − Σ`102`. (`122` returns are tracked separately
  for quality; they don't change *when* the supplier delivered.)
- `LOEKZ = 'L'` lines are cancelled: exclude from open/past-due backlog and OTD.
- Unit price in PO currency per SAP unit = `NETPR / PEINH`.
- Canonical qty = `MENGE × factor` (KG→LB 2.20462, M→FT 3.28084).
- Canonical unit price = `NETPR / PEINH / factor`.

### Injected defects
| Defect | Manifest key | Expected handling |
|---|---|---|
| Exact duplicate `MSEG` rows | `duplicate_goods_movements` | Deduplicate; count in DQ log |
| `EKKO.LIFNR` not in `LFA1` | `orphan_vendor_po` | Quarantine or map to "Unknown supplier" |
| `EINDT = '00000000'` | `null_delivery_date` | NULL; exclude from OTD; flag |
| `MENGE = 0` | `zero_quantity` | Quarantine line |

---

## ERP B: Oracle E-Business Suite (West Plant, organization `204`)

**Format:** JSON Lines (one JSON object per line), as returned by a REST API.

| File | Oracle object | Grain | Key | Notes |
|---|---|---|---|---|
| `ap_suppliers.jsonl` | `AP_SUPPLIERS` | 1 per supplier | `VENDOR_ID` | `SEGMENT1` = supplier number |
| `mtl_system_items.jsonl` | `MTL_SYSTEM_ITEMS_B` | 1 per item | `INVENTORY_ITEM_ID` | `ATTRIBUTE1` = MFR part # |
| `purchase_orders.jsonl` | `PO_HEADERS_ALL` + `PO_LINES_ALL` | 1 per PO **version** | `PO_HEADER_ID` | **Nested `LINES` array** |
| `rcv_transactions.jsonl` | `RCV_TRANSACTIONS` | 1 per transaction | `TRANSACTION_ID` | `RECEIVE` / `RETURN TO VENDOR` |

### Key columns
| Column | Meaning | Watch out |
|---|---|---|
| `VENDOR_ID`, `ITEM_ID`, `PO_HEADER_ID`, `PO_LINE_ID` | Internal surrogate ids | Use these for joins |
| `SEGMENT1` | Human-facing number (supplier #, item #, PO #) | The QMS sheet uses these |
| `PRIMARY_UOM_CODE` | Item unit code | `Ea`, `LB`, `FT` |
| `UNIT_MEAS_LOOKUP_CODE` / `UNIT_OF_MEASURE` | Unit **name** on PO lines / receipts | `Each`, `Pound`, `Foot` |
| `CREATION_DATE`, `LAST_UPDATE_DATE`, `TRANSACTION_DATE` | ISO-8601 timestamps | `-06:00` offset (Central) |
| `PROMISED_DATE` | Promised delivery | Timestamp at local midnight |
| `CANCEL_FLAG` | `Y` / `N` | `Y` = cancelled line |
| `AUTHORIZATION_STATUS` | `APPROVED` / `IN PROCESS` | Older versions are `IN PROCESS` |

### Business rules
- Explode `LINES` to get one row per PO line.
- Same `PO_HEADER_ID` may appear multiple times → **keep the row with the latest
  `LAST_UPDATE_DATE`** (classic change-data-capture dedupe).
- Dates: take the local calendar date of the timestamp (it's already in plant time).
- All West plant POs are in USD.

### Injected defects
| Defect | Manifest key | Expected handling |
|---|---|---|
| PO exported in 2 versions | `po_multiple_versions` | Latest-wins dedupe |
| `RECEIVE` dated before PO creation | `receipt_before_po` | Quarantine transaction |

---

## QMS: Quality inspection spreadsheet (both plants)

**Format:** comma CSV exported from a shared Excel workbook. `supplier_inspections.csv`.

| Column | Meaning | Mess to handle |
|---|---|---|
| `Inspection ID` | `QI-000123` | Duplicates exist |
| `Insp Date` | Inspection date | `11/03/2026`, `2026-11-03`, `03-Nov-26` |
| `Supplier` | Typed supplier name | Abbreviations, CAPS, typos |
| `PO Number` | SAP `EBELN` or Oracle PO `SEGMENT1` | ~10% blank |
| `Part #` | SAP MATNR (zeros dropped), Oracle item #, **or** MFR part # | Try all three |
| `Plant` | `East`, `Plant 1000`, `NF`, `West`, `Plant 204`, `Wichita`... | Map to plant code |
| `Qty Inspected ` | **Trailing space in header** | Trim column names |
| `Qty Rejected` | Units rejected | Can exceed inspected (defect) |
| `Result` | Pass/PASS/Accepted, Fail/Rejected/REJECT, Conditional/Cond. Accept/UAI | Map to PASS / CONDITIONAL / FAIL |
| `Defect Code` | `DIM-OOT`, `SURF-FIN` ... | Blank when passed |

**Matching an inspection to a PO line:** the PO number plus the part (any of the
three part references) identifies the line. When the PO number is blank, fall back to
supplier + part + nearest receipt date.

### Injected defects
| Defect | Manifest key | Expected handling |
|---|---|---|
| Supplier name typo | `unmatchable_supplier_name` | Resolve via PO number if present; else report |
| Rejected > inspected | `rejected_exceeds_inspected` | Quarantine row |
| Duplicate Inspection ID | `duplicate_inspection_id` | Keep first; log |
| Blank rows | `blank_rows` | Drop |

---

## Reference data (`data/landing/reference/`)
| File | Purpose |
|---|---|
| `uom_conversions.csv` | Source unit → canonical unit factor, per system |
| `fx_rates.csv` | Monthly USD per EUR / GBP / USD |
| `supplier_xref_overrides.csv` | Steward-approved Oracle↔SAP supplier matches that rules can't find |

## Truth (`data/_truth/`): tests only, never read by the pipeline
`suppliers.csv`, `parts.csv`, `po_lines.csv` (incl. true `on_time`), `receipts.csv`, `inspections.csv`.
