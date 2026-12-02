# Phase 1 Walkthrough: The Synthetic Source Generator

> Companion: [build order and the Python behind it](phase-1-build-and-python-guide.md)

**Status:** ✅ Built and tested (12 tests passing).
**Goal of this doc:** after reading it you can explain every file in `generator/`
and defend every choice. Read it with the code open side by side.

---

## 1. What it does, in one paragraph
`python -m generator` invents a supplier base and parts catalog, simulates 18
months of purchase orders, deliveries and inspections, then writes the results
three ways: as an **SAP extract**, an **Oracle API export**, and a **quality
spreadsheet**. It also writes a **manifest** (what defects were planted, and where)
and a **truth** folder (the correct answers), so later phases can be tested.

## 2. Run it
```bash
python -m generator              # writes ./data (seed 42)
python -m pytest -q              # 12 tests
```

Default run produces ~4,000 PO lines, ~3,900 receipts, ~1,900 inspections,
60 suppliers (22 in both ERPs, 3 only matchable via steward overrides), 400 parts.

## 3. The flow

```
config.py ──► world.py ──► simulate.py ──┬──► erp_a_sap.py    ──► landing/erp_a_sap/...
 (settings)   (suppliers,   (POs,        ├──► erp_b_oracle.py ──► landing/erp_b_oracle/...
              parts, who    deliveries,  ├──► qms.py          ──► landing/qms/...
              sells what)   inspections) ├──► reference.py    ──► landing/reference/...
                                         └──► truth.py        ──► _truth/ (tests only)
                                 __main__.py ties it together and writes _manifest.json
```

## 4. File by file

### `config.py`: every knob in one place
A frozen `dataclass`, so settings can't be changed mid-run by accident.
It holds volumes (60 suppliers, 400 parts, 900 SAP POs, 650 Oracle POs), business
behavior (15% partial shipments, 3% cancellations) and **defect rates**.
*Why:* a reviewer can see the whole simulation's assumptions in 40 lines.

### `catalog.py`: the vocabulary
Commodities (fasteners, bearings, castings...), their units, price ranges,
typical order quantities and how often Quality inspects them (electronics and
castings 100%, seals 20%). Also the word lists used to build supplier names.
*Why:* keeps "domain knowledge" separate from logic. To add a commodity you
edit data, not code.

Key detail: `SAP_TO_CANONICAL` holds the conversion factors (KG→LB 2.20462,
M→FT 3.28084). The same factors are published to `uom_conversions.csv` for the pipeline.

### `world.py`: the real world
- **`_build_suppliers`**: creates 60 suppliers, each with a home country/currency,
  1-2 commodities, and *hidden traits*: `on_time_rate`, `reject_rate`,
  `lead_time_days`. Then decides which ERP(s) each one is set up in (~35% in both).
- **Hard matches**: ~15% of shared suppliers get an Oracle name like
  `"LA Components"` instead of `"Liberty Alloys Components Inc."`. No rule can match
  that, which is why `supplier_xref_overrides.csv` exists (ADR-010).
- **`_assign_sources`**: the *approved source list*: which supplier sells which part
  to which plant. Parts sold to both plants prefer suppliers who are in both ERPs (realistic).
- **`_pick_degrading_suppliers`**: picks 3 of the 12 *busiest* suppliers and makes
  them degrade in the last 6 months. **It has to be busy suppliers.** The first
  version picked randomly and got suppliers with only 2-8 deliveries, so the
  trend was invisible. That bug was caught by checking the output, and a test
  now guards it (`test_degrading_suppliers_actually_degrade`).
- **`_assign_system_ids`**: gives each supplier/part its SAP and Oracle ids, in each
  system's style (SAP zero-padded, Oracle integer surrogate + display number).

### `simulate.py`: what happened
For each plant, creates PO headers spread over 18 months, 1-5 lines each, then
`_deliver()` decides each line's fate:

1. 3% cancelled → no receipts.
2. 4% of past-due lines never ship → **past-due backlog**.
3. Roll against the supplier's `on_time_rate` (55% if degrading and recent):
   on time = arrive 0-5 days early; late = 1-45 days late, usually ~4 (triangular distribution).
4. 15% arrive in two partial shipments.
5. Anything arriving after the extract date hasn't happened yet → **open PO**.
6. Each receipt may be inspected (rate by commodity); rejections are random draws using the
   supplier's `reject_rate` (×5 if degrading and recent, so quality and delivery decline together).

Also builds a monthly **FX table** (EUR, GBP) as a small random walk.

*Why it matters:* the simulation encodes **cause and effect** (a degrading
supplier is late *and* rejects more), so the dashboard has a real story to find.

### `ids.py`: one place for document numbers
SAP PO `4500000123`, item `00010`; Oracle `PO_HEADER_ID 50123`, PO number `700123`.
Every renderer and the QMS sheet use these functions so cross-references always agree.

### `erp_a_sap.py`: how SAP would store it
Writes six semicolon files with SAP table/column names. Notable logic:
- **Units/prices:** quantity divided by the conversion factor (LB→KG), price multiplied by
  factor × `PEINH`. That's why the pipeline must reverse it.
- **Movements:** every receipt is a `101`. 2% are posted, reversed (`102`), re-posted.
  Failed inspections create a `122` return.
- **Defects:** orphan vendors, `00000000` dates, zero quantities, duplicate MSEG rows,
  each recorded with exact keys.

### `erp_b_oracle.py`: how Oracle would store it
JSON Lines, PO lines **nested** inside headers, ISO timestamps with `-06:00`.
- **Versions:** 4% of POs are written twice. The older copy is `IN PROCESS` with a
  different first-line quantity. Pipeline must keep the newest.
- **Defects:** 5 receipts dated before their PO existed.

### `qms.py`: the human-maintained spreadsheet
Randomizes everything a person would: date formats, supplier spellings, which
part number they typed, plant nicknames, result wording, blank PO numbers.
Then injects typos, impossible quantities, duplicates, and blank rows.

### `reference.py`: data stewards' files
UOM conversions, FX rates, and the supplier override crosswalk.

### `truth.py`: the answer key
Clean CSVs of the real world, including each PO line's true `on_time` value.
**Only tests read these.** The pipeline must not, or the tests would be meaningless.

### `__main__.py`: orchestration
Deletes and regenerates the output folder (so runs are reproducible), creates one
random stream per stage (`random.Random("42:sap")`, see ADR-006), runs every
renderer, and writes `_manifest.json`.

## 5. The tests (`tests/test_generator.py`)
| Test | Proves |
|---|---|
| same/different seed | Deterministic, reproducible output |
| manifest row counts | The manifest never lies about file sizes |
| duplicate / orphan / version / bad-date tests | Each injected defect count is **independently re-detected** from the files and equals the manifest |
| zero-padded keys, units | SAP and Oracle quirks are really present |
| shared parts join | Cross-ERP part matching on MFR part # works |
| QMS is messy | Mixed dates, trailing-space header, ≥8 result spellings |
| degrading suppliers | The business story is visible (≥20 recent deliveries, ≥15-point OTD drop) |

## 6. Default-run facts worth memorizing
- Overall on-time delivery ≈ **70%** (realistic for aerospace supply chains).
- Degrading suppliers fall from ≈ **75-79%** to ≈ **48-57%** on time.
- Inspection results ≈ **83% pass, 11% conditional, 5.5% fail**.
