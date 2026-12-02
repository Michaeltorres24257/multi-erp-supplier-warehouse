"""Generator settings. One frozen object so a run is fully described by its config + seed."""

from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int = 42
    extract_date: date = date(2026, 11, 20)   # the "as of" date of the source extracts
    history_days: int = 540                   # ~18 months of purchasing history

    n_suppliers: int = 60
    n_parts: int = 400
    n_po_headers_a: int = 900                 # SAP (East plant)
    n_po_headers_b: int = 650                 # Oracle (West plant)
    shared_supplier_ratio: float = 0.35       # suppliers set up in BOTH ERPs
    hard_match_ratio: float = 0.15            # shared suppliers whose names won't auto-match
    degrading_suppliers: int = 3              # suppliers whose delivery gets worse lately

    # Business behaviour
    partial_receipt_rate: float = 0.15
    cancel_rate: float = 0.03
    stuck_open_rate: float = 0.04             # past due and never received
    sap_reversal_rate: float = 0.02           # receipt posted, reversed (102), re-posted

    # Injected data-quality defects (counts are recorded in _manifest.json)
    sap_duplicate_mseg_rate: float = 0.015    # extract re-sent the same rows
    sap_null_date_rate: float = 0.01          # EINDT = '00000000'
    sap_zero_qty_rate: float = 0.005          # MENGE = 0
    sap_orphan_vendor_headers: int = 3        # EKKO.LIFNR not in LFA1
    oracle_po_version_rate: float = 0.04      # same PO exported twice (older + newer)
    oracle_bad_receipt_dates: int = 5         # receipt dated before the PO existed
    qms_typo_supplier_rate: float = 0.03      # supplier name too mangled to match
    qms_bad_qty_rows: int = 4                 # rejected > inspected
    qms_blank_rows: int = 3
    qms_duplicate_ids: int = 2
