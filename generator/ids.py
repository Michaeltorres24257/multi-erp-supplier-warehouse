"""How canonical PO ids map to each system's document numbers.

Kept in one place so the ERP files, the QMS spreadsheet and the truth files all
agree on which source document is which.
"""


def _n(po_id: str) -> int:
    return int(po_id.split("-")[1])


# SAP: purchase orders are 10-digit numbers in the 45xxxxxxxx range; items step by 10.
def sap_ebeln(po_id: str) -> str:
    return str(4500000000 + _n(po_id))


def sap_ebelp(line_no: int) -> str:
    return f"{line_no * 10:05d}"


# Oracle: internal surrogate ids plus a human-facing PO number (SEGMENT1).
def oracle_po_header_id(po_id: str) -> int:
    return 50000 + _n(po_id)


def oracle_po_number(po_id: str) -> str:
    return str(700000 + _n(po_id))


def oracle_po_line_id(po_id: str, line_no: int) -> int:
    return oracle_po_header_id(po_id) * 10 + line_no


def source_po_number(system: str, po_id: str) -> str:
    return sap_ebeln(po_id) if system == "A" else oracle_po_number(po_id)
