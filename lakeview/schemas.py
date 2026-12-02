"""Explicit JSON schemas for the Oracle E-Business Suite extracts.

Bronze keeps the types the API already sent. An id, a quantity, or a price
is a JSON number, so it stays a number. Timestamps stay strings:
``CREATION_DATE``, ``LAST_UPDATE_DATE``, ``PROMISED_DATE`` and
``TRANSACTION_DATE`` are text until silver. Parsing them is business logic
(plant-local calendar dates) and does not belong in the receipt layer
(ADR-015). ``SEGMENT1`` is a display number and is not always numeric
(item numbers look like ``LV-98635``), so it is a string too.

Field names match the generator's JSON keys, uppercase included. The reader
sanitizes top-level names afterwards. The schema has to name the keys in
the file; a lowercased schema would not be that contract.

Spark drops JSON keys that are not listed here and fills a missing field
with null, without failing the load. These structs are the contract
``read_jsonl_source`` enforces, and the schema tests compare them to a
real landing line so a renamed source column is caught.

Every field is nullable. A null in the file is still a row the source
sent. Rejecting it is a silver data-quality rule, not a bronze schema rule.
"""

from __future__ import annotations

from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Type rule, applied by field name to match generator/erp_b_oracle.py:
#   names ending in _ID (includes ORG_ID and ORGANIZATION_ID) -> long
#   QUANTITY, UNIT_PRICE -> double
#   LINE_NUM -> int
#   every other field, including timestamps and SEGMENT1 -> string

# ap_suppliers.jsonl. One object per supplier.
ORACLE_AP_SUPPLIERS_SCHEMA = StructType(
    [
        StructField("VENDOR_ID", LongType()),
        StructField("SEGMENT1", StringType()),
        StructField("VENDOR_NAME", StringType()),
        StructField("VENDOR_TYPE_LOOKUP_CODE", StringType()),
        StructField("ENABLED_FLAG", StringType()),
        StructField("COUNTRY", StringType()),
        StructField("CITY", StringType()),
        StructField("CREATION_DATE", StringType()),
    ]
)

# mtl_system_items.jsonl. One object per item. ATTRIBUTE1 is the
# manufacturer part number (a flexfield), stored as text.
ORACLE_ITEMS_SCHEMA = StructType(
    [
        StructField("INVENTORY_ITEM_ID", LongType()),
        StructField("ORGANIZATION_ID", LongType()),
        StructField("SEGMENT1", StringType()),
        StructField("DESCRIPTION", StringType()),
        StructField("PRIMARY_UOM_CODE", StringType()),
        StructField("ITEM_CATEGORY", StringType()),
        StructField("ATTRIBUTE1", StringType()),
        StructField("INVENTORY_ITEM_STATUS_CODE", StringType()),
    ]
)

# Element of purchase_orders.jsonl LINES. The API returns lines nested on
# the header, and bronze keeps that array. This is not its own file.
_ORACLE_PO_LINE_SCHEMA = StructType(
    [
        StructField("PO_LINE_ID", LongType()),
        StructField("LINE_NUM", IntegerType()),
        StructField("ITEM_ID", LongType()),
        StructField("QUANTITY", DoubleType()),
        StructField("UNIT_MEAS_LOOKUP_CODE", StringType()),
        StructField("UNIT_PRICE", DoubleType()),
        StructField("PROMISED_DATE", StringType()),
        StructField("CANCEL_FLAG", StringType()),
    ]
)

# purchase_orders.jsonl. One object per PO version (the same PO_HEADER_ID
# can appear twice). LINES stays an array; silver explodes it.
ORACLE_PURCHASE_ORDERS_SCHEMA = StructType(
    [
        StructField("PO_HEADER_ID", LongType()),
        StructField("SEGMENT1", StringType()),
        StructField("VENDOR_ID", LongType()),
        StructField("ORG_ID", LongType()),
        StructField("CURRENCY_CODE", StringType()),
        StructField("AUTHORIZATION_STATUS", StringType()),
        StructField("CREATION_DATE", StringType()),
        StructField("LAST_UPDATE_DATE", StringType()),
        StructField("LINES", ArrayType(_ORACLE_PO_LINE_SCHEMA)),
    ]
)

# rcv_transactions.jsonl. One object per receipt or return.
ORACLE_RCV_TRANSACTIONS_SCHEMA = StructType(
    [
        StructField("TRANSACTION_ID", LongType()),
        StructField("TRANSACTION_TYPE", StringType()),
        StructField("PO_HEADER_ID", LongType()),
        StructField("PO_LINE_ID", LongType()),
        StructField("QUANTITY", DoubleType()),
        StructField("UNIT_OF_MEASURE", StringType()),
        StructField("TRANSACTION_DATE", StringType()),
        StructField("ORGANIZATION_ID", LongType()),
    ]
)

# Keys are bronze table names (lakeview.config.SOURCES), not file names.
# The ingest step looks a schema up by BronzeSource.table.
ORACLE_SCHEMAS: dict[str, StructType] = {
    "oracle_ap_suppliers": ORACLE_AP_SUPPLIERS_SCHEMA,
    "oracle_items": ORACLE_ITEMS_SCHEMA,
    "oracle_purchase_orders": ORACLE_PURCHASE_ORDERS_SCHEMA,
    "oracle_rcv_transactions": ORACLE_RCV_TRANSACTIONS_SCHEMA,
}
