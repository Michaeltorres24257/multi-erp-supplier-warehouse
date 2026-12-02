"""Static reference lists the generator draws from.

Everything here is fictional. The company "Lakeview Aerospace Components" and
all supplier names are invented; any resemblance to real firms is accidental.
"""

COMPANY_NAME = "Lakeview Aerospace Components"

# Two plants, two ERPs. The story: Lakeview runs SAP at its original plant and
# acquired a West plant that still runs Oracle E-Business Suite.
PLANTS = {
    "A": {"plant_code": "1000", "name": "Niagara Falls, NY (East Plant)", "erp": "SAP ECC"},
    "B": {"plant_code": "204", "name": "Wichita, KS (West Plant)", "erp": "Oracle EBS"},
}

# Units of measure. Each commodity is measured by count, weight or length.
# Canonical units (what the warehouse reports in) are US customary.
CANONICAL_UOM = {"count": "EA", "weight": "LB", "length": "FT"}
# SAP stores metric/German unit codes (ST = Stueck = piece).
SAP_UOM = {"count": "ST", "weight": "KG", "length": "M"}
# Oracle stores a short code on the item and a long name on the PO line.
ORACLE_UOM_CODE = {"count": "Ea", "weight": "LB", "length": "FT"}
ORACLE_UOM_NAME = {"count": "Each", "weight": "Pound", "length": "Foot"}
# Multiply a SAP quantity by this factor to get canonical units.
SAP_TO_CANONICAL = {"count": 1.0, "weight": 2.20462, "length": 3.28084}

COMMODITIES = {
    "FASTENERS": {
        "sap_matkl": "FAST01", "oracle_category": "HARDWARE.FASTENERS", "measure": "count",
        "nouns": ["Hex Head Bolt", "Self-Locking Nut", "Flat Washer", "Blind Rivet",
                  "Socket Head Cap Screw", "Dowel Pin"],
        "specs": ["#10-32", "1/4-28", "5/16-24", "3/8-24", "M5x0.8", "M6x1.0"],
        "materials": ["A286", "Ti-6Al-4V", "CRES 316", "Inconel 718"],
        "unit_cost": (0.08, 4.50), "qty": (500, 10000, 100), "inspect_rate": 0.25,
        "sap_price_unit": 100,  # SAP prices fasteners per 100 pieces (PEINH)
    },
    "BEARINGS": {
        "sap_matkl": "BRNG01", "oracle_category": "MECHANICAL.BEARINGS", "measure": "count",
        "nouns": ["Ball Bearing", "Roller Bearing", "Spherical Bearing", "Needle Bearing"],
        "specs": ["6203", "6205", "NAS1083", "MS27641", "608ZZ"],
        "materials": ["52100 Steel", "440C", "Ceramic Hybrid"],
        "unit_cost": (12, 220), "qty": (10, 400, 10), "inspect_rate": 0.5,
        "sap_price_unit": 1,
    },
    "SEALS": {
        "sap_matkl": "SEAL01", "oracle_category": "MECHANICAL.SEALS", "measure": "count",
        "nouns": ["O-Ring", "Lip Seal", "Gasket", "Backup Ring"],
        "specs": ["AS568-012", "AS568-114", "AS568-222", "MS28775-9"],
        "materials": ["Viton", "Nitrile", "PTFE", "Silicone"],
        "unit_cost": (0.40, 25), "qty": (100, 5000, 50), "inspect_rate": 0.2,
        "sap_price_unit": 1,
    },
    "ELECTRONICS": {
        "sap_matkl": "ELEC01", "oracle_category": "ELECTRICAL.COMPONENTS", "measure": "count",
        "nouns": ["PCB Assembly", "Circular Connector", "Position Sensor", "Motor Driver Board",
                  "Resolver"],
        "specs": ["Rev A", "Rev B", "Rev C", "MIL-DTL-38999", "Class H"],
        "materials": ["FR-4", "Polyimide", "Ceramic"],
        "unit_cost": (15, 900), "qty": (5, 200, 5), "inspect_rate": 1.0,
        "sap_price_unit": 1,
    },
    "WIRE": {
        "sap_matkl": "WIRE01", "oracle_category": "ELECTRICAL.WIRE", "measure": "length",
        "nouns": ["Hookup Wire", "Shielded Cable", "Twisted Pair Cable", "Coaxial Cable"],
        "specs": ["22 AWG", "20 AWG", "24 AWG", "M22759/16", "RG-316"],
        "materials": ["PTFE Jacket", "ETFE Jacket", "Silver-Plated Copper"],
        "unit_cost": (0.30, 6.00), "qty": (500, 5000, 100), "inspect_rate": 0.2,
        "sap_price_unit": 1,
    },
    "CASTINGS": {
        "sap_matkl": "CAST01", "oracle_category": "MECHANICAL.CASTINGS", "measure": "count",
        "nouns": ["Housing Casting", "Manifold Block", "End Cap Casting", "Bracket Forging"],
        "specs": ["Rev A", "Rev B", "Rev D", "Class 2", "Class 1"],
        "materials": ["A356 Aluminum", "17-4PH", "Ti-6Al-4V", "CRES 304"],
        "unit_cost": (80, 1500), "qty": (2, 60, 2), "inspect_rate": 1.0,
        "sap_price_unit": 1,
    },
    "BAR_STOCK": {
        "sap_matkl": "RAW01", "oracle_category": "RAW.METALS", "measure": "weight",
        "nouns": ["Round Bar", "Hex Bar", "Plate", "Sheet"],
        "specs": ["1.00 in", "2.50 in", "0.250 in", "0.063 in", "AMS 4117"],
        "materials": ["Aluminum 7075-T6", "Aluminum 6061-T6", "Titanium 6Al-4V",
                      "17-4PH Stainless"],
        "unit_cost": (3, 45), "qty": (100, 2000, 50), "inspect_rate": 0.3,
        "sap_price_unit": 1,
    },
    "HYDRAULICS": {
        "sap_matkl": "HYD01", "oracle_category": "FLUID.HYDRAULICS", "measure": "count",
        "nouns": ["Check Valve", "Hose Assembly", "Filter Element", "Tube Fitting",
                  "Relief Valve"],
        "specs": ["-4 AN", "-6 AN", "-8 AN", "3000 PSI", "5000 PSI"],
        "materials": ["CRES 316", "Aluminum 2024", "Titanium"],
        "unit_cost": (10, 400), "qty": (10, 300, 5), "inspect_rate": 0.5,
        "sap_price_unit": 1,
    },
}

# Building blocks for fictional supplier names.
NAME_PREFIX = ["Apex", "Summit", "Keystone", "Allied", "Great Lakes", "Empire", "Frontier",
               "Liberty", "Atlas", "Vector", "Meridian", "Titan", "Northstar", "Ironwood",
               "Cascade", "Pinnacle", "Sterling", "Horizon", "Granite", "Riverside",
               "Precision", "Eagle", "Patriot", "Lakeland", "Bluewater", "Redstone",
               "Silverline", "Crestview", "Oakridge", "Harbor"]
NAME_CORE = {
    "FASTENERS": ["Fastener", "Bolt & Screw", "Hardware"],
    "BEARINGS": ["Bearing", "Motion"],
    "SEALS": ["Seal", "Sealing", "Elastomer"],
    "ELECTRONICS": ["Electronics", "Circuit", "Sensor"],
    "WIRE": ["Wire", "Cable", "Wire & Cable"],
    "CASTINGS": ["Castings", "Foundry", "Forge"],
    "BAR_STOCK": ["Metals", "Alloys", "Metal Supply"],
    "HYDRAULICS": ["Hydraulics", "Fluid Power", "Valve"],
}
NAME_TYPE = ["Components", "Industries", "Technologies", "Manufacturing", "Supply",
             "Systems", "Products", "Group"]
US_SUFFIX = ["Inc.", "LLC", "Corp.", "Co.", "Incorporated", "Corporation"]

LOCATIONS = [
    ("US", "Buffalo"), ("US", "Rochester"), ("US", "Cleveland"), ("US", "Pittsburgh"),
    ("US", "Erie"), ("US", "Wichita"), ("US", "Phoenix"), ("US", "Dallas"),
    ("US", "Hartford"), ("US", "Detroit"), ("US", "Los Angeles"), ("US", "Seattle"),
    ("US", "Syracuse"), ("US", "Akron"), ("US", "Tulsa"),
    ("CA", "Toronto"), ("CA", "Hamilton"), ("MX", "Monterrey"),
    ("DE", "Stuttgart"), ("DE", "Munich"), ("GB", "Birmingham"),
]
# Country -> invoicing currency for SAP purchase orders.
COUNTRY_CURRENCY = {"US": "USD", "CA": "USD", "MX": "USD", "DE": "EUR", "GB": "GBP"}
COUNTRY_SUFFIX = {"DE": "GmbH", "GB": "Ltd"}

QMS_DEFECT_CODES = ["DIM-OOT", "SURF-FIN", "MAT-CERT", "DMG-SHIP", "WRONG-PN", "PLATING",
                    "ELEC-TEST", "POROSITY"]
QMS_INSPECTORS = ["J. Kowalski", "M. Reyes", "S. Patel", "D. Nguyen", "A. Brooks",
                  "T. O'Connor", "L. Chen"]
