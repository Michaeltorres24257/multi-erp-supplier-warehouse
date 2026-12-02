# Phase 1: Build Order and the Python Behind It

Companion to [`phase-1-walkthrough.md`](phase-1-walkthrough.md). That doc explains
*what each file does*; this one explains **the order you'd build it in** and
**the Python techniques behind it**.

---

# Part 1: How to build Phase 1 from scratch, step by step

Each step builds on the previous one and ends with something you can check.

### Step 1: Write down the business questions
Before any code: *what should the warehouse tell people?*
Which suppliers are on time? Who's getting worse? What's past due? Who has quality problems?

**Why first:** the questions decide what data you need. On-time delivery needs promised
dates and receipt dates; quality needs inspections. Anything else is scope creep.

### Step 2: Research and document the source systems → `docs/source_systems.md`
Look up how SAP and Oracle actually store purchasing data (EKKO/EKPO/MSEG,
PO_HEADERS/PO_LINES), their column names and quirks, and write them down **before coding**.

**Why second:** this is the *contract* the generator must produce. It forces decisions
("SAP dates are `YYYYMMDD` strings") up front instead of improvising in code. It's also
the job duty *"translate business requirements into technical specifications."*

### Step 3: Design the truth model on paper
What exists in the real world, ignoring ERPs: Supplier, Part, PO line → Receipts → Inspection.

**Why:** this becomes `world.py` and `simulate.py`. Separating *what happened* from
*how each system records it* is the key design decision (ADR-003).

### Step 4: Settings and vocabulary → `config.py`, `catalog.py`
Every tunable number in one config object; domain lists (commodities, units, names) in a catalog.

**Check:** you can read the whole simulation's assumptions in two short files.

### Step 5: Build the world → `world.py`
Suppliers, parts, who sells what; which ERP each lives in; system-specific IDs.

**Check:** print a few suppliers and parts. Do names look real? Does every part have a supplier?

### Step 6: Simulate the business → `simulate.py`
POs over 18 months; for each line: cancelled? late? partial? inspected?

**Check:** compute summary numbers (on-time %, fail %) **before** writing any ERP files.
This is where two problems were caught: a 25% inspection failure rate (unrealistic) and
degrading suppliers with too few deliveries to show a trend. Validate the business logic
before building on top of it.

### Step 7: Write the truth files → `truth.py`
The simplest output, and the answer key everything after it is checked against.

### Step 8: Render one source at a time → `erp_a_sap.py`, `erp_b_oracle.py`, `qms.py`
For each: write it **clean** to match the spec from Step 2, check it, **then** add defects.

**Why clean first:** if you add defects immediately, you can't tell an intended defect from a bug.

### Step 9: Record every defect in the manifest
Each injected defect records its type, count, and exact keys.

**Why:** defects you planted but didn't record are just bugs. The manifest makes the project testable.

### Step 10: Tie it together → `__main__.py`
`python -m generator --seed 42`: one random stream per stage, run every step, write the manifest.

### Step 11: Write the tests → `tests/test_generator.py`
In order of importance:
1. Determinism (same seed → identical files)
2. Manifest honesty (re-detect each defect independently and compare)
3. Realism (zero-padded keys, units, messy QMS)
4. Business story (degrading suppliers really degrade)

### Step 12: Record decisions as you go → `docs/decisions.md`
Write each ADR when you make the choice, while the reasoning is fresh.

> **The pattern:** questions → contract → model → build in layers → check each layer → test → document.
> It applies to every data project.

---

# Part 2: The Python you should be able to explain

- **Tier 1:** explain fluently, without notes (the core ideas).
- **Tier 2:** recognize and explain if asked.
- **Tier 3:** nice to know.

Most impressive to mention unprompted: **#4, #7, #14**. Each shows you understand *why*
subtle bugs happen, not just how to write code that runs.

## Tier 1: Must explain

### 1. `@dataclass` for structured records (`world.py`, `simulate.py`)
```python
@dataclass
class Supplier:
    supplier_id: str
    legal_name: str
    on_time_rate: float
```
**What:** auto-creates a class with these fields, a constructor, and readable printing.
**Why:** suppliers, parts, PO lines and receipts have fixed fields. Dataclasses make that
structure explicit, and typos (`supplier.on_tme_rate`) fail loudly. Cleaner than dicts.

### 2. `frozen=True` on the config (`config.py`)
```python
@dataclass(frozen=True)
class GeneratorConfig:
    seed: int = 42
```
**What:** read-only after creation; `cfg.seed = 7` raises an error.
**Why:** settings must not change mid-run, or the output won't match the settings recorded
in the manifest. Variants are new copies: `replace(GeneratorConfig(), seed=7)`.

### 3. Seeded, separate random generators (`__main__.py`)
```python
def rng(stage: str) -> random.Random:
    return random.Random(f"{cfg.seed}:{stage}")
```
**What:** an independent random generator per stage, seeded from e.g. `"42:sap"`.
**Why:** same seed = identical output; separate streams keep stages independent (changing
SAP code doesn't reshuffle Oracle data). Avoids the global `random.random()`, which is
shared state any code could disturb.

### 4. Sorting before random choices (`erp_a_sap.py`, `world.py`)
```python
orphan_pos = rng.sample(sorted(headers), cfg.sap_orphan_vendor_headers)
for system in sorted(wanted):
```
**What:** fixes the order of items before picking randomly from them.
**Why:** Python **sets** have no guaranteed order, and for strings the order can change
between runs (Python randomizes string hashing for security). A random pick from an
unordered collection can therefore differ between runs *even with the same seed*.
Sorting first guarantees reproducibility.
> Strong answer to *"What could break reproducibility?"*

### 5. Dictionaries as lookup indexes (`world.py`, renderers)
```python
self._sup_idx = {s.supplier_id: s for s in self.suppliers}
line_idx = {(ln.po_id, ln.line_no): ln for ln in lines}
```
**What:** find a record by key instantly: `line_idx[("A-000123", 2)]`.
**Why:** searching a list for each of ~4,000 receipts means millions of comparisons; a dict
lookup is effectively instant. Same idea as **an index on a database table**. The second
uses a **composite key** (PO + line), like a two-column primary key.

### 6. Generator expressions to stream rows (renderers)
```python
write_csv(path, header, ([s.sap_lifnr, s.sap_name] for s in vendors), ";")
```
**What:** `( ... for ...)` in parentheses produces one row at a time instead of building a full list.
**Why:** memory efficiency. Irrelevant for 44 vendors, but the habit scales to millions of
rows. The same streaming idea Spark uses at larger scale.

### 7. Standard `csv`/`json` modules, not pandas (`writers.py`)
```python
w = csv.writer(f, delimiter=delimiter, lineterminator="\n")
f.write(json.dumps(rec, separators=(",", ":")) + "\n")
```
**What:** CSV with a configurable delimiter (`;` SAP, `,` QMS); JSON Lines, one compact object per line.
**Why:** no dependencies (ADR-007) and exact control over format, since the formats *are* the
point. `lineterminator="\n"` (CSV) and `newline=""` / `newline="\n"` (JSON) turn off Python's
text-mode newline translation, which would otherwise write `\r\n` on Windows. That makes the
output **byte-identical on Windows and Linux**, not just the same row counts.

> **Correction (found in the Phase 2 review):** originally only the CSV writer did this. The JSON
> files (`.jsonl`, `_manifest.json`, `_control.json`) were written in default text mode, so on
> Windows they had `\r\n` endings. Nothing broke (Spark reads both, counts were equal), which is
> exactly why it went unnoticed: comparing row counts across machines can't detect it. A test now
> asserts that no generated file contains `\r`, which fails on Windows if this ever regresses.

### 8. Zero-padded IDs with f-strings (`world.py`)
```python
f"{100027:010d}"   # → "0000100027"   (SAP LIFNR)
f"{100011:018d}"   # → "000000000000100011"   (SAP MATNR)
```
**What:** formats a number as fixed-width text padded with zeros.
**Why:** SAP really stores keys this way. It's why bronze reads **everything as strings**:
read `0000100027` as a number and it becomes `100027`, and joins fail. The QMS file shows
this damage already: Excel stripped the zeros from part numbers.

## Tier 2: Should recognize and explain

### 9. `dict.setdefault` for grouping
```python
sources.setdefault((system, s.supplier_id), []).append(p.part_id)
```
"Get this key's list, creating it if missing, then append." Python's version of `GROUP BY`;
also builds Oracle's nested PO → LINES structure.

### 10. `@property` for computed values (`simulate.py`)
```python
@property
def received_qty(self) -> float:
    return sum(r.qty for r in self.receipts)
```
Looks like a field, calculated on each read. Storing it separately could drift out of sync
with the receipts. Like a **computed column or view** instead of a stored total.

### 11. Weighted random choice
```python
sid = rng.choices(active, weights)[0]
```
Busier suppliers get picked more often. Realistic, and it's what makes the degrading-supplier trend visible.

### 12. Realistic distributions
```python
cost = lo * (hi / lo) ** rng.random()          # log-uniform
days_late = round(rng.triangular(1, 45, 4))    # triangular
```
- **Log-uniform:** most parts cheap, a few expensive, like a real catalog.
- **Triangular (min 1, max 45, mode 4):** usually a few days late, sometimes weeks, rarely 45.

> *"I chose distributions that match how prices and delays actually behave."*

### 13. Dates and time zones
```python
promised = po_date + timedelta(days=sup.lead_time_days + rng.randint(-3, 7))
CST = timezone(timedelta(hours=-6))
datetime.combine(d, t, CST).isoformat()   # "2025-05-29T15:12:04-06:00"
```
Date math drives on-time delivery. The `-06:00` offset is a deliberate quirk: convert to
plant-local date correctly, or receipts near midnight land on the wrong day.

### 14. `copy.deepcopy` for duplicate PO versions (`erp_b_oracle.py`)
```python
old = copy.deepcopy(po)
old["LINES"][0]["QUANTITY"] = ...
```
A shallow copy would **share** the inner `LINES` list, so changing the old version's
quantity would also change the current version and silently corrupt the truth.
Classic Python trap with nested data.

## Tier 3: Nice to know

| # | Technique | Where | What / why |
|---|---|---|---|
| 15 | `python -m generator` + `__main__.py` | `generator/` | Makes the folder a runnable package with a clean command |
| 16 | `argparse` | `__main__.py` | Parses `--seed`, `--out`; auto `--help` |
| 17 | `pathlib.Path` | everywhere | `out / "MSEG.csv"` joins paths correctly on Windows *and* Linux |
| 18 | Walrus `:=` | `world.py` | Assign + test in one step: regenerate item numbers until unique |
| 19 | `nonlocal` | `erp_a_sap.py` | Inner `movement()` increments the outer SAP document counter |
| 20 | pytest fixture `scope="module"`, `tmp_path` | tests | Generate once for all tests; throwaway folders never touch real `data/` |
| 21 | `hashlib.sha256` over all files | tests | One fingerprint of every byte, the simplest proof of reproducibility |

---

## Self-check
Close this doc and explain Tier 1 #1–8 out loud, two or three sentences each.
If you can, you understand the generator.
