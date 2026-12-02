# Gold models

Each file in this folder is one gold table. `lakeview/gold.py` reads the file, binds the parameters, and writes `gold.<model>`. Spark does not allow named parameters inside `CREATE TABLE ... AS`, so the file is a SELECT only (ADR-027).

## One SELECT

- One `SELECT` statement. CTEs are welcome.
- No `CREATE`. No semicolon at the end.

## Names

Read inputs with two-part names: `silver.<table>` and `gold.<model>`.

The notebook runs `USE CATALOG lakeview` before these queries. Local tests create `silver` and `gold` in the session catalog. The same SQL runs in both places.

The runner writes each model before it starts the next, in this order:

1. `dim_date`
2. `dim_plant`
3. `dim_supplier`
4. `dim_part`
5. `fact_po_line`
6. `fact_receipt`
7. `fact_inspection`
8. `dq_rule_summary`
9. `dq_load_summary`

A later model can read a `gold.<model>` table that appears earlier in that list.

`dq_rule_summary` and `dq_load_summary` read `dq.rule_results` and `dq.load_audit`. Those tables are append-only, so each SELECT keeps the latest `checked_at` per key. They do not filter on `:extract_date`: every extract date stays, and a second run of the same date does not.

## Parameters

Filter every dated silver input with:

```sql
WHERE _extract_date = :extract_date
```

Use `:as_of_date` for as-of logic, such as past due. The runner sets both parameters to the notebook's `extract_date`. A parameter the SELECT does not use is ignored.

## Keys

- Surrogate keys are `xxhash64(<natural key>)`. Never `row_number()`. A hash of a stable natural key is the same on every run (ADR-025).
- Unknown dimension members use key `-1`.
- When a fact cannot find a dimension row, use `COALESCE(key, -1)`.
- Date keys are `INT` `yyyyMMdd`: `CAST(date_format(d, 'yyyyMMdd') AS INT)`.
- A missing date stays NULL. "Not happened yet" is real information, not an unknown member.

## Style

- Uppercase keywords.
- One column per line in `SELECT`s.
- CTEs instead of nested subqueries.
- Joins and `GROUP BY` instead of correlated subqueries. A correlated subquery failed with an internal Spark error on this data.
