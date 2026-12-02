CREATE SCHEMA IF NOT EXISTS lakeview.landing;
CREATE SCHEMA IF NOT EXISTS lakeview.bronze;
CREATE SCHEMA IF NOT EXISTS lakeview.silver;
CREATE SCHEMA IF NOT EXISTS lakeview.gold;
CREATE SCHEMA IF NOT EXISTS lakeview.dq;
CREATE VOLUME IF NOT EXISTS lakeview.landing.files;
CREATE TABLE IF NOT EXISTS lakeview.dq.load_audit (
    table_name   STRING,
    extract_date DATE,
    file_rows    BIGINT,
    loaded_rows  BIGINT,
    status       STRING,
    checked_at   TIMESTAMP,
    expected_rows BIGINT
);
CREATE TABLE IF NOT EXISTS lakeview.dq.rule_results (
    table_name   STRING,
    rule_name    STRING,
    severity     STRING,
    failed_rows  BIGINT,
    extract_date DATE,
    checked_at   TIMESTAMP
);
