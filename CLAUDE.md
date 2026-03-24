# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

This is a personal SQL dataset repository for EPCVIP analytics work. All files are Trino/Athena SQL queries run against the `dois_prod_curated_parquet` schema. There are no build steps, linters, or test runners — queries are validated by running them directly.

## Running Queries

Use the `mcp__claude_ai_EPCVIP__query` tool to run SQL queries against the data warehouse. For exploring data sources and schema, use `aqs://data-sources`.

## SQL Conventions

### File Header Format
All SQL files start with a version header comment:
```sql
/* dataset_name - v0.x.x
 * @Author: Cesar
 * @Updated: YYYY-MM-DD
 */
```

### Backfill / Incremental Pattern
Most datasets use an `options` CTE to toggle between backfill (historical load) and incremental (recent hours) modes. The backfill flag is a timestamp comparison against `NOW()`:

```sql
options AS (
    SELECT NOW() < TIMESTAMP '2026-03-16 17:30:00 US/Pacific' AS backfill
),
date_params AS (
    SELECT
        IF((SELECT backfill FROM options),
            date_format(date_add('day', -21, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC', '%Y-%m-%d %H'),
            date_format(date_add('hour', -3, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC', '%Y-%m-%d %H')
        ) AS st,
        ...
    )
```

When updating a dataset, advance the backfill timestamp to `NOW()` so the next scheduled run switches to incremental mode.

### Timezone Handling
- Business/display timezone: `US/Pacific`
- Storage timezone: UTC (partition columns `date` + `hour` are UTC)
- Convert Pacific → UTC for WHERE clause filters:
  ```sql
  at_timezone(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific'), 'UTC')
  ```
- Older style uses `with_timezone(..., 'US/Pacific')` then casts to TIMESTAMP

### Date Partition Filtering
Tables partition on `date` (DATE) and `hour` (VARCHAR, 2-digit). Filter using the reconstructed timestamp pattern above, or `timezone = 'US_Pacific'` where available.

### Deduplication
Use `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` CTEs, then filter `WHERE rn = 1`. Window functions and `ARBITRARY()` are common for picking representative values within groups.

## Repository Structure

- `datasets/*.sql` — production SQL datasets, each is a standalone query
- `datasets/microservice log_summary/` — microservice-specific log aggregation queries
- `datasets/tests/` — Jupyter notebooks (`.ipynb`) and CSV fixtures for manual validation
- `datasets/*/cache/` — cached Athena query results (`.csv` + `.csv.call.rds`), not committed intentionally

## Key Tables (dois_prod_curated_parquet)

| Table | Description |
|---|---|
| `fact_attempt` | Raw attempt events |
| `mtx_attempt_partner_affiliate` | Attempt metrics by partner/affiliate |
| `mtx_attempt_overall` | Overall attempt metrics |
| `mtx_conversion` | Conversion events |
| `mtx_campaign_evaluation_agg` | Campaign evaluation rule results |
| `dim_affiliate`, `dim_campaign`, `dim_partner` | Dimension lookups |
