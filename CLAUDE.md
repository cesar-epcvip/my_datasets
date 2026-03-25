# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

This is a personal SQL dataset repository for EPCVIP analytics work. All files are Trino/Athena SQL queries run against the following schemas. There are no build steps, linters, or test runners — queries are validated by running them directly.

| Schema | Description |
|---|---|
| `dois_prod_processed_parquet` | Raw/processed DOIS events (applications, conversions, responses, etc.) |
| `dois_prod_curated_parquet` | Curated dimension and metric tables |
| `traffic_router_prod_curated_iceberg` | Traffic router curated data (affiliates, account managers) |
| `traffic_router_prod_processed_iceberg` | Traffic router processed data (engagements, router logs, campaigns) |

## Running Queries

Use the `mcp__claude_ai_EPCVIP__query` tool to run SQL queries against the data warehouse. For exploring data sources and schema, use `aqs://data-sources`.

## SQL Conventions

### Style
prefer tabs for spacing. use CTEs for readability. Keep comments concise and high level.

### File Header Format
All SQL files start with a version header comment:
```sql
/* dataset_name - v0.x.x
 * @Author: Cesar
 * @Updated: YYYY-MM-DD
 */
```

### Backfill / Incremental Pattern
Two patterns are used to toggle between backfill (historical load) and incremental (recent hours) modes. Prefer Pattern A.

**Pattern A — `options` CTE** (used in newer datasets like `evals_summary`):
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

**Pattern B — inline WHERE condition** (used in `funded_summary` and similar; repeated in each CTE):
```sql
WHERE
    (
        (
            NOW() > TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
            AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
                >= date_add('day', -32, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
        ) OR (
            NOW() <= TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
            AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
                >= date_trunc('month', date_add('day', -90, NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
        )
    )
```
Incremental window: -32 days. Backfill window: start of month, -90 days.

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
Tables partition on one of:
- `date` (DATE) and `hour` (VARCHAR, 2-digit). Filter using `timezone = 'US_Pacific'` and the reconstructed timestamp like `date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')`
- `year` (VARCHAR, 4-digit), and `month`, `day`, `hour` (VARCHAR, 2-digit). Filter using the reconstructed timestamp like `date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')`

### Deduplication
Use `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` CTEs, then filter `WHERE rn = 1`. Window functions and `ARBITRARY()` are common for picking representative values within groups.

## Repository Structure

- `datasets/*.sql` — production SQL datasets, each is a standalone query
- `datasets/microservice log_summary/` — microservice-specific log aggregation queries
- `datasets/tests/` — Jupyter notebooks (`.ipynb`) and CSV fixtures for manual validation
- `datasets/*/cache/` — cached Athena query results (`.csv` + `.csv.call.rds`), not committed intentionally

## Key Tables

### dois_prod_curated_parquet

| Table | Description |
|---|---|
| `fact_attempt` | Raw attempt events |
| `mtx_attempt_partner_affiliate` | Attempt metrics by partner/affiliate |
| `mtx_attempt_overall` | Overall attempt metrics |
| `mtx_conversion` | Conversion events |
| `mtx_campaign_evaluation_agg` | Campaign evaluation rule results |
| `dim_affiliate`, `dim_campaign`, `dim_partner` | Dimension lookups |
| `dim_ping_tree`, `dim_integration`, `dim_tracking_code`, `dim_site` | Additional dimension lookups |

### dois_prod_processed_parquet

| Table | Description |
|---|---|
| `application_normalized` | Application events with full demographic and fraud/lookup fields |
| `conversion` | Conversion events (price, payout, redirect, status) |
| `conversion_disposition` | Lender disposition results (funded/declined, reason) |
| `response` | HTTP response data (headers, response time) |
| `campaign_payout_rule` | Payout rule history with rate/fund settings |
| `tier_campaign_buffer` | Tier campaign routing buffer (original campaign tracking for price-reject flows) |

### traffic_router_prod_curated_iceberg

| Table | Description |
|---|---|
| `affiliates` | Affiliate records with manager linkage |
| `epcvip_account_managers` | Account manager info (first/last name) |

### traffic_router_prod_processed_iceberg

| Table | Description |
|---|---|
| `engagement` | Engagement records with tier and name |
| `engagement_payout_rule` | Links engagement payout rule IDs to engagements |
| `campaign` | Campaign records from the traffic router |
| `router_log` | Router log entries (tier_number, engagement/acquisition IDs) |
