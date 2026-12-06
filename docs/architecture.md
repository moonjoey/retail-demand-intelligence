# Architecture and Design Decisions

## Overview
This project builds a Medallion lakehouse pipeline on Databricks (PySpark + Delta Lake) for an omnichannel retailer, plus a Streamlit dashboard fed by exported Gold-layer CSVs.

Raw Parquet -> Bronze -> Silver -> Gold -> Q1-Q9 queries -> CSV exports -> Streamlit app

## Layers

### Bronze (retail_bronze)
- Faithful copy of the four source files in Delta format, with no business logic and no filtering.
- Metadata columns: `_ingest_timestamp`, `_source_file` (from `_metadata.file_path`), `_batch_id`.
- `transactions` is partitioned by year and month of `InvoiceDate`.
- Written with append and mergeSchema to simulate incremental ingestion. Re-running requires dropping the tables first.
- Row counts: transactions 987,739; products 624; stores 63; returns 73,617.

### Silver (retail_silver)
- Drops Quantity <= 0 (3,457 rows), UnitPrice <= 0 (2,469 rows) and dates outside 2024-2025 (802 rows): 987,739 -> 981,011 rows.
- Guest checkouts (NULL CustomerID, 194,646 rows) are retained and flagged with `is_guest`.
- Products (624 -> 600) and stores (63 -> 60) are deduplicated by keeping the latest `LastUpdated` per key; Region resolves to exactly five values.
- Returns are aggregated to (InvoiceNo, StockCode) grain before a left join, which prevents row fan-out. Assertions confirm the row count is unchanged and `net_quantity` is never negative.
- 220 orphan return events (no matching retained sale) are counted with a left_anti join.

### Gold (retail_gold)
- `retail_analytics`: wide fact table with derived columns (`revenue = net_quantity x UnitPrice`, return flags, temporal columns, `at_reorder_point`).
- `store_performance`: one row per store per month, with return rate and variance versus the regional median.
- `category_trends`: one row per category per week, with rolling 4-week averages.
- `at_reorder_point` stays NULL when StockOnHand or ReorderPoint is missing, so unknown inventory is never reported as "no reorder needed".

## Key Design Decisions
| Decision | Rationale |
|---|---|
| Filter only in Silver | Bronze stays a replayable raw record; every quality decision is auditable in one place |
| Aggregate returns before joining | Returns are one row per event; joining directly duplicates sales lines and inflates revenue |
| Keep guest and unmatched-product rows | They are valid transactions; dropping them would understate revenue |
| Compute derived columns in Gold | Queries stay simple and fast, and results are consistent |
| Session time zone fixed to UTC | `InvoiceDate` represents local shopping time stored as UTC; other zones shift hour, day and month |
| App reads exported CSVs | No Databricks token in the repository and no dependency on a running warehouse during the demo |

## Collaboration and Deployment
- Private GitHub repository; `main` is protected by a ruleset (pull request required, one approving review, conversations resolved, no force push or deletion).
- Feature branches named `<role>/<description>`; commit messages use `feat:`, `fix:`, `docs:`.
- The Streamlit app is deployed from `main` on Streamlit Community Cloud and redeploys automatically on merge.