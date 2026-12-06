# retail-demand-intelligence
ADSP 31011 Final Project-group 8
# Retail Demand Intelligence on Databricks

ADSP 31011 Cloud-Native Data Engineering, University of Chicago (MS in Applied Data Science) - Group 8 Final Project.

We act as data engineering consultants for a mid-size omnichannel retailer (in-store, online, mobile app). The merchandising and operations teams need reliable answers on category performance, channel mix, demand timing, store outliers, return risk and inventory alerts. This repository contains the Medallion pipeline, the analysis queries, and the interactive dashboard.

**Live app:** see `app_url.txt` (https://retail-demand-group8.streamlit.app)

## Team and Roles

| Role | Primary ownership | GitHub |
|---|---|---|
| Data Engineer | Bronze and Silver notebooks | xinzheh12 |
| Analytics Engineer | Gold notebook, Q1-Q9 queries | jessiechu93 |
| DevOps Engineer | Repository, branch protection, PR workflow, app deployment | joey-uchi |
| Insights Lead | Streamlit dashboard, presentation, Q&A lead | 281ty |

## Architecture

```
Raw Parquet -> Bronze -> Silver -> Gold -> Q1-Q9 -> CSV exports -> Streamlit app
```

- **Bronze** (`retail_bronze`): faithful Delta copy with ingestion metadata; no filtering.
- **Silver** (`retail_silver`): cleansed and deduplicated; returns aggregated before the join to prevent row fan-out; data-quality audit table.
- **Gold** (`retail_gold`): `retail_analytics`, `store_performance`, `category_trends`.

Row counts: Bronze transactions 987,739 -> Silver 981,011; products 624 -> 600; stores 63 -> 60.

See [docs/architecture.md](docs/architecture.md) for design decisions.

## Repository Structure

```
notebooks/           01_bronze_ingestion.py, 02_silver_transform.py, 03_gold_aggregate.py
app/                 app.py, requirements.txt, data/ (CSV exports from the Gold layer)
grading-artifacts/   pipeline/, queries/, charts/ (screenshots of outputs)
docs/                architecture.md
app_url.txt          deployed app URL
```

## How to Reproduce

1. Upload the source files to `/Volumes/workspace/retail/raw/final_project_retail/` in Databricks (keep the `transactions/` subfolder) and verify counts: transactions 987,739, products 624, stores 63, returns 73,617.
2. Keep the Spark session time zone at UTC.
3. Run the notebooks in order: `01_bronze_ingestion.py`, `02_silver_transform.py`, `03_gold_aggregate.py`. Bronze uses append, so drop the Bronze tables before re-running.

## Run the App Locally

```
pip install -r app/requirements.txt
streamlit run app/app.py
```

The app reads pre-exported CSVs from `app/data/` and does not connect to Databricks.

## Git Workflow

- `main` is protected: all changes go through pull requests with one approving review.
- Feature branches are named `<role>/<description>`.
- Commit messages use `feat:`, `fix:`, `docs:`.
- Never commit tokens or credentials.