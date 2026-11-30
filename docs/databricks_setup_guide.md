# Databricks Implementation & Demo Guide

Follow these steps to run the Track A Medallion Pipeline in **Databricks** (Free Edition, Community Edition, or Cloud Workspace).

## 1. Upload Landing-Zone Data
1. Run ingestion locally to capture fresh live data:
   ```bash
   python -m src.ingest --limit 50 --save-sample
   ```
2. In Databricks, open **Catalog -> Create Volume** (e.g., `/Volumes/workspace/default/landing_zone`) or upload to DBFS.
3. Upload `landing_zone/earthquake_weather_*.json` (or `landing_zone/sample_earthquake_weather.json` for quick testing).

## 2. Create Medallion Delta Tables
1. Open a **Databricks SQL Editor** or Notebook.
2. Run [sql/databricks_medallion_ddl.sql](../sql/databricks_medallion_ddl.sql) to initialize the schema and Delta Lake tables (`bronze_*`, `silver_*`, `gold_*`).

## 3. Import & Run the Medallion Notebooks
Import the scripts under `src/databricks/` into your Databricks Workspace (or connect via **Databricks Git Folders / Repos**):
1. [01_bronze_ingestion.py](../src/databricks/01_bronze_ingestion.py) — Set `landing_zone_path` widget to your Volume/DBFS JSON path and run.
2. [02_silver_cleaning.py](../src/databricks/02_silver_cleaning.py) — Parses nested JSON, validates coordinates/metrics, deduplicates by `updated_time_utc`, and executes Delta `MERGE INTO`.
3. [03_gold_star_schema.py](../src/databricks/03_gold_star_schema.py) — Builds/merges `gold_dim_*` and `gold_fact_earthquake_weather_alerts`.
4. [04_gold_analytics.py](../src/databricks/04_gold_analytics.py) — Displays Gold KPIs and highest-risk alerts.

## 4. Orchestrate with a Databricks Workflow (Job)
Create a multi-task Job in **Workflows -> Create Job** with linear dependencies:
`01_bronze_ingestion` -> `02_silver_cleaning` -> `03_gold_star_schema` -> `04_gold_analytics`

## 5. Build the Analytical Dashboard
- **In Databricks**: Open **Dashboards -> Create Dashboard** and paste the queries from [sql/analytics_queries.sql](../sql/analytics_queries.sql) (prefixing table names with `gold_`).
- **Locally (for quick verification or recording)**:
  ```bash
  streamlit run src/dashboard.py
  ```
