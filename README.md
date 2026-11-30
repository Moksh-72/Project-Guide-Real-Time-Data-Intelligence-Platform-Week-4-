# Track A — Earthquake & Weather Alerts Data Pipeline

End-to-end geospatial data engineering project combining live **USGS Earthquake** feeds and **Open-Meteo Weather** observations into a normalized **3NF** relational database and a **Databricks Medallion (Bronze / Silver / Gold) Star Schema** Lakehouse powered by **Delta Lake** and **PySpark**.

---

## Repository Structure

```text
├── src/
│   ├── config.py                     # Env-var configuration loader (.env support)
│   ├── ingest.py                     # Week 4: USGS + Open-Meteo ingestion with retries & backoff
│   ├── load_normalized.py            # Week 4: Validated, idempotent JSON -> 3NF SQL loader
│   ├── transform_star_schema.py      # Week 5: Local 3NF -> Gold Star Schema transformer
│   ├── dashboard.py                  # Analytical Streamlit dashboard over Star Schema
│   └── databricks/
│       ├── 01_bronze_ingestion.py    # Week 5: PySpark Bronze Delta ingestion
│       ├── 02_silver_cleaning.py     # Week 5: PySpark Silver 3NF deduplicating Delta MERGE
│       ├── 03_gold_star_schema.py    # Week 5: PySpark Gold Star Schema (Dims + Fact)
│       └── 04_gold_analytics.py      # Week 5: Databricks SQL/PySpark reporting queries
├── docs/
│   ├── er_diagram.md                 # Week 4: 3NF ER Diagram (Mermaid)
│   ├── deduplication_strategy.md     # Week 4: Idempotency, timestamp watermark & Delta MERGE design
│   ├── star_schema.md                # Week 5: Gold Star Schema Diagram & hazard score logic
│   └── databricks_setup_guide.md     # Week 5: Step-by-step Databricks deployment guide
├── sql/
│   ├── create_tables.sql             # Week 4: 3NF normalized DDL
│   ├── create_star_schema.sql        # Week 5: Star Schema DDL
│   ├── databricks_medallion_ddl.sql  # Week 5: Databricks Delta Lake Medallion DDL
│   └── analytics_queries.sql         # Week 5: Analytical reporting & dashboard SQL queries
├── landing_zone/
│   └── sample_earthquake_weather.json # Week 4: Sample ingested JSON payload
├── tests/
│   ├── test_ingest.py                # Retry/backoff, validation & caching tests
│   └── test_pipeline.py              # 3NF load, deduplication & Star Schema integration tests
├── .env.example
├── requirements.txt
└── README.md
```

---

## Architecture Overview

1. **API Ingestion (`src/ingest.py`)**
   - Pulls live earthquake GeoJSON from the [USGS Earthquake Hazards Feed](https://earthquake.usgs.gov/earthquakes/feed/v1.0/).
   - Enriches each epicenter coordinate `(lat, lon)` with current meteorological readings from the [Open-Meteo Forecast API](https://open-meteo.com/en/docs).
   - Implements exponential backoff with jitter and `Retry-After` handling for `429` / `5xx` / transient network failures, plus coordinate rounding (`~1.1 km`) caching to avoid redundant weather requests.
   - Persists raw GeoJSON and enriched JSON records with SHA-256 `payload_hash` into `landing_zone/`.

2. **Normalized 3NF Layer (`sql/create_tables.sql`, `src/load_normalized.py`)**
   - Separates `seismic_networks`, `weather_codes`, `locations`, `ingestion_batches`, `earthquakes`, and `weather_observations` into Third Normal Form.
   - Enforces deduplication via natural keys (`event_id`) and monotonic `updated_time_utc` + `payload_hash` upserts.

3. **Databricks Medallion Lakehouse (`src/databricks/`, `sql/databricks_medallion_ddl.sql`)**
   - **Bronze**: Append-only Delta table (`bronze_earthquake_weather_raw`) partitioned by `ingest_date`.
   - **Silver**: Schema-enforced, validated, deduplicated 3NF Delta tables updated with `DeltaTable.merge(...)`.
   - **Gold**: Dimensional Star Schema (`gold_dim_date`, `gold_dim_location`, `gold_dim_weather_condition`, `gold_dim_seismic_network`, `gold_fact_earthquake_weather_alerts`) with `composite_hazard_score` and `alert_priority_tier`.

---

## Quickstart (Local Execution)

1. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   cp .env.example .env
   ```

2. **Ingest live USGS + Open-Meteo data**
   ```bash
   python -m src.ingest --feed all_day --limit 25 --save-sample
   ```

3. **Create & load the 3NF normalized database**
   ```bash
   python -m src.load_normalized
   ```

4. **Transform into the Gold Star Schema**
   ```bash
   python -m src.transform_star_schema
   ```

5. **Launch the analytical dashboard**
   ```bash
   streamlit run src/dashboard.py
   ```

6. **Run automated tests**
   ```bash
   pytest -v
   ```

---

## Databricks Deployment

See [docs/databricks_setup_guide.md](docs/databricks_setup_guide.md) for instructions on uploading `landing_zone/` payloads to a Databricks Volume, running `sql/databricks_medallion_ddl.sql`, and scheduling the `src/databricks/` notebooks as a Databricks Workflow.
