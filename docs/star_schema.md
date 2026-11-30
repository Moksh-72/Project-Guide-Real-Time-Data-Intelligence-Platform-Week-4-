# Star Schema Design (Gold Analytical Layer)

The Gold layer reshapes the cleaned 3NF Silver entities into a dimensional **Star Schema** optimized for BI dashboards, geospatial risk monitoring, and Databricks SQL analytics.

- **Fact Grain**: One row per unique earthquake event (`event_id`) enriched with the weather observation recorded at the epicenter at the time of ingestion.
- **DDL**: [create_star_schema.sql](../sql/create_star_schema.sql) and [databricks_medallion_ddl.sql](../sql/databricks_medallion_ddl.sql)
- **Transformations**: [transform_star_schema.py](../src/transform_star_schema.py) and [03_gold_star_schema.py](../src/databricks/03_gold_star_schema.py)

## Star Schema Diagram

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_EARTHQUAKE_WEATHER_ALERTS : "date_key"
    DIM_LOCATION ||--o{ FACT_EARTHQUAKE_WEATHER_ALERTS : "location_key"
    DIM_WEATHER_CONDITION ||--o{ FACT_EARTHQUAKE_WEATHER_ALERTS : "weather_condition_key"
    DIM_SEISMIC_NETWORK ||--o{ FACT_EARTHQUAKE_WEATHER_ALERTS : "network_key"

    DIM_DATE {
        INTEGER date_key PK
        TEXT full_date
        INTEGER year
        INTEGER quarter
        INTEGER month
        TEXT month_name
        INTEGER day_of_month
        INTEGER day_of_week
        TEXT day_name
        INTEGER is_weekend
    }

    DIM_LOCATION {
        INTEGER location_key PK
        TEXT location_id UK
        REAL latitude
        REAL longitude
        TEXT hemisphere_ns
        TEXT hemisphere_ew
        TEXT place_description
        TEXT region_name
        REAL elevation_m
        TEXT timezone
    }

    DIM_WEATHER_CONDITION {
        INTEGER weather_condition_key PK
        INTEGER wmo_code UK
        TEXT condition_label
        TEXT severity_category
        INTEGER is_precipitation_event
    }

    DIM_SEISMIC_NETWORK {
        INTEGER network_key PK
        TEXT network_code UK
        TEXT network_name
        TEXT agency_region
    }

    FACT_EARTHQUAKE_WEATHER_ALERTS {
        INTEGER alert_fact_key PK
        TEXT event_id UK
        INTEGER date_key FK
        INTEGER location_key FK
        INTEGER weather_condition_key FK
        INTEGER network_key FK
        REAL magnitude
        REAL depth_km
        INTEGER significance_score
        INTEGER tsunami_flag
        TEXT alert_level
        INTEGER felt_reports
        REAL temperature_2m_c
        REAL relative_humidity_pct
        REAL precipitation_mm
        REAL wind_speed_10m_kmh
        REAL surface_pressure_hpa
        REAL composite_hazard_score
        TEXT alert_priority_tier
        TEXT event_time_utc
        TEXT updated_time_utc
    }
```

## Derived Analytical Metrics

| Column | Formula / Logic | Purpose |
|---|---|---|
| `composite_hazard_score` | `ROUND(MAX(COALESCE(magnitude, 0), 0) * 10 + (CASE WHEN tsunami_flag = 1 THEN 25 ELSE 0 END) + COALESCE(precipitation_mm, 0) * 1.5 + COALESCE(wind_speed_10m_kmh, 0) * 0.25, 2)` | Ranks compound seismic + severe-weather risk |
| `alert_priority_tier` | `Critical` (>= 70 or tsunami), `High` (>= 45), `Moderate` (>= 25), else `Low` | Drives operational alert filtering in dashboards |
