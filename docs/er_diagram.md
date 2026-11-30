# Normalized (3NF) Entity-Relationship Diagram

This document defines the **Third Normal Form (3NF)** relational model for **Track A — Earthquake & Weather Alerts**, implemented in [create_tables.sql](../sql/create_tables.sql) and populated by [load_normalized.py](../src/load_normalized.py).

## ER Diagram

```mermaid
erDiagram
    SEISMIC_NETWORKS ||--o{ EARTHQUAKES : "reports"
    LOCATIONS ||--o{ EARTHQUAKES : "occurs_at"
    INGESTION_BATCHES ||--o{ EARTHQUAKES : "ingested_in"
    LOCATIONS ||--o{ WEATHER_OBSERVATIONS : "measured_at"
    WEATHER_CODES ||--o{ WEATHER_OBSERVATIONS : "classifies"
    INGESTION_BATCHES ||--o{ WEATHER_OBSERVATIONS : "ingested_in"
    EARTHQUAKES ||--o{ WEATHER_OBSERVATIONS : "paired_with"

    SEISMIC_NETWORKS {
        TEXT network_code PK
        TEXT network_name
        TEXT agency_region
    }

    WEATHER_CODES {
        INTEGER wmo_code PK
        TEXT condition_label
        TEXT severity_category
        INTEGER is_precipitation_event
    }

    LOCATIONS {
        TEXT location_id PK
        REAL latitude
        REAL longitude
        REAL depth_km
        TEXT place_description
        TEXT region_name
        REAL elevation_m
        TEXT timezone
        TEXT timezone_abbreviation
        INTEGER utc_offset_seconds
    }

    INGESTION_BATCHES {
        TEXT batch_id PK
        TEXT source_feed_url
        TEXT ingested_at_utc
        INTEGER total_usgs_features
        INTEGER processed_records
        INTEGER weather_success_count
        INTEGER weather_failed_count
    }

    EARTHQUAKES {
        TEXT event_id PK
        TEXT location_id FK
        TEXT network_code FK
        TEXT batch_id FK
        REAL magnitude
        TEXT mag_type
        TEXT event_type
        TEXT status
        INTEGER tsunami_flag
        TEXT alert_level
        INTEGER significance
        INTEGER felt_reports
        REAL cdi
        REAL mmi
        TEXT event_time_utc
        TEXT updated_time_utc
        TEXT detail_url
        TEXT payload_hash
    }

    WEATHER_OBSERVATIONS {
        TEXT observation_id PK
        TEXT event_id FK
        TEXT location_id FK
        INTEGER wmo_code FK
        TEXT batch_id FK
        TEXT observed_time_utc
        TEXT weather_status
        REAL temperature_2m_c
        REAL relative_humidity_pct
        REAL apparent_temp_c
        REAL precipitation_mm
        REAL surface_pressure_hpa
        REAL wind_speed_10m_kmh
        REAL wind_direction_10m_deg
        INTEGER is_day
    }
```

## 3NF Normalization Rationale

1. **First Normal Form (1NF)**: Nested GeoJSON arrays (`geometry.coordinates = [lon, lat, depth]`) and nested `properties` / `current` objects are flattened into atomic, typed columns with a primary key on every table.
2. **Second Normal Form (2NF)**: Every non-key attribute depends on the full primary key (e.g., `weather_observations` is keyed by `observation_id` with a unique constraint on `(event_id, observed_time_utc)`).
3. **Third Normal Form (3NF)**: All transitive dependencies are separated into dedicated entities:
   - `network_code -> (network_name, agency_region)` is isolated in `seismic_networks`.
   - `wmo_code -> (condition_label, severity_category, is_precipitation_event)` is isolated in `weather_codes`.
   - `(latitude, longitude, depth_km) -> (place_description, region_name, elevation_m, timezone, utc_offset_seconds)` is isolated in `locations`.
   - Batch run metadata (`source_feed_url`, `ingested_at_utc`, counts) is isolated in `ingestion_batches`.
