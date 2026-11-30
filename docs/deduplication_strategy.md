# Deduplication & Idempotency Strategy

## Why Duplicates and Updates Occur

The USGS GeoJSON feeds (e.g., `all_day.geojson`) are rolling windows that emit:
1. **Recurring events across scheduled runs**: The same earthquake `event_id` appears in consecutive hourly/daily fetches.
2. **Event revisions**: Seismologists review automated detections (`status = 'automatic'` -> `'reviewed'`), revising `magnitude`, `depth_km`, `felt`, `cdi`, `mmi`, or `alert`, and advancing the `updated` timestamp.
3. **Co-located aftershocks**: Multiple earthquakes occur at nearly identical coordinates within minutes of each other, which would otherwise trigger redundant Open-Meteo API calls.

---

## Multi-Layer Deduplication Design

### 1. API Ingestion Layer ([ingest.py](../src/ingest.py))
- **Spatial Grid Cache**: Open-Meteo lookups are keyed on `(round(latitude, 2), round(longitude, 2))` (~1.1 km resolution). Co-located earthquakes within the same batch reuse the cached Open-Meteo response, preventing redundant HTTP calls and rate-limit bursts.
- **Deterministic Payload Hash**: Each enriched record computes a SHA-256 `payload_hash` over canonical JSON of its core `event_id`, `earthquake`, `location`, and `weather` attributes.

### 2. Normalized 3NF Relational Layer ([load_normalized.py](../src/load_normalized.py))
- **Natural Primary Key (`earthquakes.event_id`)**: Enforces 1 row per earthquake event.
- **Monotonic Timestamp + Hash Guard**: Upserts use `ON CONFLICT(event_id) DO UPDATE` guarded by:
  ```sql
  WHERE excluded.updated_time_utc >= earthquakes.updated_time_utc
    AND excluded.payload_hash != earthquakes.payload_hash
  ```
  - **Identical replays**: `payload_hash` matches, so the row is left untouched (idempotent no-op).
  - **Stale / out-of-order replays**: Older `updated_time_utc` payloads cannot overwrite newer USGS revisions.
  - **Legitimate USGS revisions**: Newer `updated_time_utc` with a changed `payload_hash` updates the record cleanly.
- **Weather Observation Key**: `weather_observations` enforces `UNIQUE(event_id, observed_time_utc)` so re-running the same landing file updates in place without duplicating rows.

### 3. Databricks Medallion Layer (Delta Lake)
- **Bronze (`bronze_earthquake_weather_raw`)**: Append-only immutable raw landing archive partitioned by `ingest_date` with `batch_id` and `ingested_at_utc` for full auditability and replay.
- **Silver (`silver_earthquakes`, `silver_weather_observations`, `silver_locations`)**:
  - Within each micro-batch/run, records are deduplicated with a PySpark Window:
    ```python
    Window.partitionBy("event_id").orderBy(F.col("updated_time_utc").desc(), F.col("ingested_at_utc").desc())
    ```
  - Applied to Delta tables via `DeltaTable.merge(...)` (`MERGE INTO`) using the same `updated_time_utc >= target.updated_time_utc AND payload_hash <> target.payload_hash` predicate.
- **Gold (`dim_*`, `fact_earthquake_weather_alerts`)**:
  - Dimension tables merge on natural business keys (`location_id`, `wmo_code`, `network_code`, `date_key`).
  - Fact table merges on `event_id` so USGS revisions automatically refresh downstream analytical metrics without duplicate fact rows.
