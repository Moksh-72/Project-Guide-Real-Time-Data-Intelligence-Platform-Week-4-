-- ============================================================================
-- Week 5 Deliverable: Databricks Delta Lake Medallion DDL (Bronze / Silver / Gold)
-- Target: Databricks Runtime 14.3+ / 15.4 LTS with Unity Catalog or Hive Metastore
-- ============================================================================

-- Adjust catalog/schema as needed for your Databricks workspace
CREATE SCHEMA IF NOT EXISTS earthquake_weather_lakehouse;
USE SCHEMA earthquake_weather_lakehouse;

-- ----------------------------------------------------------------------------
-- BRONZE LAYER: Raw immutable landing archive
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze_earthquake_weather_raw (
    event_id STRING,
    batch_id STRING,
    ingested_at_utc TIMESTAMP,
    ingest_date DATE,
    source_feed STRING,
    payload_hash STRING,
    earthquake_json STRING,
    location_json STRING,
    weather_json STRING
)
USING DELTA
PARTITIONED BY (ingest_date)
TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true');

-- ----------------------------------------------------------------------------
-- SILVER LAYER: Validated, deduplicated 3NF entities
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver_locations (
    location_id STRING NOT NULL,
    latitude DOUBLE NOT NULL,
    longitude DOUBLE NOT NULL,
    depth_km DOUBLE,
    place_description STRING,
    region_name STRING,
    elevation_m DOUBLE,
    timezone STRING,
    timezone_abbreviation STRING,
    utc_offset_seconds INT
)
USING DELTA;

CREATE TABLE IF NOT EXISTS silver_earthquakes (
    event_id STRING NOT NULL,
    location_id STRING NOT NULL,
    network_code STRING NOT NULL,
    batch_id STRING NOT NULL,
    magnitude DOUBLE,
    mag_type STRING,
    event_type STRING,
    status STRING,
    tsunami_flag INT,
    alert_level STRING,
    significance INT,
    felt_reports INT,
    cdi DOUBLE,
    mmi DOUBLE,
    event_time_utc TIMESTAMP NOT NULL,
    updated_time_utc TIMESTAMP NOT NULL,
    detail_url STRING,
    payload_hash STRING NOT NULL
)
USING DELTA
PARTITIONED BY (network_code);

CREATE TABLE IF NOT EXISTS silver_weather_observations (
    observation_id STRING NOT NULL,
    event_id STRING NOT NULL,
    location_id STRING NOT NULL,
    wmo_code INT,
    observed_time_utc STRING,
    weather_status STRING,
    temperature_2m_c DOUBLE,
    relative_humidity_pct DOUBLE,
    apparent_temp_c DOUBLE,
    precipitation_mm DOUBLE,
    surface_pressure_hpa DOUBLE,
    wind_speed_10m_kmh DOUBLE,
    wind_direction_10m_deg DOUBLE,
    is_day INT
)
USING DELTA;

-- ----------------------------------------------------------------------------
-- GOLD LAYER: Dimensional Star Schema (Dims + Fact)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold_dim_date (
    date_key INT NOT NULL,
    full_date DATE NOT NULL,
    year INT NOT NULL,
    quarter INT NOT NULL,
    month INT NOT NULL,
    month_name STRING NOT NULL,
    day_of_month INT NOT NULL,
    day_of_week INT NOT NULL,
    day_name STRING NOT NULL,
    is_weekend INT NOT NULL
)
USING DELTA;

CREATE TABLE IF NOT EXISTS gold_dim_location (
    location_key BIGINT NOT NULL,
    location_id STRING NOT NULL,
    latitude DOUBLE NOT NULL,
    longitude DOUBLE NOT NULL,
    hemisphere_ns STRING NOT NULL,
    hemisphere_ew STRING NOT NULL,
    place_description STRING,
    region_name STRING NOT NULL,
    elevation_m DOUBLE,
    timezone STRING
)
USING DELTA;

CREATE TABLE IF NOT EXISTS gold_dim_weather_condition (
    weather_condition_key BIGINT NOT NULL,
    wmo_code INT NOT NULL,
    condition_label STRING NOT NULL,
    severity_category STRING NOT NULL,
    is_precipitation_event INT NOT NULL
)
USING DELTA;

CREATE TABLE IF NOT EXISTS gold_dim_seismic_network (
    network_key BIGINT NOT NULL,
    network_code STRING NOT NULL,
    network_name STRING NOT NULL,
    agency_region STRING NOT NULL
)
USING DELTA;

CREATE TABLE IF NOT EXISTS gold_fact_earthquake_weather_alerts (
    alert_fact_key BIGINT NOT NULL,
    event_id STRING NOT NULL,
    date_key INT NOT NULL,
    location_key BIGINT NOT NULL,
    weather_condition_key BIGINT NOT NULL,
    network_key BIGINT NOT NULL,
    magnitude DOUBLE,
    depth_km DOUBLE,
    significance_score INT,
    tsunami_flag INT,
    alert_level STRING,
    felt_reports INT,
    temperature_2m_c DOUBLE,
    relative_humidity_pct DOUBLE,
    precipitation_mm DOUBLE,
    wind_speed_10m_kmh DOUBLE,
    surface_pressure_hpa DOUBLE,
    composite_hazard_score DOUBLE NOT NULL,
    alert_priority_tier STRING NOT NULL,
    event_time_utc TIMESTAMP NOT NULL,
    updated_time_utc TIMESTAMP NOT NULL
)
USING DELTA;
