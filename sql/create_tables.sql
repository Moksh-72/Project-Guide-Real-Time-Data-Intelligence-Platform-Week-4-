-- ============================================================================
-- Week 4 Deliverable: Normalized (3NF) Relational Schema
-- Track A: Earthquake & Weather Alerts (USGS + Open-Meteo)
-- Compatible with SQLite (local verification) and ANSI SQL / PostgreSQL
-- ============================================================================

PRAGMA foreign_keys = ON;

-- 1. Lookup: Seismic reporting networks (eliminates transitive dependency from net code)
CREATE TABLE IF NOT EXISTS seismic_networks (
    network_code TEXT PRIMARY KEY,
    network_name TEXT NOT NULL,
    agency_region TEXT NOT NULL
);

-- 2. Lookup: WMO weather interpretation codes (eliminates wmo_code -> label dependency)
CREATE TABLE IF NOT EXISTS weather_codes (
    wmo_code INTEGER PRIMARY KEY,
    condition_label TEXT NOT NULL,
    severity_category TEXT NOT NULL CHECK (
        severity_category IN ('Clear', 'Cloudy', 'Fog', 'Precipitation', 'Storm', 'Unknown')
    ),
    is_precipitation_event INTEGER NOT NULL CHECK (is_precipitation_event IN (0, 1))
);

-- 3. Entity: Spatial locations (normalizes coordinates, place, elevation, and timezone)
CREATE TABLE IF NOT EXISTS locations (
    location_id TEXT PRIMARY KEY,
    latitude REAL NOT NULL CHECK (latitude BETWEEN -90.0 AND 90.0),
    longitude REAL NOT NULL CHECK (longitude BETWEEN -180.0 AND 180.0),
    depth_km REAL,
    place_description TEXT,
    region_name TEXT,
    elevation_m REAL,
    timezone TEXT,
    timezone_abbreviation TEXT,
    utc_offset_seconds INTEGER
);

-- 4. Audit Entity: Ingestion batch lineage
CREATE TABLE IF NOT EXISTS ingestion_batches (
    batch_id TEXT PRIMARY KEY,
    source_feed_url TEXT NOT NULL,
    ingested_at_utc TEXT NOT NULL,
    total_usgs_features INTEGER,
    processed_records INTEGER,
    weather_success_count INTEGER,
    weather_failed_count INTEGER
);

-- 5. Core Entity: Earthquake events (1 row per unique USGS event_id)
CREATE TABLE IF NOT EXISTS earthquakes (
    event_id TEXT PRIMARY KEY,
    location_id TEXT NOT NULL,
    network_code TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    magnitude REAL CHECK (magnitude IS NULL OR magnitude BETWEEN -2.0 AND 10.5),
    mag_type TEXT,
    event_type TEXT NOT NULL,
    status TEXT,
    tsunami_flag INTEGER NOT NULL DEFAULT 0 CHECK (tsunami_flag IN (0, 1)),
    alert_level TEXT,
    significance INTEGER,
    felt_reports INTEGER,
    cdi REAL,
    mmi REAL,
    event_time_utc TEXT NOT NULL,
    updated_time_utc TEXT NOT NULL,
    detail_url TEXT,
    payload_hash TEXT NOT NULL,
    FOREIGN KEY (location_id) REFERENCES locations (location_id),
    FOREIGN KEY (network_code) REFERENCES seismic_networks (network_code),
    FOREIGN KEY (batch_id) REFERENCES ingestion_batches (batch_id)
);

-- 6. Core Entity: Weather observations captured at earthquake location
CREATE TABLE IF NOT EXISTS weather_observations (
    observation_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    location_id TEXT NOT NULL,
    wmo_code INTEGER,
    batch_id TEXT NOT NULL,
    observed_time_utc TEXT,
    weather_status TEXT NOT NULL CHECK (weather_status IN ('ok', 'failed')),
    temperature_2m_c REAL,
    relative_humidity_pct REAL CHECK (
        relative_humidity_pct IS NULL OR relative_humidity_pct BETWEEN 0.0 AND 100.0
    ),
    apparent_temp_c REAL,
    precipitation_mm REAL CHECK (precipitation_mm IS NULL OR precipitation_mm >= 0.0),
    surface_pressure_hpa REAL CHECK (
        surface_pressure_hpa IS NULL OR surface_pressure_hpa > 0.0
    ),
    wind_speed_10m_kmh REAL CHECK (
        wind_speed_10m_kmh IS NULL OR wind_speed_10m_kmh >= 0.0
    ),
    wind_direction_10m_deg REAL CHECK (
        wind_direction_10m_deg IS NULL OR wind_direction_10m_deg BETWEEN 0.0 AND 360.0
    ),
    is_day INTEGER CHECK (is_day IS NULL OR is_day IN (0, 1)),
    UNIQUE (event_id, observed_time_utc),
    FOREIGN KEY (event_id) REFERENCES earthquakes (event_id),
    FOREIGN KEY (location_id) REFERENCES locations (location_id),
    FOREIGN KEY (wmo_code) REFERENCES weather_codes (wmo_code),
    FOREIGN KEY (batch_id) REFERENCES ingestion_batches (batch_id)
);

CREATE INDEX IF NOT EXISTS idx_earthquakes_event_time ON earthquakes (event_time_utc);
CREATE INDEX IF NOT EXISTS idx_earthquakes_location ON earthquakes (location_id);
CREATE INDEX IF NOT EXISTS idx_weather_event ON weather_observations (event_id);
CREATE INDEX IF NOT EXISTS idx_weather_wmo ON weather_observations (wmo_code);
