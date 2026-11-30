-- ============================================================================
-- Week 5 Deliverable: Gold Star Schema DDL (Local SQLite / ANSI SQL)
-- Track A: Earthquake & Weather Alerts
-- ============================================================================

PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY, -- YYYYMMDD
    full_date TEXT NOT NULL UNIQUE,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    month INTEGER NOT NULL,
    month_name TEXT NOT NULL,
    day_of_month INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL, -- 1=Monday .. 7=Sunday
    day_name TEXT NOT NULL,
    is_weekend INTEGER NOT NULL CHECK (is_weekend IN (0, 1))
);

CREATE TABLE IF NOT EXISTS dim_location (
    location_key INTEGER PRIMARY KEY AUTOINCREMENT,
    location_id TEXT NOT NULL UNIQUE,
    latitude REAL NOT NULL,
    longitude REAL NOT NULL,
    hemisphere_ns TEXT NOT NULL CHECK (hemisphere_ns IN ('N', 'S')),
    hemisphere_ew TEXT NOT NULL CHECK (hemisphere_ew IN ('E', 'W')),
    place_description TEXT,
    region_name TEXT NOT NULL,
    elevation_m REAL,
    timezone TEXT
);

CREATE TABLE IF NOT EXISTS dim_weather_condition (
    weather_condition_key INTEGER PRIMARY KEY AUTOINCREMENT,
    wmo_code INTEGER NOT NULL UNIQUE,
    condition_label TEXT NOT NULL,
    severity_category TEXT NOT NULL,
    is_precipitation_event INTEGER NOT NULL CHECK (is_precipitation_event IN (0, 1))
);

CREATE TABLE IF NOT EXISTS dim_seismic_network (
    network_key INTEGER PRIMARY KEY AUTOINCREMENT,
    network_code TEXT NOT NULL UNIQUE,
    network_name TEXT NOT NULL,
    agency_region TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_earthquake_weather_alerts (
    alert_fact_key INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    date_key INTEGER NOT NULL,
    location_key INTEGER NOT NULL,
    weather_condition_key INTEGER NOT NULL,
    network_key INTEGER NOT NULL,
    magnitude REAL,
    depth_km REAL,
    significance_score INTEGER,
    tsunami_flag INTEGER NOT NULL DEFAULT 0,
    alert_level TEXT,
    felt_reports INTEGER,
    temperature_2m_c REAL,
    relative_humidity_pct REAL,
    precipitation_mm REAL,
    wind_speed_10m_kmh REAL,
    surface_pressure_hpa REAL,
    composite_hazard_score REAL NOT NULL,
    alert_priority_tier TEXT NOT NULL CHECK (
        alert_priority_tier IN ('Critical', 'High', 'Moderate', 'Low')
    ),
    event_time_utc TEXT NOT NULL,
    updated_time_utc TEXT NOT NULL,
    FOREIGN KEY (date_key) REFERENCES dim_date (date_key),
    FOREIGN KEY (location_key) REFERENCES dim_location (location_key),
    FOREIGN KEY (weather_condition_key) REFERENCES dim_weather_condition (weather_condition_key),
    FOREIGN KEY (network_key) REFERENCES dim_seismic_network (network_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_date ON fact_earthquake_weather_alerts (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_location ON fact_earthquake_weather_alerts (location_key);
CREATE INDEX IF NOT EXISTS idx_fact_weather ON fact_earthquake_weather_alerts (weather_condition_key);
CREATE INDEX IF NOT EXISTS idx_fact_tier ON fact_earthquake_weather_alerts (alert_priority_tier);
