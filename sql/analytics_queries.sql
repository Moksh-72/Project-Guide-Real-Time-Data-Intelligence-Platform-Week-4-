-- ============================================================================
-- Week 5 Deliverable: Analytical Dashboard Queries (Star Schema Reporting Layer)
-- Works on local Star SQLite DB (fact_earthquake_weather_alerts / dim_*)
-- For Databricks SQL, prefix tables with gold_ (e.g. gold_fact_earthquake_weather_alerts).
-- ============================================================================

-- 1. Executive KPI Summary
SELECT
    COUNT(*) AS total_events,
    ROUND(AVG(magnitude), 2) AS avg_magnitude,
    ROUND(MAX(magnitude), 2) AS max_magnitude,
    SUM(tsunami_flag) AS tsunami_alerts,
    ROUND(AVG(temperature_2m_c), 1) AS avg_temp_c,
    ROUND(MAX(wind_speed_10m_kmh), 1) AS peak_wind_kmh,
    SUM(CASE WHEN alert_priority_tier IN ('Critical', 'High') THEN 1 ELSE 0 END) AS high_priority_events
FROM fact_earthquake_weather_alerts;

-- 2. Top Highest-Hazard Events (Compound Seismic + Weather Risk)
SELECT
    f.event_id,
    d.full_date,
    l.region_name,
    l.place_description,
    f.magnitude,
    f.depth_km,
    w.condition_label,
    f.temperature_2m_c,
    f.wind_speed_10m_kmh,
    f.precipitation_mm,
    f.composite_hazard_score,
    f.alert_priority_tier
FROM fact_earthquake_weather_alerts f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_location l ON f.location_key = l.location_key
JOIN dim_weather_condition w ON f.weather_condition_key = w.weather_condition_key
ORDER BY f.composite_hazard_score DESC, f.magnitude DESC
LIMIT 15;

-- 3. Seismic Activity & Average Weather Conditions by Region
SELECT
    l.region_name,
    COUNT(*) AS event_count,
    ROUND(AVG(f.magnitude), 2) AS avg_magnitude,
    ROUND(MAX(f.magnitude), 2) AS max_magnitude,
    ROUND(AVG(f.depth_km), 1) AS avg_depth_km,
    ROUND(AVG(f.temperature_2m_c), 1) AS avg_temp_c,
    ROUND(AVG(f.wind_speed_10m_kmh), 1) AS avg_wind_kmh
FROM fact_earthquake_weather_alerts f
JOIN dim_location l ON f.location_key = l.location_key
GROUP BY l.region_name
ORDER BY event_count DESC, max_magnitude DESC;

-- 4. Alert Breakdown by Weather Severity Category
SELECT
    w.severity_category,
    w.condition_label,
    COUNT(*) AS earthquake_count,
    ROUND(AVG(f.magnitude), 2) AS avg_magnitude,
    ROUND(AVG(f.composite_hazard_score), 2) AS avg_hazard_score
FROM fact_earthquake_weather_alerts f
JOIN dim_weather_condition w ON f.weather_condition_key = w.weather_condition_key
GROUP BY w.severity_category, w.condition_label
ORDER BY earthquake_count DESC;

-- 5. Reporting Network Coverage & Alert Tier Distribution
SELECT
    n.network_code,
    n.network_name,
    f.alert_priority_tier,
    COUNT(*) AS event_count,
    ROUND(AVG(f.magnitude), 2) AS avg_magnitude
FROM fact_earthquake_weather_alerts f
JOIN dim_seismic_network n ON f.network_key = n.network_key
GROUP BY n.network_code, n.network_name, f.alert_priority_tier
ORDER BY event_count DESC;
