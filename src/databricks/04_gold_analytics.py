# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Gold Analytical Reporting Layer
# MAGIC Queries the Star Schema tables in Delta Lake to generate dashboard-ready KPIs,
# MAGIC regional seismic + weather summaries, and top compound hazard alerts.

# COMMAND ----------

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("TrackA-Gold-Analytics").getOrCreate()

try:
    dbutils.widgets.text("schema_name", "earthquake_weather_lakehouse", "Target Schema")
    schema_name = dbutils.widgets.get("schema_name")
except NameError:
    schema_name = "earthquake_weather_lakehouse"

spark.sql(f"USE SCHEMA {schema_name}")

# COMMAND ----------

kpi_df = spark.sql(
    """
    SELECT
        COUNT(*) AS total_events,
        ROUND(AVG(magnitude), 2) AS avg_magnitude,
        ROUND(MAX(magnitude), 2) AS max_magnitude,
        SUM(tsunami_flag) AS tsunami_alerts,
        ROUND(AVG(temperature_2m_c), 1) AS avg_temp_c,
        ROUND(MAX(wind_speed_10m_kmh), 1) AS peak_wind_kmh
    FROM gold_fact_earthquake_weather_alerts
    """
)

top_alerts_df = spark.sql(
    """
    SELECT
        f.event_id,
        d.full_date,
        l.region_name,
        l.place_description,
        f.magnitude,
        w.condition_label,
        f.temperature_2m_c,
        f.wind_speed_10m_kmh,
        f.composite_hazard_score,
        f.alert_priority_tier
    FROM gold_fact_earthquake_weather_alerts f
    JOIN gold_dim_date d ON f.date_key = d.date_key
    JOIN gold_dim_location l ON f.location_key = l.location_key
    JOIN gold_dim_weather_condition w ON f.weather_condition_key = w.weather_condition_key
    ORDER BY f.composite_hazard_score DESC
    LIMIT 15
    """
)

if "display" in globals():
    display(kpi_df)
    display(top_alerts_df)
else:
    kpi_df.show()
    top_alerts_df.show(truncate=False)
