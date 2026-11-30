# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold Layer Star Schema (Delta Lake)
# MAGIC Transforms Silver 3NF Delta tables into Gold Dimensions (`gold_dim_date`,
# MAGIC `gold_dim_location`, `gold_dim_weather_condition`, `gold_dim_seismic_network`)
# MAGIC and `gold_fact_earthquake_weather_alerts`.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.load_normalized import SEISMIC_NETWORK_CATALOG, WMO_WEATHER_CODES

spark = SparkSession.builder.appName("TrackA-Gold-Star-Schema").getOrCreate()

try:
    dbutils.widgets.text("schema_name", "earthquake_weather_lakehouse", "Target Schema")
    schema_name = dbutils.widgets.get("schema_name")
except NameError:
    schema_name = "earthquake_weather_lakehouse"

spark.sql(f"USE SCHEMA {schema_name}")

# COMMAND ----------

silver_eq = spark.table("silver_earthquakes")
silver_loc = spark.table("silver_locations")
silver_wx = spark.table("silver_weather_observations")

# 1. Gold Dim Date
dim_date_src = (
    silver_eq.select(F.to_date("event_time_utc").alias("full_date"))
    .distinct()
    .select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("full_date"),
        F.year("full_date").alias("year"),
        F.quarter("full_date").alias("quarter"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.dayofmonth("full_date").alias("day_of_month"),
        F.dayofweek("full_date").alias("day_of_week"),
        F.date_format("full_date", "EEEE").alias("day_name"),
        F.when(F.dayofweek("full_date").isin([1, 7]), F.lit(1)).otherwise(F.lit(0)).alias("is_weekend"),
    )
)

if spark.catalog.tableExists("gold_dim_date"):
    DeltaTable.forName(spark, "gold_dim_date").alias("t").merge(
        dim_date_src.alias("s"), "t.date_key = s.date_key"
    ).whenNotMatchedInsertAll().execute()
else:
    dim_date_src.write.format("delta").mode("overwrite").saveAsTable("gold_dim_date")

# 2. Gold Dim Location (deterministic surrogate key via abs(xxhash64))
dim_location_src = silver_loc.select(
    F.abs(F.xxhash64("location_id")).alias("location_key"),
    "location_id",
    "latitude",
    "longitude",
    F.when(F.col("latitude") >= 0, F.lit("N")).otherwise(F.lit("S")).alias("hemisphere_ns"),
    F.when(F.col("longitude") >= 0, F.lit("E")).otherwise(F.lit("W")).alias("hemisphere_ew"),
    "place_description",
    F.coalesce("region_name", F.lit("Unknown")).alias("region_name"),
    "elevation_m",
    "timezone",
)

if spark.catalog.tableExists("gold_dim_location"):
    DeltaTable.forName(spark, "gold_dim_location").alias("t").merge(
        dim_location_src.alias("s"), "t.location_id = s.location_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
else:
    dim_location_src.write.format("delta").mode("overwrite").saveAsTable("gold_dim_location")

# 3. Gold Dim Weather Condition
wmo_rows = [(-1, "Unavailable", "Unknown", 0)] + [
    (code, label, sev, precip) for code, (label, sev, precip) in WMO_WEATHER_CODES.items()
]
dim_wx_src = spark.createDataFrame(
    wmo_rows, ["wmo_code", "condition_label", "severity_category", "is_precipitation_event"]
).withColumn("weather_condition_key", F.abs(F.xxhash64("wmo_code")))
dim_wx_src.write.format("delta").mode("overwrite").saveAsTable("gold_dim_weather_condition")

# 4. Gold Dim Seismic Network
observed_nets = silver_eq.select("network_code").distinct().collect()
net_rows = []
for row in observed_nets:
    code = row["network_code"]
    name, region = SEISMIC_NETWORK_CATALOG.get(code, (f"Network ({code.upper()})", "Unspecified"))
    net_rows.append((code, name, region))
dim_net_src = spark.createDataFrame(net_rows, ["network_code", "network_name", "agency_region"]).withColumn(
    "network_key", F.abs(F.xxhash64("network_code"))
)
dim_net_src.write.format("delta").mode("overwrite").saveAsTable("gold_dim_seismic_network")

# 5. Gold Fact Earthquake Weather Alerts
hazard_expr = F.round(
    F.greatest(F.coalesce(F.col("e.magnitude"), F.lit(0.0)), F.lit(0.0)) * 10.0
    + F.when(F.col("e.tsunami_flag") == 1, F.lit(25.0)).otherwise(F.lit(0.0))
    + F.greatest(F.coalesce(F.col("w.precipitation_mm"), F.lit(0.0)), F.lit(0.0)) * 1.5
    + F.greatest(F.coalesce(F.col("w.wind_speed_10m_kmh"), F.lit(0.0)), F.lit(0.0)) * 0.25,
    2,
)

fact_src = (
    silver_eq.alias("e")
    .join(silver_loc.alias("l"), F.col("e.location_id") == F.col("l.location_id"), "inner")
    .join(silver_wx.alias("w"), F.col("e.event_id") == F.col("w.event_id"), "left")
    .withColumn("composite_hazard_score", hazard_expr)
    .withColumn(
        "alert_priority_tier",
        F.when((F.col("e.tsunami_flag") == 1) | (F.col("composite_hazard_score") >= 70.0), "Critical")
        .when(F.col("composite_hazard_score") >= 45.0, "High")
        .when(F.col("composite_hazard_score") >= 25.0, "Moderate")
        .otherwise("Low"),
    )
    .select(
        F.abs(F.xxhash64("e.event_id")).alias("alert_fact_key"),
        F.col("e.event_id"),
        F.date_format("e.event_time_utc", "yyyyMMdd").cast("int").alias("date_key"),
        F.abs(F.xxhash64("e.location_id")).alias("location_key"),
        F.abs(F.xxhash64(F.coalesce(F.col("w.wmo_code"), F.lit(-1)))).alias("weather_condition_key"),
        F.abs(F.xxhash64("e.network_code")).alias("network_key"),
        F.col("e.magnitude"),
        F.col("l.depth_km"),
        F.col("e.significance").alias("significance_score"),
        F.col("e.tsunami_flag"),
        F.col("e.alert_level"),
        F.col("e.felt_reports"),
        F.col("w.temperature_2m_c"),
        F.col("w.relative_humidity_pct"),
        F.col("w.precipitation_mm"),
        F.col("w.wind_speed_10m_kmh"),
        F.col("w.surface_pressure_hpa"),
        F.col("composite_hazard_score"),
        F.col("alert_priority_tier"),
        F.col("e.event_time_utc"),
        F.col("e.updated_time_utc"),
    )
)

if spark.catalog.tableExists("gold_fact_earthquake_weather_alerts"):
    (
        DeltaTable.forName(spark, "gold_fact_earthquake_weather_alerts")
        .alias("t")
        .merge(fact_src.alias("s"), "t.event_id = s.event_id")
        .whenMatchedUpdateAll(condition="s.updated_time_utc >= t.updated_time_utc")
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    fact_src.write.format("delta").mode("overwrite").saveAsTable("gold_fact_earthquake_weather_alerts")

print("Gold Star Schema build completed.")
