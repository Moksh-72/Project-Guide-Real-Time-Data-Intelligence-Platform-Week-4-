# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver Layer Cleaning, Validation & 3NF Deduplication (Delta Lake MERGE)
# MAGIC Parses JSON columns from `bronze_earthquake_weather_raw`, enforces data quality
# MAGIC bounds, deduplicates recurring USGS events using `updated_time_utc`, and performs
# MAGIC idempotent Delta `MERGE INTO` upserts into normalized Silver Delta tables.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

spark = SparkSession.builder.appName("TrackA-Silver-Cleaning").getOrCreate()

try:
    dbutils.widgets.text("schema_name", "earthquake_weather_lakehouse", "Target Schema")
    schema_name = dbutils.widgets.get("schema_name")
except NameError:
    schema_name = "earthquake_weather_lakehouse"

spark.sql(f"USE SCHEMA {schema_name}")

# COMMAND ----------

earthquake_schema = StructType(
    [
        StructField("magnitude", DoubleType(), True),
        StructField("mag_type", StringType(), True),
        StructField("place", StringType(), True),
        StructField("event_time_utc", StringType(), True),
        StructField("updated_time_utc", StringType(), True),
        StructField("tsunami", IntegerType(), True),
        StructField("alert", StringType(), True),
        StructField("sig", IntegerType(), True),
        StructField("felt", IntegerType(), True),
        StructField("cdi", DoubleType(), True),
        StructField("mmi", DoubleType(), True),
        StructField("net", StringType(), True),
        StructField("status", StringType(), True),
        StructField("type", StringType(), True),
        StructField("detail_url", StringType(), True),
    ]
)

location_schema = StructType(
    [
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("depth_km", DoubleType(), True),
        StructField("elevation_m", DoubleType(), True),
        StructField("timezone", StringType(), True),
        StructField("timezone_abbreviation", StringType(), True),
        StructField("utc_offset_seconds", IntegerType(), True),
    ]
)

weather_schema = StructType(
    [
        StructField("status", StringType(), True),
        StructField("observed_time_utc", StringType(), True),
        StructField("temperature_2m_c", DoubleType(), True),
        StructField("relative_humidity_pct", DoubleType(), True),
        StructField("apparent_temp_c", DoubleType(), True),
        StructField("precipitation_mm", DoubleType(), True),
        StructField("wmo_code", IntegerType(), True),
        StructField("surface_pressure_hpa", DoubleType(), True),
        StructField("wind_speed_10m_kmh", DoubleType(), True),
        StructField("wind_direction_10m_deg", DoubleType(), True),
        StructField("is_day", IntegerType(), True),
    ]
)

# COMMAND ----------

bronze_df = spark.table("bronze_earthquake_weather_raw")

parsed_df = (
    bronze_df.withColumn("eq", F.from_json("earthquake_json", earthquake_schema))
    .withColumn("loc", F.from_json("location_json", location_schema))
    .withColumn("wx", F.from_json("weather_json", weather_schema))
    .withColumn("event_ts", F.to_timestamp("eq.event_time_utc"))
    .withColumn("updated_ts", F.to_timestamp("eq.updated_time_utc"))
    # Data-quality filters
    .filter(F.col("loc.latitude").between(-90.0, 90.0))
    .filter(F.col("loc.longitude").between(-180.0, 180.0))
    .filter(F.col("event_ts").isNotNull() & F.col("updated_ts").isNotNull())
)

# Deduplicate recurring/updated events within Bronze before MERGE
dedup_window = Window.partitionBy("event_id").orderBy(
    F.col("updated_ts").desc(), F.col("ingested_at_utc").desc()
)
latest_df = (
    parsed_df.withColumn("rn", F.row_number().over(dedup_window))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .withColumn(
        "location_id",
        F.substring(
            F.sha1(
                F.concat_ws(
                    "|",
                    F.format_number("loc.latitude", 4),
                    F.format_number("loc.longitude", 4),
                    F.coalesce(F.format_number("loc.depth_km", 2), F.lit("na")),
                )
            ),
            1,
            16,
        ),
    )
)

# COMMAND ----------

# 1. Silver Locations
silver_locations_src = (
    latest_df.select(
        "location_id",
        F.col("loc.latitude").alias("latitude"),
        F.col("loc.longitude").alias("longitude"),
        F.col("loc.depth_km").alias("depth_km"),
        F.col("eq.place").alias("place_description"),
        F.coalesce(
            F.trim(F.element_at(F.split(F.col("eq.place"), ","), -1)),
            F.col("eq.place"),
            F.lit("Unknown"),
        ).alias("region_name"),
        F.col("loc.elevation_m").alias("elevation_m"),
        F.col("loc.timezone").alias("timezone"),
        F.col("loc.timezone_abbreviation").alias("timezone_abbreviation"),
        F.col("loc.utc_offset_seconds").alias("utc_offset_seconds"),
    )
    .dropDuplicates(["location_id"])
)

if spark.catalog.tableExists("silver_locations"):
    DeltaTable.forName(spark, "silver_locations").alias("t").merge(
        silver_locations_src.alias("s"), "t.location_id = s.location_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
else:
    silver_locations_src.write.format("delta").mode("overwrite").saveAsTable("silver_locations")

# 2. Silver Earthquakes (idempotent MERGE guarded by updated_time_utc & payload_hash)
silver_eq_src = latest_df.select(
    "event_id",
    "location_id",
    F.lower(F.coalesce(F.col("eq.net"), F.lit("us"))).alias("network_code"),
    "batch_id",
    F.col("eq.magnitude").alias("magnitude"),
    F.col("eq.mag_type").alias("mag_type"),
    F.coalesce(F.col("eq.type"), F.lit("earthquake")).alias("event_type"),
    F.col("eq.status").alias("status"),
    F.when(F.col("eq.tsunami") == 1, F.lit(1)).otherwise(F.lit(0)).alias("tsunami_flag"),
    F.col("eq.alert").alias("alert_level"),
    F.col("eq.sig").alias("significance"),
    F.col("eq.felt").alias("felt_reports"),
    F.col("eq.cdi").alias("cdi"),
    F.col("eq.mmi").alias("mmi"),
    F.col("event_ts").alias("event_time_utc"),
    F.col("updated_ts").alias("updated_time_utc"),
    F.col("eq.detail_url").alias("detail_url"),
    "payload_hash",
)

if spark.catalog.tableExists("silver_earthquakes"):
    (
        DeltaTable.forName(spark, "silver_earthquakes")
        .alias("t")
        .merge(silver_eq_src.alias("s"), "t.event_id = s.event_id")
        .whenMatchedUpdateAll(
            condition="s.updated_time_utc >= t.updated_time_utc AND s.payload_hash <> t.payload_hash"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    silver_eq_src.write.format("delta").mode("overwrite").partitionBy("network_code").saveAsTable(
        "silver_earthquakes"
    )

# 3. Silver Weather Observations
silver_wx_src = latest_df.select(
    F.substring(
        F.sha1(F.concat_ws("|", F.col("event_id"), F.coalesce(F.col("wx.observed_time_utc"), F.lit("unknown")))),
        1,
        16,
    ).alias("observation_id"),
    "event_id",
    "location_id",
    F.col("wx.wmo_code").alias("wmo_code"),
    F.col("wx.observed_time_utc").alias("observed_time_utc"),
    F.coalesce(F.col("wx.status"), F.lit("ok")).alias("weather_status"),
    F.col("wx.temperature_2m_c").alias("temperature_2m_c"),
    F.when(
        F.col("wx.relative_humidity_pct").between(0.0, 100.0),
        F.col("wx.relative_humidity_pct"),
    ).alias("relative_humidity_pct"),
    F.col("wx.apparent_temp_c").alias("apparent_temp_c"),
    F.when(F.col("wx.precipitation_mm") >= 0.0, F.col("wx.precipitation_mm")).alias("precipitation_mm"),
    F.when(F.col("wx.surface_pressure_hpa") > 0.0, F.col("wx.surface_pressure_hpa")).alias(
        "surface_pressure_hpa"
    ),
    F.when(F.col("wx.wind_speed_10m_kmh") >= 0.0, F.col("wx.wind_speed_10m_kmh")).alias(
        "wind_speed_10m_kmh"
    ),
    F.when(
        F.col("wx.wind_direction_10m_deg").between(0.0, 360.0),
        F.col("wx.wind_direction_10m_deg"),
    ).alias("wind_direction_10m_deg"),
    F.col("wx.is_day").alias("is_day"),
)

if spark.catalog.tableExists("silver_weather_observations"):
    DeltaTable.forName(spark, "silver_weather_observations").alias("t").merge(
        silver_wx_src.alias("s"), "t.event_id = s.event_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
else:
    silver_wx_src.write.format("delta").mode("overwrite").saveAsTable("silver_weather_observations")

print("Silver Delta Lake merge completed.")
