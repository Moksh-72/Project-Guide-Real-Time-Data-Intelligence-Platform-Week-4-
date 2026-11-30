# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze Layer Ingestion (Delta Lake)
# MAGIC Reads raw enriched landing-zone JSON files into an append-only Bronze Delta table
# MAGIC (`bronze_earthquake_weather_raw`), partitioned by `ingest_date`.

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

spark = SparkSession.builder.appName("TrackA-Bronze-Ingestion").getOrCreate()

# COMMAND ----------

# Databricks widgets for environment-independent execution
try:
    dbutils.widgets.text("schema_name", "earthquake_weather_lakehouse", "Target Schema")
    dbutils.widgets.text(
        "landing_zone_path",
        "/Volumes/workspace/default/landing_zone/earthquake_weather_*.json",
        "Landing Zone JSON Glob",
    )
    schema_name = dbutils.widgets.get("schema_name")
    landing_zone_path = dbutils.widgets.get("landing_zone_path")
except NameError:
    schema_name = "earthquake_weather_lakehouse"
    landing_zone_path = "landing_zone/sample_earthquake_weather.json"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
spark.sql(f"USE SCHEMA {schema_name}")

# COMMAND ----------

raw_batch_df = spark.read.option("multiLine", "true").json(landing_zone_path)

bronze_df = (
    raw_batch_df.select(F.explode(F.col("records")).alias("rec"))
    .select(
        F.col("rec.event_id").cast(StringType()).alias("event_id"),
        F.col("rec.ingestion_metadata.batch_id").alias("batch_id"),
        F.to_timestamp(F.col("rec.ingestion_metadata.ingested_at_utc")).alias("ingested_at_utc"),
        F.to_date(F.col("rec.ingestion_metadata.ingested_at_utc")).alias("ingest_date"),
        F.col("rec.ingestion_metadata.source_feed").alias("source_feed"),
        F.col("rec.ingestion_metadata.payload_hash").alias("payload_hash"),
        F.to_json(F.col("rec.earthquake")).alias("earthquake_json"),
        F.to_json(F.col("rec.location")).alias("location_json"),
        F.to_json(F.col("rec.weather")).alias("weather_json"),
    )
    .filter(F.col("event_id").isNotNull())
)

(
    bronze_df.write.format("delta")
    .mode("append")
    .partitionBy("ingest_date")
    .option("mergeSchema", "true")
    .saveAsTable("bronze_earthquake_weather_raw")
)

print(f"Bronze ingestion complete. Rows appended: {bronze_df.count()}")
