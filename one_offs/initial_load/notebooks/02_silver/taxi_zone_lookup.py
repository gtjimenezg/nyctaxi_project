# Databricks notebook source
from pyspark.sql.functions import col, current_timestamp, lit
from pyspark.sql.types import TimestampType, IntegerType

# COMMAND ----------

df = spark.read.format('csv').options(header=True).load('/Volumes/nyctaxi/00_landing/data_sources/lookup/taxi_zone_lookup.csv')

# COMMAND ----------

df = df.select(
    col("LocationID").cast(IntegerType()).alias("location_id"),
    col("Borough").alias("borough"),
    col("Zone").alias("zone"),
    col("service_zone"),
    current_timestamp().alias("effective_date"),
    lit(None).cast(TimestampType()).alias("end_date")
)

df.display()

# COMMAND ----------

df.write.saveAsTable('nyctaxi.02_silver.taxi_zone_lookup')

# COMMAND ----------

