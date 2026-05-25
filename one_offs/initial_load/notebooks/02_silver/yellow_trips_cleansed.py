# Databricks notebook source
from pyspark.sql.functions import expr, col, when, min, max

# COMMAND ----------

df = spark.read.table("nyctaxi.01_bronze.yellow_trips_raw")

# COMMAND ----------

df = df.filter((df.tpep_pickup_datetime >= '2025-09-01') & (df.tpep_pickup_datetime < '2026-03-01'))

# COMMAND ----------

df = df.select(
    (when(df.VendorID == 1,"Creative Mobile Technologies, LLC").when(df.VendorID == 2, "Curb Mobility, LLC").when(df.VendorID == 6, "Myle Technologies Inc").when(df.VendorID == 7, "Helix")).alias('vendor'),
    col("tpep_pickup_datetime"),
    col("tpep_dropoff_datetime"),
    col("passenger_count"),
    col("trip_distance"),
    (when(df.RatecodeID == 1, "Standard rate").\
        when(df.RatecodeID == 2, "JFK").when(df.RatecodeID == 3, "Newark").\
        when(df.RatecodeID == 4, "Nassau or Westchester").\
        when(df.RatecodeID == 5, " Negotiated fare").\
        when(df.RatecodeID == 6, "Group ride").\
        when(df.RatecodeID == 99, "Null/unknown")).\
        alias("rate_type"),
    col("store_and_fwd_flag"),
    col("PULocationID").alias("pu_location_id"),
    col("DOLocationID").alias("do_location_id"),
    (when(df.payment_type == 0, "Flex Fare trip").\
        when(df.payment_type == 1, "Credit card").\
        when(df.payment_type == 2, "Cash").\
        when(df.payment_type == 3, "No charge").\
        when(df.payment_type == 4, "Dispute").\
        when(df.payment_type == 5, "Unknown").\
        when(df.payment_type == 6, "Voided trip")).alias("payment_type"),
    col("fare_amount"),
    col("extra"),
    col("mta_tax"),
    col("tip_amount"),
    col("tolls_amount"),
    col("improvement_surcharge"),
    col("total_amount"),
    col("congestion_surcharge"),
    col("Airport_fee").alias("airport_fee"),
    col("cbd_congestion_fee"),
    col("processed_timestamp")
)


# COMMAND ----------

df.write.mode('overwrite').saveAsTable('nyctaxi.02_silver.yellow_trips_cleansed')