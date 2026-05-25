# Databricks notebook source
from pyspark.sql.functions import current_timestamp

# COMMAND ----------

df = spark.read.format("parquet").load('/Volumes/nyctaxi/00_landing/data_sources/nyctaxi_yellow/*')
df = df.withColumn("processed_timestamp", current_timestamp())

# COMMAND ----------

#Esta fue mi manera, pero es mucho tiene mas sentido de la forma de arriba

"""df_2026_01 = spark.read.format("parquet").load('/Volumes/nyctaxi/landing/data_sources/nyctaxi_yellow/2026-01/yellow_tripdata_2026-01.parquet')
df_2026_01 = df_2026_01.withColumn("processed_timestamp", lit(current_timestamp()))
                      
df_2026_02 = spark.read.format("parquet").load('/Volumes/nyctaxi/landing/data_sources/nyctaxi_yellow/2026-02/yellow_tripdata_2026-02.parquet')
df_2026_02 = df_2026_02.withColumn("processed_timestamp", lit(current_timestamp()))
                                   
df_2026_03 = spark.read.format("parquet").load('/Volumes/nyctaxi/landing/data_sources/nyctaxi_yellow/2026-03/yellow_tripdata_2026-03.parquet')
df_2026_03 = df_2026_03.withColumn("processed_timestamp", lit(current_timestamp()))
                                   
df_2025_10 = spark.read.format("parquet").load('/Volumes/nyctaxi/landing/data_sources/nyctaxi_yellow/2025-10/yellow_tripdata_2025-10.parquet')
df_2025_10 = df_2025_10.withColumn("processed_timestamp", lit(current_timestamp()))
                                   
df_2025_11 = spark.read.format("parquet").load('/Volumes/nyctaxi/landing/data_sources/nyctaxi_yellow/2025-11/yellow_tripdata_2025-11.parquet')
df_2025_11 = df_2025_11.withColumn("processed_timestamp", lit(current_timestamp()))
                                   
df_2025_12 = spark.read.format("parquet").load('/Volumes/nyctaxi/landing/data_sources/nyctaxi_yellow/2025-12/yellow_tripdata_2025-12.parquet')
df_2025_12 = df_2025_12.withColumn("processed_timestamp", lit(current_timestamp()))

df_2025 = df_2025_10.union(df_2025_11).union(df_2025_12)
df_2026 = df_2026_01.union(df_2026_02).union(df_2026_03)
df = df_2025.union(df_2026)


"""

# COMMAND ----------

df.write.mode('overwrite').format('delta').saveAsTable('nyctaxi.01_bronze.yellow_trips_raw')