# Databricks notebook source
from pyspark.sql.functions import current_timestamp
from dateutil.relativedelta import relativedelta
from datetime import date

# COMMAND ----------


two_months_ago = date.today() - relativedelta(months=2)
formatted_date = two_months_ago.strftime("%Y-%m")

df = spark.read.format("parquet").load(f'/Volumes/nyctaxi/00_landing/data_sources/nyctaxi_yellow/{formatted_date}')
df = df.withColumn("processed_timestamp", current_timestamp())

# COMMAND ----------

df.write.mode('append').saveAsTable('nyctaxi.01_bronze.yellow_trips_raw')