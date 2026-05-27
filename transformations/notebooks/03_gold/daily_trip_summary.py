# Databricks notebook source
import os
import sys

project_root = os.path.abspath(os.path.join(os.getcwd(),"../.."))
if project_root not in sys:
    sys.path.append(project_root)

from pyspark.sql.functions import col, min, max, avg, sum, count, round
from pyspark.sql.types import DateType
from dateutil.relativedelta import relativedelta
from datetime import date
from modules.utils.date_utils import get_month_start_n_months_ago

# COMMAND ----------

#Get the first date of the month two months ago
two_months_ago_start = get_month_start_n_months_ago(2)

# COMMAND ----------

#Load enriched yellow traxi trips from Silver layer
#and filter to only include trips with a pickup date
#later than the start date from two months ago
df = spark.read.table('nyctaxi.02_silver.yellow_trips_enriched').filter(f"tpep_pickup_datetime > '{two_months_ago_start}")

# COMMAND ----------

daily_trip_summary = df.groupBy(col('tpep_pickup_datetime').cast(DateType()).alias('pickup_date')).\
    agg(count('*').alias('total_trips'), 
        round(avg('passenger_count'),1).alias('avg_passengers_per_trip'),
        round(avg('trip_distance'),2).alias('avg_distance_per_trip'),
        round(avg('fare_amount'),1).alias('avg_fare_per_trip'),
        max('fare_amount').alias('max_fare'),
        min('fare_amount').alias('min_fare'),
        round(sum('total_amount'),2).alias('total_revenue')
        )

# COMMAND ----------

daily_trip_summary.write.mode('append').saveAsTable('nyctaxi.03_gold.daily_trip_summary')

# COMMAND ----------

