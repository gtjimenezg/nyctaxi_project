# Databricks notebook source
import os
import sys

project_root = os.path.abspath(os.path.join(os.getcwd(),"../.."))
if project_root not in sys:
    sys.path.append(project_root)

from pyspark.sql.functions import col, timestamp_diff
from pyspark.sql.types import TimestampType
from datetime import date
from dateutil.relativedetal import relativedelta
from modules.utils.date_utils import get_month_start_n_months_ago

# COMMAND ----------

#Get the first date of the month two months ago
two_months_ago_start = get_month_start_n_months_ago(2)

# COMMAND ----------

#Load cleansed yellow traxi trips from Silver layer
#and filter to only include trips with a pickup date
#later than the start date from two months ago
yellow_trips_df = spark.read.table('nyctaxi.02_silver.yellow_trips_cleansed').filter(f"tpep_pickup_datetime > '{two_months_ago_start}'")

taxi_zone_lookup_df = spark.read.table('nyctaxi.02_silver.taxi_zone_lookup')

# COMMAND ----------

df_pu_int = yellow_trips_df.join(taxi_zone_lookup_df, yellow_trips_df.pu_location_id == taxi_zone_lookup_df.location_id, 'left').\
    select(
        *yellow_trips_df.columns,
        taxi_zone_lookup_df.borough.alias("pu_borough"),
        taxi_zone_lookup_df.zone.alias("pu_zone")
    )

# COMMAND ----------

df = df_pu_int.join(taxi_zone_lookup_df, df_pu_int.do_location_id == taxi_zone_lookup_df.location_id, 'left').\
    select(
        *df_pu_int.columns,
        taxi_zone_lookup_df.borough.alias("do_borough"),
        taxi_zone_lookup_df.zone.alias("do_zone"),
        timestamp_diff('MINUTE',col('tpep_pickup_datetime'), col('tpep_dropoff_datetime')).alias("trip_duration_mins")
    )


# COMMAND ----------

final_columns = ['vendor',
 'tpep_pickup_datetime',
 'tpep_dropoff_datetime',
 'trip_duration_mins',
 'passenger_count',
 'trip_distance',
 'rate_type',
 'store_and_fwd_flag',
 'pu_borough', 
 'do_borough',
 'pu_zone',
 'do_zone',
 'payment_type',
 'fare_amount',
 'extra',
 'mta_tax',
 'tip_amount',
 'tolls_amount',
 'improvement_surcharge',
 'total_amount',
 'congestion_surcharge',
 'airport_fee',
 'cbd_congestion_fee',
 'processed_timestamp',
 ]

# COMMAND ----------

yellow_trips_enriched = df.select(final_columns)

# COMMAND ----------

yellow_trips_enriched.write.mode('append').saveAsTable('nyctaxi.02_silver.yellow_trips_enriched')