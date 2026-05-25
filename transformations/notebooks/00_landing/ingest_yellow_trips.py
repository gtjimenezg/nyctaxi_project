# Databricks notebook source
import urllib.request
import shutil
import os
from datetime import date, datetime, timezone
from dateutil.relativedelta import relativedelta

# COMMAND ----------

#Obtains the year-month for 2 months prior to the current month in yyyy-MM format
two_months_ago = date.today() - relativedelta(months=2)
formatted_date = two_months_ago.strftime("%Y-%m")

#Define the local path directory for this date's data
dir_path = f'/Volumes/nyctaxi/00_landing/data_sources/nyctaxi_yellow/{formatted_date}'

#Define the full path for the downloaded file
local_path = f"{dir_path}/yellow_tripdata_{formatted_date}.parquet"

try:
    #Check if the file already exists
    dbutils.fs.ls(local_path)

    #If the file already exists, then set continue_stream to "no"
    dbutils.jobs.taskValues.set(key="continue_stream", value="no")
    print("File already downloaded, aborting downstream tasks")
except:
    try:
        #Construct the URL for the Parquet file corresponding to this month
        url = f'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{formatted_date}.parquet'

        #Open a connection and stream the remote file
        response = urllib.request.urlopen(url)

        #Create the local directory for this date's data
        os.makedirs(dir_path, exist_ok=True)

        #Save the streamed content to the local file in binary code
        with open(local_path, 'wb') as f:
            shutil.copyfileobj(response, f) #Copy data from response to file
        
        #Set continue_streamed to yes if the file was loaded
        dbutils.jobs.taskValues.set(key="continue_stream", value="yes")
        print("File succesfully uploaded in current run")

    except Exception as e:
        #Set continue_stream to "no" if the file was not loaded
        dbutils.jobs.taskValues.set(key="continue_stream", value="no")
        print(f"File download failed: {str(e)}")