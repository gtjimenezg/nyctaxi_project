# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS nyctaxi
# MAGIC MANAGED LOCATION 'abfss://unity-catalog-storage@dbstorage66rhdf4yjv76g.dfs.core.windows.net/7405613501394251';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS nyctaxi.00_landing

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS nyctaxi.00_landing.data_sources

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS nyctaxi.01_bronze

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS nyctaxi.02_silver

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS nyctaxi.03_gold

# COMMAND ----------

