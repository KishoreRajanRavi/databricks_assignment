# Databricks notebook source
def read_files(path:str):
    return spark.read.option("header",True).csv(path)

# COMMAND ----------

import re
from pyspark.sql import SparkSession

# Function to convert camelCase to snake_case
def employee_snake_df(name):
    return re.sub(r'(?<!^)(?=[A-Z])', '_', name).lower()

# COMMAND ----------

