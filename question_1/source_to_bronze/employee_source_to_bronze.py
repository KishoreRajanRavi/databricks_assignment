# Databricks notebook source
# MAGIC %run ./utils

# COMMAND ----------

from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("Spark DataFrames").getOrCreate()
employee="/Volumes/assignment/readfiles/files/Employee-Q1.csv"
department="/Volumes/assignment/readfiles/files/Department-Q1.csv"
country="/Volumes/assignment/readfiles/files/Country-Q1.csv"

# COMMAND ----------

employee_df=read_files(employee)
department_df=read_files(department)
country_df=read_files(country)
display(employee_df)
display(department_df)
display(country_df)

# COMMAND ----------

