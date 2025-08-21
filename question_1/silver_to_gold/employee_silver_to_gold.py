# Databricks notebook source
# MAGIC %run ../source_to_bronze/utils

# COMMAND ----------

employee_df = spark.read.table("assignment.employee_info.dim_employee")
display(employee_df)

# COMMAND ----------

department_df = spark.read \
    .option("header", True) \
    .csv("/Volumes/assignment/readfiles/files/Department-Q1.csv")
# read country.csv
country_df = spark.read \
    .option("header", True) \
    .csv("/Volumes/assignment/readfiles/files/Country-Q1.csv")

# COMMAND ----------

from pyspark.sql.functions import sum
df_join_salary=employee_df.join(department_df,employee_df["Department"]==department_df["DepartmentID"],"inner")

df_join_salary.groupBy("DepartmentName").agg(sum("Salary").alias("total_salary")).orderBy("total_salary", ascending=False).display()




# COMMAND ----------

#joincountry
df_country_join = df_join_salary.join(
    country_df,
  df_join_salary["Country"] == country_df["CountryCode"],
    "inner"
)
display(df_country_join)

# COMMAND ----------

from pyspark.sql.functions import count,col,avg
df_country_join.groupBy("CountryName","DepartmentName").agg(count(col("EmployeeID")).alias("Employee_count")).sort("Employee_count", ascending=False).display()

# COMMAND ----------

df_country_join.select("CountryName","DepartmentName").display()

# COMMAND ----------

df_country_join.groupBy("DepartmentName") \
    .agg(avg("Age").alias("avg_age")).sort("avg_age").display()

# COMMAND ----------

from pyspark.sql.functions import current_date

def add_load_data(dataframe):
    return dataframe.withColumn("load_date", current_date())

employee_load_data = add_load_data(employee_df)
country_load_data = add_load_data(country_df)
department_load_data = add_load_data(department_df)

# COMMAND ----------

display(employee_load_data)
display(country_load_data)
display(department_load_data)

# COMMAND ----------

