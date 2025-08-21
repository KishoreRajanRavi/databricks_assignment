# Databricks notebook source
# MAGIC %run /Workspace/source_to_bronze/utils

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType
employee_schema = StructType([
    StructField("EmployeeID", IntegerType(), True),
    StructField("EmployeeName", StringType(), True),
    StructField("Department", StringType(), True),
    StructField("Country", StringType(), True),
    StructField("Salary", IntegerType(), True),
    StructField("Age", IntegerType(), True)
])
department_schema = StructType([
    StructField("DepartmentID", StringType(), True),
    StructField("DepartmentName", StringType(), True)
])
country_schema = StructType([
    StructField("CountryCode", StringType(), True),
    StructField("CountryName", StringType(), True)
])


# COMMAND ----------

# read employee.csv
employee_df = spark.read \
    .schema(employee_schema) \
    .option("header", True) \
    .csv("/Volumes/assignment/readfiles/files/Employee-Q1.csv")
# read department.csv
department_df = spark.read \
    .schema(department_schema) \
    .option("header", True) \
    .csv("/Volumes/assignment/readfiles/files/Department-Q1.csv")
# read country.csv
country_df = spark.read \
    .schema(country_schema) \
    .option("header", True) \
    .csv("/Volumes/assignment/readfiles/files/Country-Q1.csv")


# COMMAND ----------


def camel_to_snake_case(camel_str):
    s1 = re.sub('(.)([A-Z][a-z]+)', r'\1_\2', camel_str)
    return re.sub('([a-z0-9])([A-Z])', r'\1_\2', s1).lower()

def rename_columns_to_snake_case(df):
    new_cols = [camel_to_snake_case(col) for col in df.columns]
    return df.toDF(*new_cols)


# COMMAND ----------

read_employee=rename_columns_to_snake_case(employee_df)
read_dep=rename_columns_to_snake_case(department_df)
read_country=rename_columns_to_snake_case(country_df)

display(read_employee)
display(read_dep)
display(read_country)

# COMMAND ----------

# Add load_date
from pyspark.sql.functions import current_date
employee_final_df = read_employee.withColumn("load_date", current_date())
# Preview schema
display(employee_final_df)


# COMMAND ----------

employee_df = employee_df.withColumn("load_date", current_date())

spark.sql("CREATE DATABASE IF NOT EXISTS Employee_info")

employee_df.write.format("delta") .mode("overwrite").option("overwriteSchema", "true").saveAsTable("assignment.employee_info.dim_employee")

# COMMAND ----------



# COMMAND ----------

