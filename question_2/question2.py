# Databricks notebook source
import requests
import json

# COMMAND ----------

api_url="https://reqres.in/api/users"

# COMMAND ----------

page=2
all_data=[]

# COMMAND ----------

response=requests.get(api_url, params={"page":page})
result=response.json()

if result:
    data=result.get("data",[])
    all_data.extend(data)
    page+=1

# COMMAND ----------

response

# COMMAND ----------

for user in all_data:
    print(user)

# COMMAND ----------

all_data 

# COMMAND ----------



# COMMAND ----------

import requests
api_url = "https://reqres.in/api/users"
page = 2
all_data = []
while True:
    response = requests.get(api_url, params={"page": page})
    if response.status_code != 200:
        print(f"Failed to fetch page {page}")
        break
    result = response.json()
    data = result.get("data", [])
    if not data:
        break
    all_data.extend(data)
    page += 1
# Print each user record
for user in all_data:
    print(user)

# COMMAND ----------

#read dataframe with a custom schema
from pyspark.sql.types import StructType,StructField, StringType, IntegerType
schema = StructType([ \
    StructField("id", IntegerType(), True), \
    StructField("email", StringType(), True), \
    StructField("first_name", StringType(), True), \
    StructField("last_name", StringType(), True), \
    StructField("avatar", StringType(), True)])
df=spark.createDataFrame(all_data,schema)
display(df)

# COMMAND ----------

from pyspark.sql.functions import lit, current_date
df=df.withColumn("site_address",lit("reqres.in"))\
    .withColumn("load_date",current_date())
display(df)

# COMMAND ----------

df.write.format("delta").mode("overwrite").saveAsTable(
    "assignment.site_info.person_info"
)

# COMMAND ----------

df2 = spark.read.table("assignment.site_info.person_info")
display(df2)

# COMMAND ----------

