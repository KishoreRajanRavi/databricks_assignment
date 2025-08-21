# Databricks Assignment 🚀

This repository contains solutions for the **Databricks Assignment**, implemented on Databricks using Apache Spark.  
The assignment is divided into two parts:

- **Question 1:** Implementation of Medallion Architecture (Bronze → Silver → Gold)  
- **Question 2:** API data ingestion and storage in Delta table  

---

## 📂 Repository Structure

**question_1/**

├── source_to_bronze/      # Ingest raw data from source into Bronze layer

├── bronze_to_silver/      # Apply schema, clean, and transform data into Silver layer

└── silver_to_gold/        # Aggregate, enrich, and store data in Gold layer


**question_2/**

└── question_2.py          # API data ingestion
