# Databricks notebook source
# DBTITLE 1,Install dependencies
# MAGIC %pip install pandas xlsxwriter --quiet

# COMMAND ----------

# DBTITLE 1,Load S3 to SharePoint Functions
# MAGIC %run /Users/diosel-enid.sanchez@takeda.com/ddt-learning-corp-ddt-learning-platforms/Includes/S3_to_SharePoint_Functions

# COMMAND ----------

# DBTITLE 1,Run S3 to SharePoint Transfer
run_s3_to_sharepoint()