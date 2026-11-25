# Databricks notebook source
# DBTITLE 1,Install deep-translator and langdetect (free)
# MAGIC %pip install deep-translator langdetect --quiet
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Load CorpPhilReport Functions
# MAGIC %run /Users/diosel-enid.sanchez@takeda.com/ddt-learning-corp-ddt-learning-platforms/Includes/CorpPhilReport_Functions

# COMMAND ----------

# DBTITLE 1,Run Corp Phil Report
run_corp_phil_report()