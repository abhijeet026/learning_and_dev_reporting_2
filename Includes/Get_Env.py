# Databricks notebook source
# MAGIC %sh
# MAGIC
# MAGIC # /Workspace/Users/diosel-enid.sanchez@takeda.com/cdp-framework-v2/CDP_AUTOMATION/Cluster_Files/cdp_init_script.sh

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import importlib.util
from urllib.parse import urlparse
from databricks.sdk import WorkspaceClient
from typing import Optional

# COMMAND ----------

def extract_databricks_info() -> tuple:
    try:
        workspace_url = spark.conf.get("spark.databricks.workspaceUrl")
        workspace_name = workspace_url.split('.')[0]
        parsed_url = urlparse(workspace_name)
        workspace_info = parsed_url.path.split('-')[1]
        # Mapping need due to the URL returned values "prd for prod" and "tst for tets"
        env_mapping = {
            'prd': 'prod',
            'tst': 'test'
        }

        if len(workspace_info) >= 4:
            region = workspace_info[0:2].upper()
            short_env = workspace_info[2:].lower()
            environment = env_mapping.get(short_env, short_env)
            return (region, environment)
        else:
            raise ValueError("Invalid Databricks URL format")
    except Exception as e:
        raise Exception(f"An error occurred: {str(e)}")


# COMMAND ----------

try:
    reg, env = extract_databricks_info()

except Exception as e:
    raise e