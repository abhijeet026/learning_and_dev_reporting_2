# Databricks notebook source
# ####################################################Module Information################################################
#  Module Name         :  CDP Framework Setup
#  Purpose             :  This module defines GLOBAL variables for CDP Framework
#  Input Parameters    :
#  Output Value        :
#  Pre-requisites      :
#  Last changed on     :   16 April 2025
#  Last changed by     :   marian.ragan@takeda.com
#  Reason for change   :   EDSD-36990 Refactor sending SNS topics logic to utilize MWAA Service Credentials [Ad-Hoc - short notice CR]
# ######################################################################################################################

# COMMAND ----------

# MAGIC %run ./Get_Env

# COMMAND ----------

#initializing env variables
param_dict = {
    'dev': {
        'US': {'secret': 'arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1'
              }
    },
    'test': {
        'US': {'secret': 'arn:aws:secretsmanager:us-east-1:881018545998:secret:tst-tidal-svcacc-i4HElA'
              }
    },
    'prod': {
        'US': {'secret': 'arn:aws:secretsmanager:us-east-1:432372222409:secret:prod-tidal-svcacc-OPs2V1'
              }
    }
}

# COMMAND ----------

#Enabling JSON AllowEmptyString
spark.conf.set("spark.sql.legacy.json.allowEmptyString.enabled", True)