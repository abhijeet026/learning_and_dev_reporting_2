# Databricks notebook source
import io
import re
import json
import boto3
import base64
import requests
import pandas as pd
from datetime import datetime, timezone
from botocore.exceptions import ClientError

# COMMAND ----------

# Transfer parameters
source_s3_bucket = ''
source_s3_path = ''
target_sp_folder = ''
aws_region = 'us-east-1'
secret_name = 'arn:aws:secretsmanager:us-east-1:263789222982:secret:LearningAnalyticsSP-CORP-4b9XaY'
catalog_name = 'usprd_corp'
schema = 'corp_us_mart'
table_name = 'txn_mrt_corp_dd_learning_consolidated_data_vw_glbl'

# COMMAND ----------

#Default Dictionary To Be Returned To The CDP Wrapper Notebook
return_dict = {
              "source_layer": "",
              "target_layer": "",
              "source_object_location":"",
              "source_object_name":"",
              "target_object_location":"",
              "target_object_name":"",
              "source_count":0,
              "target_count":0,
              "error_msg":"No Error",
              "message":""
            }

message = ''

# COMMAND ----------

# Function to escape single quotes in a text
def escape_single_quotes(text):
    # Escape single quotes by doubling them
    return re.sub("'", "''", text)

# Function to handle double quotes in a text
def remove_double_quotes(text):
    # Optionally remove double quotes or replace them with a desired character
    return re.sub('"', '', text)  # This will remove double quotes

def step_control_log(log: str) -> None:
    """
    Logs a message with a timestamp and appends it to a global message variable.
    
    Parameters:
    log (str): The log message to be recorded.
    
    Returns:
    None
    """
    global message
    
    # Escape single quotes in the log message
    escaped_log = escape_single_quotes(log)
    # Handle double quotes in the log message
    processed_log = remove_double_quotes(escaped_log)
    # Get the current time with timezone information
    tstamp = datetime.now(timezone.utc).isoformat(sep=" ", timespec='milliseconds')
    # Format the log message
    output_log = f"{tstamp} - {processed_log}"
    # Print the formatted log message to the console
    print(output_log)
    # Append the formatted log message to the global `message` variable
    message += output_log + '\n'

def get_credentials(p_secret_name, p_region_name):
  secret_name = p_secret_name
  region_name = p_region_name

  session = boto3.session.Session()
  client = session.client(
      service_name='secretsmanager',
      region_name=region_name)
  try:
      get_secret_value_response = client.get_secret_value(
          SecretId=secret_name
      )

  except ClientError as e:
      if e.response['Error']['Code'] == 'DecryptionFailureException':
          raise e
      elif e.response['Error']['Code'] == 'InternalServiceErrorException':
          raise e
      elif e.response['Error']['Code'] == 'InvalidParameterException':
          raise e
      elif e.response['Error']['Code'] == 'InvalidRequestException':
          raise e
      elif e.response['Error']['Code'] == 'ResourceNotFoundException':
          raise e
      else:
          raise e
  else:
      if 'SecretString' in get_secret_value_response:
          secret = get_secret_value_response['SecretString']
      else:
          secret = base64.b64decode(get_secret_value_response['SecretBinary'])
          
  credentials = json.loads(secret)
  return credentials

# COMMAND ----------

# DBTITLE 1,AWS Fuctions
def generate_excel_file():
    try:
        sql = f"""
        SELECT * FROM {catalog_name}.{schema}.{table_name}
        """
        file_df = spark.sql(sql)
    except:
        sql = f"""
        SELECT * FROM {schema}.{table_name}
        """
        file_df = spark.sql(sql)
    return file_df

# COMMAND ----------

# DBTITLE 1,Graph API
def authenticate(secrets_dict: dict) -> str:
    auth_url = f'https://login.microsoftonline.com/{secrets_dict["tenant_id"]}/oauth2/v2.0/token'
    data = {
        'grant_type': 'client_credentials',
        'client_id': secrets_dict['client_id'],
        'client_secret': secrets_dict['client_secret'],
        'scope': 'https://graph.microsoft.com/.default'
    }

    try: 
        response = requests.post(auth_url, data=data)
        token = response.json()['access_token']
        return token
    except Exception as e:
        raise Exception(f"Failed to authenticate to SharePoint location with error: {e}")

def upload_file(token: str, secrets_dict: dict, input_data_df: pd.DataFrame, target_file_name: str) -> bool:
    """
    Write a file to a SharePoint library from Spark DataFrame
    """
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/octet-stream'
        }
    
    URL = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives/{secrets_dict["drive_id"]}/items/root:/{target_sp_folder}/{target_file_name}:/content'

    try:
        buffer = io.BytesIO()
        with pd.ExcelWriter(buffer, engine = 'openpyxl') as writer:
            input_data_df.to_excel(writer, index = False)
        buffer.seek(0)
        
        response = requests.put(URL, headers = headers, data = buffer)
        response.raise_for_status()
        return True
    except requests.exceptions.HTTPError as e:
        raise e

# COMMAND ----------

try:
  step_control_log("Starting file transfer custom notebook: S3 to SharePoint")
  # 1. Get source file 
  
  
  # 2. Write DF as Excel file to SharePoint target location
  # 2.1 Connect to SharePoint target location
  secrets_dict = get_credentials(secret_name, aws_region)
  source_file_df = generate_excel_file()
  print(source_file_df)
  token = authenticate(secrets_dict)
  step_control_log("Successfully connected to SharePoint location")
  # 2.2 Write Excel file to target location
  pandas_df = source_file_df.toPandas()
  print(pandas_df)
  upload_file(token, secrets_dict, pandas_df, "test_file.xlsx")
  step_control_log("Uploaded file to SharePoint location")
  
  
except Exception as e:
  raise Exception(e)
  # return_dict.update({"error_msg":str(e)})
# finally:
  # return_dict.update({"message":message})
  # dbutils.notebook.exit(json.dumps(return_dict))