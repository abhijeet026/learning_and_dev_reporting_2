# Databricks notebook source
# ####################################################Module Information################################################
#  Module Name         :  Common Utilities
#  Purpose             :  This module holds commonly used functions and classes which can be used across the CDP project.
#  Input Parameters    :
#  Output Value        :
#  Pre-requisites      :
#  Last changed on     :   16 April 2025
#  Last changed by     :   marian.ragan@takeda.com
#  Reason for change   :   EDSD-36990 Refactor sending SNS topics logic to utilize MWAA Service Credentials [Ad-Hoc - short notice CR]
# ######################################################################################################################

# COMMAND ----------

# DBTITLE 1,Importing Required Libraries
import os
import re
import json
import boto3
import base64
import requests
import pytz
import pandas as pd
import base64 as b64
from time import sleep
from bs4 import BeautifulSoup
from pyspark.sql.types import *
from pyspark.sql.functions import *
from datetime import datetime, timezone
from dateutil.parser import parse
from botocore.exceptions import ClientError
from urllib.parse import urlencode
from typing import Callable, Optional

# COMMAND ----------

# DBTITLE 1,Function to fix a JSON
def fix_json(jsonStr):
    # Remove all empty spaces to make things easier bellow
    jsonStr = jsonStr.replace('" :','":').replace(': "',':"').replace('"\n','"').replace('" ,','",').replace(', "',',"')
    # First remove the " from where it is supposed to be.
    jsonStr = re.sub(r'\\"', '"', jsonStr)
    jsonStr = re.sub(r'{"', '{`', jsonStr)
    jsonStr = re.sub(r'"}', '`}', jsonStr)
    jsonStr = re.sub(r'":"', '`:`', jsonStr)
    jsonStr = re.sub(r'":\[', '`:[', jsonStr)
    jsonStr = re.sub(r'":\{', '`:{', jsonStr)
    jsonStr = re.sub(r'":([0-9]+)', '`:\\1', jsonStr)
    jsonStr = re.sub(r'":([null|true|false])', '`:\\1', jsonStr)
    jsonStr = re.sub(r'","', '`,`', jsonStr)
    jsonStr = re.sub(r'",\[', '`,[', jsonStr)
    jsonStr = re.sub(r'",\{', '`,{', jsonStr)
    jsonStr = re.sub(r',"', ',`', jsonStr)
    jsonStr = re.sub(r'\["', '[`', jsonStr)
    jsonStr = re.sub(r'"\]', '`]', jsonStr)
    jsonStr = re.sub(r',', '', jsonStr)
    # Backslash all double quotes (")
    jsonStr = re.sub(r'"','\\"', jsonStr)
    # Put back all the " where it is supposed to be.
    jsonStr = re.sub(r'\`','\"', jsonStr)
    return jsonStr
    
def clean_string(input_str):
    return input_str.replace("\n","").replace("\t","").replace("\\","").replace("'","").replace("\"","")

# COMMAND ----------

# Function to escape single quotes in a text
def escape_single_quotes(text):
    # Escape single quotes by doubling them
    return re.sub("'", "''", text)

# Function to handle double quotes in a text
def remove_double_quotes(text):
    # Optionally remove double quotes or replace them with a desired character
    return re.sub('"', '', text)  # This will remove double quotes

# Global variable to hold the log messages
message = ''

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


def read_base_parameters(required_parameters: dict) -> dict:
    """
    Reads the base parameters provided by the user and updates the required parameters dictionary.
    
    Parameters:
    required_parameters (dict): A dictionary of required parameters and their default values.
    
    Returns:
    dict: A dictionary of updated required parameters.
    """
    # Read all base parameters provided by the user
    base_parameters = dbutils.widgets.getAll()
    # Dictionary comprehension to update the required parameters dictionary with values from the provided base parameters
    required_parameters = {key: base_parameters[key] if key in base_parameters else required_parameters[key] for key in required_parameters.keys()}
    
    return required_parameters

# COMMAND ----------

# DBTITLE 1,Function to convert Pandas Dataframe to Spark Dataframe
#used for reading Excel Files
def equivalent_type(f):
    if f == 'datetime64[ns]': return TimestampType()
    elif f == 'int64': return LongType()
    elif f == 'int32': return IntegerType()
    elif f == 'float64': return DoubleType()
    elif f == 'float32': return FloatType()
    else: return StringType()

def define_structure(string, format_type):
    try: typo = equivalent_type(format_type)
    except: typo = StringType()
    return StructField(str(string), typo)

# Given pandas dataframe, it will return a spark's dataframe.
def pandas_to_spark(pandas_df):
    columns = list(pandas_df.columns)
    types = list(pandas_df.dtypes)
    struct_list = []
    for column, dt in zip(columns, types):
      if dt == 'object':
          pandas_df[column] = pandas_df[column].astype('str')
      struct_list.append(define_structure(column, dt))
    p_schema = StructType(struct_list)
    return spark.createDataFrame(pandas_df, p_schema)

# COMMAND ----------

# DBTITLE 1,Function to fetch AWS Secrets
#get credentials from secret manager
def get_credentials(p_secret_name,p_region_name):
  secret_name = p_secret_name
  region_name = p_region_name

  # Create a Secrets Manager client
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
          # Secrets Manager can't decrypt the protected secret text using the provided KMS key.
          # Deal with the exception here, and/or rethrow at your discretion.
          raise e
      elif e.response['Error']['Code'] == 'InternalServiceErrorException':
          # An error occurred on the server side.
          # Deal with the exception here, and/or rethrow at your discretion.
          raise e
      elif e.response['Error']['Code'] == 'InvalidParameterException':
          # You provided an invalid value for a parameter.
          # Deal with the exception here, and/or rethrow at your discretion.
          raise e
      elif e.response['Error']['Code'] == 'InvalidRequestException':
          # You provided a parameter value that is not valid for the current state of the resource.
          # Deal with the exception here, and/or rethrow at your discretion.
          raise e
      elif e.response['Error']['Code'] == 'ResourceNotFoundException':
          # We can't find the resource that you asked for.
          # Deal with the exception here, and/or rethrow at your discretion.
          raise e
      else:
          raise e
  else:
      # Decrypts secret using the associated KMS CMK.
      # Depending on whether the secret is a string or binary, one of these fields will be populated.
      if 'SecretString' in get_secret_value_response:
          secret = get_secret_value_response['SecretString']
      else:
          secret = base64.b64decode(get_secret_value_response['SecretBinary'])
  credentials = json.loads(secret)
  # application code .
  return credentials

# COMMAND ----------

# DBTITLE 1,Functions to send SNS Notifications

def default_sns_client_factory():
    """
    Creates and returns a default Amazon SNS (Simple Notification Service) client.

    This function uses the boto3 library to create an SNS client with the specified
    AWS region. The `region` variable must be defined and accessible in the scope
    where this function is used.

    Returns:
        boto3.client: A boto3 SNS client instance configured for the specified region.

    Raises:
        NameError: If the `region` variable is not defined.
    """
    try:
        return boto3.client('sns', region_name = region)
    except NameError as e:
        raise NameError("The 'region' variable is not defined.") from e
  

def mwaa_sns_client_factory(mwaa_service_credential: str):
    """
    Creates and returns an Amazon SNS client using the provided MWAA service credential.
    This credential is accessible by all Databricks sclusters provisioned by 1Data platform.

    Parameters:
        mwaa_service_credential (str): The name of the MWAA service credential to retrieve.

    Returns:
        botocore.client.SNS: An Amazon SNS client configured with the specified credentials.

    Raises:
        Any exceptions raised by `dbutils.credentials.getServiceCredentialsProvider` or
        `boto3.Session` during the creation of the client.
    """
    try:
        _mwaa_service_credential_value = dbutils.credentials.getServiceCredentialsProvider(
            mwaa_service_credential
        )
        _session = boto3.Session(botocore_session=_mwaa_service_credential_value)
        return _session.client('sns', region_name=region)
    except Exception as e:
        raise e


def send_sns(sns_topic_arn: str, 
             sns_subject: str, 
             sns_message: str, 
             sns_client: Callable[[], boto3.client],
            ) -> Optional[str]:
    """
    Sends a notification email to an AWS SNS topic. Using dependency injection pattern to allow
    different implementations of the SNS client.

    Parameters:
        sns_topic_arn (str): The ARN (Amazon Resource Name) of the SNS topic to which the message will be sent.
        sns_subject (str): The subject of the notification email. It will be truncated to 100 characters if longer.
        sns_message (str): The body of the notification email.
        sns_client (Callable[[], boto3.client]): A callable that returns a boto3 SNS client instance.
    Returns:
        Optional[str]: The response from the SNS publish action if successful, or None if an exception occurs.
    Raises:
        ClientError: If an AWS client error occurs during the publish action.
        Exception: For any other exceptions that may occur.
    """
    try:
        print("Sending Notification Email to SNS Topic: ", sns_topic_arn)

        # Dependency injection of a client for the SNS service
        _client = sns_client()

        _response = _client.publish(
            TopicArn = sns_topic_arn,
            Message = sns_message,
            Subject = sns_subject[:100],
            )
        print("Email Notification Response: ", _response)
        return _response
    except ClientError as e:
        print(e)    # For some reason ClientError is not being raised, need to chck why before we start raising it
        # raise e
    except Exception as ex:
        print(ex)   # For some reason Exception is not being raised, need to chck why before we start raising it
        # raise ex

# COMMAND ----------

# DBTITLE 1,Function To Make Connections With Database Systems
#Method To Make Connections With Database Systems
def connect_db(database_engine, jdbc_url, sql_query, username, password):
    db_engine_dict = {
                      "sqlserver":"com.microsoft.sqlserver.jdbc.SQLServerDriver",
                      "oracle":"oracle.jdbc.OracleDriver",
                      "postgresql":"org.postgresql.Driver",
                      "mysql":"com.mysql.cj.jdbc.Driver"
                     }
    if database_engine.lower() in db_engine_dict.keys():
        driver = db_engine_dict[database_engine.lower()]
    else:
        raise ValueError(f"Incorrect DB Engine Given: '{database_engine}'. Please Provide The Supported DB Engine Name. Supported DB Engines:{str(list(db_engine_dict.keys()))}")
    df = (spark.read
        .format("jdbc")
        .option("driver", driver)
        .option("url", jdbc_url)
        .option("query", sql_query)
        .option("user", username)
        .option("password", password)
        .load())
    return df

# COMMAND ----------

# DBTITLE 1,MWAA (Managed Workflows for Apache Airflow) common functions
def assume_aws_role(arn: str, session_name: str, mwaa_service_credential: str) -> dict:
    """
    Assumes an AWS IAM role and returns temporary security credentials.

    Parameters:
    arn (str): The Amazon Resource Name (ARN) of the role to assume.
    session_name (str): An identifier for the assumed role session.
    mwaa_service_credential (str): The service credential for accessing MWAA.

    Returns:
    dict: Temporary security credentials:
        - AccessKeyId
        - SecretAccessKey
        - SessionToken
    """
    try:
        _mwaa_service_credential_value = dbutils.credentials.getServiceCredentialsProvider(
            mwaa_service_credential
            )
        
        # Create a session using the MWAA service credentials
        _session = boto3.Session(botocore_session=_mwaa_service_credential_value)

        # Create a client for the STS service
        client = _session.client('sts')

        # Assume the role
        assumed_role = client.assume_role(RoleArn=arn, RoleSessionName=session_name)
        return assumed_role['Credentials']  
    except Exception as e:
        raise e
    

def generate_airflow_cli_token(
        credentials: dict,
        region: str,
        mwaa_env_name: str,
        mwaa_service_credential: str
    ) -> tuple:
    """
    Generates an Airflow CLI token for accessing the MWAA environment CLI.

    Parameters:
    credentials (dict): AWS credentials containing:
        - AccessKeyId, 
        - SecretAccessKey
        - SessionToken.
    region (str): The AWS region where the MWAA environment is located.
    mwaa_env_name (str): The name of the MWAA environment.
    mwaa_service_credential (str): The service credential for accessing MWAA.

    Returns:
    tuple: A tuple containing the WebServerHostname and the CliToken.
    """
    try:
        # Get the MWAA service credentials
        _mwaa_service_credential_value = dbutils.credentials.getServiceCredentialsProvider(
            mwaa_service_credential
            )
        
        # Create a session using the MWAA service credentials
        _session = boto3.Session(botocore_session=_mwaa_service_credential_value)

        # Create a client for the MWAA service
        client = _session.client(
            'mwaa',
            region_name=region,
            aws_access_key_id=credentials['AccessKeyId'],
            aws_secret_access_key=credentials['SecretAccessKey'],
            aws_session_token=credentials['SessionToken']
        )

        response = client.create_cli_token(Name=mwaa_env_name)
        return (response['WebServerHostname'], response['CliToken'])
    except Exception as e:
        raise e
    

def generate_airflow_webserver_token(
        credentials: dict,
        region: str,
        mwaa_env_name: str,
        mwaa_service_credential: str
    ) -> tuple:
    """
    Generates an Airflow WebServer token for accessing the Airflow REST API.

    Parameters:
    credentials (dict): AWS credentials containing:
        - AccessKeyId, 
        - SecretAccessKey
        - SessionToken.
    region (str): The AWS region where the MWAA environment is located.
    mwaa_env_name (str): The name of the MWAA environment.
    mwaa_service_credential (str): The service credential for accessing MWAA.

    Returns:
    tuple: A tuple containing the WebServerHostname and the WebToken.
    """
    try:
        # Get the MWAA service credentials
        _mwaa_service_credential_value = dbutils.credentials.getServiceCredentialsProvider(
            mwaa_service_credential
            )
        
        # Create a session using the MWAA service credentials
        _session = boto3.Session(botocore_session=_mwaa_service_credential_value)

        # Create a client for the MWAA service
        client = _session.client(
            'mwaa',
            region_name=region,
            aws_access_key_id=credentials['AccessKeyId'],
            aws_secret_access_key=credentials['SecretAccessKey'],
            aws_session_token=credentials['SessionToken']
        )

        response = client.create_web_login_token(Name=mwaa_env_name)
        return (response['WebServerHostname'], response['WebToken'])
    except Exception as e:
        raise e


def get_session_info(hostname: str, token: str) -> tuple:
    """
    Logs into the Airflow Webserver and retrieves session information.

    Parameters:
        hostname (str): The hostname of the Airflow Webserver.
        token (str): The authentication token for logging in.

    Returns:
        tuple: A tuple containing the hostname and the session cookie.
    """
    try:
        login_url = f"https://{hostname}/aws_mwaa/login"
        login_payload = {"token": token}

        response = requests.post(
            login_url,
            data=login_payload,
            timeout=10
        )

        if response.status_code == 200:
            return (hostname, response.cookies["session"])
        else:
            raise Exception("Failed to login to the Airflow Webserver")
    except Exception as e:
        raise e


def run_airflow_cli_command(
        hostname: str,
        token: str,
        command: str
    ) -> requests.Response:
    """
    Executes an Airflow CLI command on an MWAA environment.

    Parameters:
        - hostname (str): The hostname of the MWAA environment.
        - token (str): The authentication token for accessing the MWAA environment.
        - command (str): The Airflow CLI command to be executed.

    Returns:
        requests.Response: The response object from the HTTP POST request.
    """
    try:
        url = f'https://{hostname}/aws_mwaa/cli'

        headers = {
            'Authorization': f'Bearer {token}',
            'Content-Type': 'text/plain'
        }

        return requests.post(url, headers=headers, data=command)
    except Exception as e:
        raise e


def decode_airflow_cli_response(response: dict) -> dict:
    """
    Decodes a dictionary of base64-encoded strings.

    Parameters:
        response (dict): A dictionary response from Airflow CLI.

    Returns:
        dict: A dictionary with the values decoded from base64 to UTF-8 strings.
    """
    try:
        return {key: base64.b64decode(value).decode('utf8') for key, value in response.items()}
    except Exception as e:
        raise e
    

def run_airflow_api_call(
        hostname: str,
        token: str,
        http_method: str,
        endpoint: str
    ) -> requests.Response:
    """
    Executes an API call to the Airflow Webserver.

    Parameters:
        hostname (str): The hostname of the Airflow Webserver.
        token (str): The authentication token for logging in.
        http_method (str): The HTTP method to use for the request (e.g., 'GET', 'POST').
        endpoint (str): The API endpoint to call.

    Returns:
        requests.Response: The response object from the HTTP request.
    """
    try:
        session_cookie = get_session_info(hostname, token)

        if not session_cookie:
            raise Exception("Failed to get session cookie")

        url = f"https://{hostname}{endpoint}"
        headers = {
            'Content-type': 'application/json',
            'Accept': 'application/json'
        }
        cookies = {"session": session_cookie[1]}
        json_body = {"conf": {}}

        return requests.request(http_method, url, headers=headers, cookies=cookies, json=json_body)
    except Exception as e:
        raise e


def loop_run_airflow_api_calls(
        hostname: str,
        token: str,
        http_method: str,
        endpoint: str,
        session: str
    ) -> requests.Response:
    """
    Makes an HTTP call to an Airflow REST API.

    This function constructs a URL for the specified endpoint of an Airflow instance and makes an HTTP request
    using the provided method. It handles authentication via a session cookie and returns the response.

    Parameters:
        hostname (str): The hostname of the Airflow instance.
        token (str): The authentication token for the Airflow instance.
        http_method (str): The HTTP method to use for the request (e.g., 'GET', 'POST').
        endpoint (str): The API endpoint to call.
        session (str): The session cookie for authentication.

    Returns:
        requests.Response: The response from the API call.

    Raises:
        Exception: If the HTTP request fails or returns an error response.
    """
    url = f"https://{hostname}{endpoint}"
    headers = {
        'Content-type': 'application/json',
        'Accept': 'application/json'
    }
    cookies = {"session": session}
    json_body = {"conf": {}}
    
    try:
        response = requests.request(http_method, url, headers=headers, cookies=cookies, json=json_body)
        response.raise_for_status()  # Raise an error for bad responses
        return response
    except requests.exceptions.RequestException as e:
        raise Exception(f"HTTP request failed: {e}")

# COMMAND ----------

# DBTITLE 1,Check the last DAG run details of CDP pipeline (batch) in Airflow API
def get_last_airflow_dag_run_details(dag_id: str, 
                             mwaa_region: str, 
                             mwaa_env_name: str,
                             mwaa_iam_role: str,
                             mwaa_service_credential: str
                             ) -> Optional[tuple]:
    """
    Retrieves the details of the last DAG run for a given DAG ID from Airflow.

    Parameters:
        - dag_id (str): The ID of the DAG to retrieve the last run details for.
        - region (Optional[str]): The AWS region where the MWAA environment is located.
        - mwaa_env_name (Optional[str]): The name of the MWAA environment.
        - mwaa_iam_role (Optional[str]): The IAM role to assume for accessing MWAA.

    Returns:
        Optional[tuple]: A tuple containing the last DAG run ID, state, start and end timestamp.
                         Returns None if no DAG runs are found.
    """
    try:
        step_control_log('Retrieving last Airflow DAG run details from Airflow...')
        aws_credentials = assume_aws_role(mwaa_iam_role, 'AssumeRoleSession1', MWAA_SERVICE)

        # MWAA API call:
        api_hostname, api_token = generate_airflow_webserver_token(aws_credentials, mwaa_region, mwaa_env_name, mwaa_service_credential)
        response = run_airflow_api_call(api_hostname, api_token, 'GET', f'/api/v1/dags/{dag_id}/dagRuns')
        dags_runs_response = response.json()

        """ MWAA CLI call (example):
        cli_hostname, cli_token = generate_airflow_cli_token(aws_credentials, region, mwaa_env_name)
        command = f'dags list-runs -d {dag_id} -o json --state running'
        response = run_airflow_cli_command(cli_hostname, cli_token, command)
        """

        step_control_log(f'Airflow API response: {response.status_code}')
        if response.status_code == 200 and dags_runs_response["total_entries"] > 0:
            # MWAA API response logic:
            # Extract last Airflow DAG run instance
            last_dag_run = sorted(dags_runs_response['dag_runs'], key = lambda x: parse(x['start_date']), reverse=True)
            last_dag_run_id = last_dag_run[0]['dag_run_id']
            last_dag_state = last_dag_run[0]['state']
            last_dag_start_timestamp = last_dag_run[0]['start_date']
            last_dag_end_timestamp = last_dag_run[0]['end_date']
            step_control_log(f"dag_run_id: {last_dag_run_id}\n\t\t\t\tdag_state: {last_dag_state}\n\t\t\t\tstart_timestamp: {last_dag_start_timestamp}\n\t\t\t\tend_timestamp: {last_dag_end_timestamp}")
            # Convert values to correct the timestamp format
            if last_dag_start_timestamp is not None:
                last_dag_start_timestamp = datetime.strptime(last_dag_start_timestamp, '%Y-%m-%dT%H:%M:%S.%f%z').strftime('%Y-%m-%d %H:%M:%S.%f')
            if last_dag_end_timestamp is not None:
                last_dag_end_timestamp = datetime.strptime(last_dag_end_timestamp, '%Y-%m-%dT%H:%M:%S.%f%z').strftime('%Y-%m-%d %H:%M:%S.%f')

            """ MWAA CLI response logic (example):
            decoded_response = {key: bs64.b64decode(value).decode('utf8') for key, value in response.json().items()}
            decoded_response_json = json.dumps(decoded_response)
            print(decoded_response_json)
            if decoded_response['stdout'] == '' or decoded_response['stdout'] == '[]':
                raise Exception(f'Airflow error: {decoded_response["stderr"]}')
            if decoded_response_json['stdout'] == '' or decoded_response_json['stdout'] == '[]':
                raise Exception(f'Airflow error: {decoded_response_json["stderr"]}')
            else:
                # dag_runs_hist = decoded_response['stdout']
                dag_runs_hist = decoded_response_json['stdout']
                dag_runs_hist = json.loads(dag_runs_hist)
                dag_runs_sorted = sorted(dag_runs_hist, key=lambda x: x['start_date'], reverse=True)
                latest_dag_run = dag_runs_sorted[0]
            """
            return (last_dag_run_id, last_dag_state, last_dag_start_timestamp, last_dag_end_timestamp)
        elif response.status_code == 200 and dags_runs_response["total_entries"] == 0:
            raise Exception(f'No DAG runs found for DAG ID: {dag_id} - make sure the DAG exists for CDP Batch ID and try again.')
        elif response.status_code == 404:
            raise Exception(f'Airflow response: {response.text}')
    except Exception as e:
        raise e


def get_last_airflow_task_run_details(dag_id: str,
                                      last_dag_instance_id: str,
                                      task_id: str, 
                                      mwaa_region: str, 
                                      mwaa_env_name: str,
                                      mwaa_iam_role: str,
                                      mwaa_service_credential: str
                                    ) -> Optional[tuple]:
    try:
        step_control_log('Retrieving last Airflow task run details from Airflow...')
        aws_credentials = assume_aws_role(mwaa_iam_role, 'AssumeRoleSession1', MWAA_SERVICE)

        # MWAA API call:
        api_hostname, api_token = generate_airflow_webserver_token(aws_credentials, mwaa_region, mwaa_env_name, mwaa_service_credential)
        response = run_airflow_api_call(api_hostname, 
                                        api_token, 
                                        'GET', 
                                        f'/api/v1/dags/{dag_id}/dagRuns/{last_dag_instance_id}/taskInstances/{task_id}'
                                        )
        task_instances_response = response.json()

        step_control_log(f'Airflow API response: {response.status_code}')
        if response.status_code == 200 and task_instances_response:
            # MWAA API response logic:
            # Extract last Airflow task run instance
            last_task_run_id = task_instances_response['dag_run_id']    # There is no Task run ID, only DAG run ID in Airflow
            last_task_state = task_instances_response['state']
            last_task_start_timestamp = task_instances_response['start_date']
            last_task_end_timestamp = task_instances_response['end_date']
            step_control_log(f"task_state: {last_task_state}\n\t\t\t\tstart_timestamp: {last_task_start_timestamp}\n\t\t\t\tend_timestamp: {last_task_end_timestamp}")
            # Convert values to correct the timestamp format
            if last_task_start_timestamp is not None:
                last_task_start_timestamp = datetime.strptime(last_task_start_timestamp, '%Y-%m-%dT%H:%M:%S.%f%z').strftime('%Y-%m-%d %H:%M:%S.%f')
            if last_task_end_timestamp is not None:
                last_task_end_timestamp = datetime.strptime(last_task_end_timestamp, '%Y-%m-%dT%H:%M:%S.%f%z').strftime('%Y-%m-%d %H:%M:%S.%f')

            return (last_task_run_id, last_task_state, last_task_start_timestamp, last_task_end_timestamp)
        elif response.status_code == 200 and task_instances_response:
            raise Exception(f'No Airflow task runs found for Task ID: {task_id} - make sure the Airflow task exists for CDP Job ID and try again.')
        elif response.status_code == 404:
            raise Exception(f'Airflow response: {response.text}')
    except Exception as e:
        raise e

# COMMAND ----------

# DBTITLE 1,Tidal Enterprise Scheduler common functions
INACTIVE_TIDAL_STATUSES = [
    'CANCELLED',
    'CANCEL PENDING',
    'CANCELLED NORMALLY',
    'SKIPPED',
    'ERROR OCCURRED',
    'TIMED OUT',
    'TIMED OUT FOR DAY',
    'AGENT UNAVAILABLE',
    'AGENT DISABLED',
    'ORPHANED',
    'STOPPED',
    'ABORTED'
]

ACTIVE_TIDAL_STATUSES = [
    'ACTIVE',
    'WAITING ON CHILDREN',
    'WAITING ON RESOURCES'
]

def convert_xml_payload_to_urlencoded_format(xml_payload: str) -> str:
    """
    Converts an XML payload to URL-encoded format.

    Parameter:
        xml_payload (str): The XML payload to be converted.

    Returns:
        str: The URL-encoded representation of the XML payload.
    """
    try:
        return urlencode({'data': xml_payload})
    except Exception as e:
        raise e
    

def run_tidal_api_call(
        http_method: str,
        url: str,
        secret_arn: str,
        region: str,
        payload: str
    ) -> requests.Response:
    """
    Executes an HTTP request to the Tidal Enterprise Scheduler API with the provided parameters.

    Parameters:
        http_method (str): The HTTP method to use for the request (e.g., 'GET', 'POST').
        url (str): The URL endpoint for the Tidal API.
        secret_arn (str): The Amazon Resource Name (ARN) of the secret containing Tidal credentials.
        region (str): The AWS region where the secret is stored.
        payload (str): The payload to send with the request. Usualy present in the module 
        which is calling this function.

    Returns:
        requests.Response: The response object from the HTTP request.

    Raises:
        Exception: If there is an error during the request execution.
    """
    try:
        credentials = get_credentials(secret_arn, region)
        # Encode credentials into bytes
        credentials_bytes = credentials['tidal_credentials'].encode('ascii')
        # Encode into Base64
        base64_bytes = b64.b64encode(credentials_bytes)
        # Convert bytes to string
        base64_credentials = base64_bytes.decode('ascii')

        headers = {
            "Authorization": f"Basic {base64_credentials}",
            "Content-Type": "application/x-www-form-urlencoded"
            # "Content-Type": "application/xml"
        }

        return requests.request(http_method, url, headers=headers, data=payload, verify=False)
    except Exception as e:
        raise e

# COMMAND ----------

# DBTITLE 1,Check the last Tidal Job run details of CDP pipeline (batch) in Tidal API
def get_last_tidal_job_run_details(tidal_job_id: str, cdp_job_name: str) -> Optional[tuple]:
    """
    Retrieves the details of the last Tidal job run for a given CDP batch/job ID from the Tidal.

    Parameters:
        tidal_job_id (str): The CDP batch/job ID for which to retrieve the last Tidal job run details.
        cdp_job_name (str): The name of the CDP job configured in CDP metadata tables.

    Returns:
        Optional[tuple]: A tuple containing the Tidal job run ID, job state, start and end timestamp if the job is active.
                         Returns None if no active job run is found.
    """
    try:
        step_control_log('Retrieving last Tidal job run details from Tidal Enterprise Scheduler...') 
        tidal_secret_arn = Tidal_Secret_Name
        tidal_region = Tidal_Region

        payload = f"""<?xml version="1.0" encoding="UTF-8" ?>
        <entry xmlns="http://purl.org/atom/ns#">
            <tes:OSJobRun.getList xmlns:tes="http://www.tidalsoftware.com/client/tesservlet">
                <selectColumns></selectColumns>
                <queryCondition>jobid={tidal_job_id}</queryCondition>
                <orderBy><![CDATA[actualstarttime]]></orderBy>
                <firstRow></firstRow>
                <numRows></numRows>
                <changedOnly></changedOnly>
                <expandAll></expandAll>
                <nodeList></nodeList>
                <queryDate></queryDate>
            </tes:OSJobRun.getList>
        </entry>
        """

        urlencoded_payload = convert_xml_payload_to_urlencoded_format(payload)
        tidal_job_run_id = None
        time_limit_seconds = 600  # 10 minutes
        time_reached = 0

        while time_reached < time_limit_seconds:
            # Increase counter to track the time spent on Tidal API calls
            time_reached += 30
            # Tidal API call
            response = run_tidal_api_call("POST", tidal_url, tidal_secret_arn, tidal_region, urlencoded_payload)
            step_control_log(f'Tidal API response: {response.status_code}. Time recorded: {time_reached} seconds')
            # Handle Tidal API responses:
            if response.status_code == 200:
                # Parse Tidal API XML response XML data to get last Tidal job run instance.
                soup = BeautifulSoup(response.content, 'xml')
                entries = soup.find_all('entry')
                count_of_returned_tidal_job_run_instances = len(entries)
                step_control_log(f"Tidal API returned {count_of_returned_tidal_job_run_instances} Tidal job run instances for CDP Batch {tidal_job_id}")
                if count_of_returned_tidal_job_run_instances == 0:
                    # Just a safety net in case Tidal API respond with 200 status code but without data.
                    raise Exception(f'No Tidal job run instances found for CDP ID {tidal_job_id}!')
                # Get current timestamp in EST timezone to be used in case Tidal API returns None values
                est_timestamp = datetime.now(pytz.timezone('US/Eastern'))
                current_timestamp = est_timestamp.strftime('%Y-%m-%dT%H:%M:%S%z')
                # Extract last Tidal job run instance
                # Tidal API output is already sorted in ascending order! No need to sort it on our side.
                entry = entries[-1] 
                tidal_job_run_id = entry.find("tes:id").text
                tidal_job_state = entry.find("tes:statusname").text if entry.find("tes:statusname") != None else "Active"
                tidal_job_name = entry.find("tes:jobname").text if entry.find("tes:jobname") != None else None
                tidal_job_start_timestamp = entry.find("tes:actualstarttime").text if entry.find("tes:actualstarttime") != None else current_timestamp
                # Convert values to correct the timestamp format
                tidal_job_start_timestamp = datetime.strptime(tidal_job_start_timestamp, '%Y-%m-%dT%H:%M:%S%z')
                step_control_log(f"tidal_job_run_id: {tidal_job_run_id}\n\t\t\t\ttidal_job_state: {tidal_job_state}\n\t\t\t\ttidal_job_name: {tidal_job_name}\n\t\t\t\tstart_timestamp: {tidal_job_start_timestamp}")
                if tidal_job_name != None and tidal_job_name != cdp_job_name:
                    step_control_log(f"WARNING: Tidal job name: {tidal_job_name} does not match job name configured in CDP metadata tables: {cdp_job_name}. Please validate your configuration.")
                if tidal_job_state.upper() in INACTIVE_TIDAL_STATUSES:
                    step_control_log(f"Tidal job run ID: {tidal_job_run_id} currently in state: {tidal_job_state}...")
                    tidal_job_run_id = None # Ensure tidal_job_run_id remains None if the Tidal Job state is not ACTIVE
                    break
                elif tidal_job_state.upper() in ACTIVE_TIDAL_STATUSES:
                    return (
                        tidal_job_run_id, 
                        tidal_job_state, 
                        tidal_job_start_timestamp
                    )
                    break
                else:
                    step_control_log(f"Tidal job run ID: {tidal_job_run_id} currently in state: {tidal_job_state}...")
                    tidal_job_run_id = None # Ensure tidal_job_run_id remains None if the Tidal Job state is not ACTIVE
            if response.status_code >= 400:
                try:
                    response.raise_for_status()
                except Exception as e:
                    raise e
            sleep(30)
        else: 
            raise Exception(f"Time limit of {time_limit_seconds} seconds has been reached while checking Tidal job run instance for job ID: {tidal_job_id}. Please validate your configuration and try again.")
    except Exception as e:
        raise e

# COMMAND ----------

# DBTITLE 1,Retry workaround function to PySpark Concurrent Exceptions
def run_sql_query_concurrent_exception_retry(query: str) -> None:
    """
    Executes a SQL query with retry logic for handling concurrent exceptions.

    Parameters:
        query (str): The SQL query to be executed.

    Raises:
        PySparkException: If the query fails after the maximum number of retries.
    """
    
    max_retries = 3
    retry_delay = 30  # seconds

    for attempt in range(max_retries):
        try:
            spark.sql(query)
            step_control_log(f"SQL query executed successfully")
            break
        except Exception as e:
            if attempt < max_retries - 1:
                sleep(retry_delay)
            else:
                raise e