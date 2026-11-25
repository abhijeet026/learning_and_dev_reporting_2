# Databricks notebook source
# MAGIC %pip install databricks-sdk --upgrade
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Run cdp_framework_setup
# MAGIC %run ../Includes/cdp_framework_setup 

# COMMAND ----------

secret = param_dict[env][reg]['secret']

# COMMAND ----------

import requests
from pyspark.sql.types import StructType, StructField, StringType,TimestampType,DateType
from pyspark.sql.functions import (
    lower, lit, col, from_unixtime, from_utc_timestamp, trim, when, 
    regexp_replace, date_format, split, expr, regexp_extract,concat_ws,flatten,collect_list,year
)
import boto3
from botocore.config import Config
import math
from datetime import datetime, timedelta
import concurrent.futures
import time
import threading
from threading import current_thread
from concurrent.futures import ThreadPoolExecutor
from requests.adapters import HTTPAdapter, Retry
import pyspark.sql.functions as F
import json
from joblib import Parallel, delayed
import pandas as pd
from pyspark.sql.types import TimestampType

# COMMAND ----------

#Maintains The Each Step Of The Main Pipeline Execution Used For Logging (Optional)
message=''
def step_control_log(log):
  global message
  message+= "\n" +log.replace("'","")
# print("hello")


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

# COMMAND ----------

# ── Memory & Stability Settings for i3.2xlarge (61 GB RAM, 8 cores) ──
# Reduce shuffle partitions from default 200 to match cluster size
spark.conf.set("spark.sql.shuffle.partitions", "16")
# Enable adaptive query execution for automatic partition coalescing
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
# Increase broadcast threshold to avoid shuffles on small tables
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "50m")
# Increase driver maxResultSize to prevent OOM on collect operations
# spark.conf.set("spark.driver.maxResultSize", "4g")
# Increase storage fraction to reduce spill-to-disk pressure
# spark.conf.set("spark.memory.storageFraction", "0.4")

# COMMAND ----------

# DBTITLE 1,S3 Retry Utility
import functools
from botocore.exceptions import ClientError

# ── S3 Retry Utility ──────────────────────────────────────────────────────────
# Handles transient S3 connection errors that botocore's built-in retry does NOT
# cover (ResponseStreamingError during body reads, ConnectionResetError, etc.)

RETRYABLE_S3_EXCEPTIONS = (
    ConnectionResetError,
    ConnectionAbortedError,
    BrokenPipeError,
    TimeoutError,
)

# botocore wraps streaming failures as ResponseStreamingError but may not always
# be importable directly depending on version; catch by class name as fallback.
try:
    from botocore.exceptions import ResponseStreamingError
    RETRYABLE_S3_EXCEPTIONS = RETRYABLE_S3_EXCEPTIONS + (ResponseStreamingError,)
except ImportError:
    pass

RETRYABLE_CLIENT_ERROR_CODES = (
    'RequestTimeout', 'RequestTimeoutException', 'InternalError',
    'ServiceUnavailable', 'SlowDown', '500', '503',
)


def retry_s3_operation(max_retries=5, base_delay=2, description="S3 operation"):
    """Decorator that retries S3 operations on transient connection errors.
    
    Uses exponential backoff: delay = base_delay * 2^attempt (capped at 60s).
    Catches ResponseStreamingError, ConnectionResetError, and retryable ClientError codes.
    """
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            last_exception = None
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except RETRYABLE_S3_EXCEPTIONS as e:
                    last_exception = e
                    delay = min(base_delay * (2 ** attempt), 60)
                    print(f"[Retry {attempt+1}/{max_retries}] {description} failed: {type(e).__name__}: {e}. Retrying in {delay}s...")
                    time.sleep(delay)
                except ClientError as e:
                    error_code = e.response.get('Error', {}).get('Code', '')
                    if error_code in RETRYABLE_CLIENT_ERROR_CODES:
                        last_exception = e
                        delay = min(base_delay * (2 ** attempt), 60)
                        print(f"[Retry {attempt+1}/{max_retries}] {description} failed: ClientError {error_code}. Retrying in {delay}s...")
                        time.sleep(delay)
                    else:
                        raise
            # All retries exhausted
            raise last_exception
        return wrapper
    return decorator

# COMMAND ----------

# DBTITLE 1,Untitled
"""notebook parameters"""
try:
    has_error = False
    error_txt = ""

    s3_bucket = dbutils.widgets.get('s3_bucket')
    folder_location = dbutils.widgets.get('folder_location')
    archive_location = dbutils.widgets.get('archive_location')
    entity_name = dbutils.widgets.get('entity_name')
    batch_name = dbutils.widgets.get('batch_name')
    app_id = dbutils.widgets.get('App_Id')
    endpoint_name = dbutils.widgets.get('endpoint_name') 
    linkedinlearning_secrets_arn = dbutils.widgets.get('linkedinlearning_secrets_arn')
    linkedinlearning_secrets_arn  = linkedinlearning_secrets_arn.replace("'", "")
    translation_hub_secrets_arn = dbutils.widgets.get('translation_hub_secrets_arn')
    translation_hub_secrets_arn  = translation_hub_secrets_arn.replace("'", "")
    
    
    print("s3_bucket is :"+s3_bucket)
    print("folder_location is: "+folder_location)
    print("archive_location is: "+archive_location)
    print("entity_name is: "+entity_name)
    print("batch_name is: "+batch_name)
    print("app_id is: "+app_id)
    print("endpoint_name is: "+endpoint_name)
    print('linkedinlearning_secrets_arn is:' + linkedinlearning_secrets_arn)
    print('translation_hub_secrets_arn is:' + translation_hub_secrets_arn)

except Exception as e:
    print("Error while reading the notebook parameters:" + str(e))

    widget_defaults = {
        "s3_bucket": "tpc-aws-ted-prd-edpp-raw-corp-us-east-1",
        "archive_location": "corp_us_raw/DDTLearningAnalyticsHub/archive/LinkedInLearning/",
        "folder_location": "corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReportsVideo/",
        "entity_name": "LinkedInLearningVideo",
        "linkedinlearning_secrets_arn": "arn:aws:secretsmanager:us-east-1:432372222409:secret:CORP_DATA_DIGITAL_LINKEDIN_LEARNING_SECRETMANAGER-r3TROq",
        "translation_hub_secrets_arn": "arn:aws:secretsmanager:us-east-1:432372222409:secret:CORP-DATA-DIGITAL-TAKEDA-TRANSLATOR-HUB-SECRETMANAGER-DMuwFh",
        "endpoint_name": "activityreports",
        "batch_name": "CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-VIDEO-ACTIVITYREPORTS-API-INGESTION",
        "App_Id": "CORP-DATA-DIGITAL",
        "job_name": "030-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-VIDEO-ACTIVITYREPORTS-API-INGESTION-PREPROCESSING",
        "sns_topic_arn": "arn:aws:sns:us-east-1:432372222409:CDP-US-Corporate-BU-Data-Digital-Learning",
        "user_id": "diosel-enid.sanchez@takeda.com",
        "isvideo": "False",
        "is_true": "False"
    }

    for key, value in widget_defaults.items():
        try:
            dbutils.widgets.get(key)
        except Exception:
            dbutils.widgets.text(key, value)

    s3_bucket = dbutils.widgets.get('s3_bucket')
    folder_location = dbutils.widgets.get('folder_location')
    archive_location = dbutils.widgets.get('archive_location')
    entity_name = dbutils.widgets.get('entity_name')
    batch_name = dbutils.widgets.get('batch_name')
    app_id = dbutils.widgets.get('App_Id')
    endpoint_name = dbutils.widgets.get('endpoint_name')
    linkedinlearning_secrets_arn = dbutils.widgets.get('linkedinlearning_secrets_arn')
    linkedinlearning_secrets_arn = linkedinlearning_secrets_arn.replace("'", "")
    translation_hub_secrets_arn = dbutils.widgets.get('translation_hub_secrets_arn')
    translation_hub_secrets_arn = translation_hub_secrets_arn.replace("'", "")

    print("s3_bucket is :"+s3_bucket)
    print("folder_location is: "+folder_location)
    print("archive_location is: "+archive_location)
    print("entity_name is: "+entity_name)
    print("batch_name is: "+batch_name)
    print("app_id is: "+app_id)
    print("endpoint_name is: "+endpoint_name)
    print('linkedinlearning_secrets_arn is:' + linkedinlearning_secrets_arn)
    print('translation_hub_secrets_arn is:' + translation_hub_secrets_arn)

# COMMAND ----------

"""creating the boto3 resource and client with adaptive retry for S3 throttling"""
try:
    s3_retry_config = Config(
        retries={
            'max_attempts': 10,
            'mode': 'adaptive'
        }
    )
    s3_resource = boto3.resource('s3', config=s3_retry_config)
    s3_client = s3_resource.meta.client
except Exception as e:
    print("Error while creating S3 client and resource:" + str(e))
    raise e

# COMMAND ----------

def close_client(client):
    # See https://github.com/boto/botocore/pull/1810 ...
    try:
        client._endpoint.http_session._manager.clear()
        return True
    except Exception:
        return False

# COMMAND ----------

"""secret manager code to get values using secert arn"""
try:
    session = boto3.session.Session()
    client = session.client(service_name='secretsmanager',region_name='us-east-1')
    get_secret_value_response = client.get_secret_value(SecretId=linkedinlearning_secrets_arn)
    secval=json.loads(get_secret_value_response['SecretString'])

    base_url = secval['base_url']
    client_id = secval['client_id']
    client_secret = secval['client_secret']
    
    print("Secrets obtained from LinkedIn secret manager")
    close_client(client)
except Exception as e:
    print("Error while reading the values from secret manager:" + str(e))
    raise e 

# COMMAND ----------

session = boto3.session.Session()
client = session.client(service_name='secretsmanager',region_name='us-east-1')

# COMMAND ----------

try:
    get_secret_value_response = client.get_secret_value(SecretId=translation_hub_secrets_arn)
    secval=json.loads(get_secret_value_response['SecretString'])

    translation_api_base_url = secval['base_url']
    subscription_key = secval['subscription_key']
    subscription_region = secval['subscription_region']
    
    print("Secrets obtained from Translation Hub secret manager")

except Exception as e:
    print("Error while reading the values from secret manager:" + str(e))
    raise e 

# COMMAND ----------

def generate_access_token():
    """function to generate the access token"""

    # auth url to generate the access token
    url = "https://www.linkedin.com/oauth/v2/accessToken"
    req_body = {'grant_type': 'client_credentials',
                'client_id': client_id,
                'client_secret': client_secret}
    
    res = requests.post(url, data=req_body)
    
    print("Status code obtained from access token request: "+ str(res.status_code))
    if str(res.status_code) == "200":
        res = json.loads(res.text)
        access_token = res.get("access_token", "")
        # print(access_token)
        return access_token
    
    elif str(res.status_code) in ("400", "401"):
        print("Unauthorized Access. Client authentication failed. Please check the client credentials!")
        raise ValueError("Unauthorized Access. Client authentication failed. Please check the client credentials!")

    else:
        raise ValueError("There is some error in generating the access token!")

# COMMAND ----------

def create_df(data):
    """function to create dataframe from the provided data
    :param data: dataset from which df needs to be created
    """
    try:

        cols = list(data[len(data)-1].keys())
        # print(cols)
        # cols = data.columns
        print("List of columns obtained from the data")
        audit_cols = ["aud_batch_load_wid", "aud_file_nm", "aud_load_dts", "aud_row_status_ind", "aud_src_sys_id", "aud_upd_dts"]
        final_cols = cols + audit_cols
        print("Final column set prepared by adding the audit columns")
        # CREATE SCHEMA IF NOT EXISTS customer_sc;
        schema = StructType([StructField(col, StringType(), nullable=True) for col in final_cols])
        print("Schema created from the final columns")
        df = spark.createDataFrame(data, schema=schema)

        return df
    
    except Exception as e:
        print("There is some error in creating the Dataframe from the final data.")
        print(str(e))

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, DateType
from pyspark.sql import functions as F
from datetime import datetime

def find_missing_dates_activity():
    """
    Memory-optimized: avoids SELECT * and full table collect.
    Uses only the date column and Spark sequence() for date generation.
    Interval restricted to June and July full months.
    """
    try:
        # Get min/max dates with lightweight query, restricted to June and July
        bounds = spark.sql("""
            SELECT MAX(CAST(TRIM(dateCompleted) AS DATE)) AS max_date,
                   MIN(CAST(TRIM(dateCompleted) AS DATE)) AS min_date
            FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
            WHERE CAST(TRIM(dateCompleted) AS TIMESTAMP) >= '2026-06-01 00:00:00'
              AND CAST(TRIM(dateCompleted) AS TIMESTAMP) <= '2026-08-27 23:59:59'
        """).first()

        min_date = bounds['min_date']
        if min_date is None:
            min_date = '2026-06-01'
        max_date = '2026-08-19'

        # Generate all dates in range using Spark sequence
        all_dates = spark.sql(f"""
            SELECT explode(sequence(
                TO_DATE('{min_date}'),
                TO_DATE('{max_date}'),
                INTERVAL 1 DAY
            )) AS dateCompleted
        """)

        # Get only distinct existing dates (just one column)
        # existing_dates = spark.sql("""
        #     SELECT distcint CAST(TRIM(dateCompleted) AS DATE) AS dateCompleted
        #     FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
        #     WHERE CAST(TRIM(dateCompleted) AS TIMESTAMP) >= '2026-06-01 00:00:00'
        #       AND CAST(TRIM(dateCompleted) AS TIMESTAMP) <= '2026-08-19 23:59:59'
        # """)

        # Left anti join to find missing dates (all in Spark, no driver memory)
        # missing_dates = all_dates.join(existing_dates, on="dateCompleted", how="left_anti")
        # missing_dates = missing_dates.orderBy("dateCompleted", ascending=True)
        
        return [row['dateCompleted'].strftime("%Y-%m-%d") for row in all_dates.collect()]
    except Exception as e:
        raise e

# def find_missing_dates_activity():
#     """
#     Memory-optimized: uses SQL-only approach instead of collecting entire table.
#     Only selects the date column needed, uses Spark's sequence() to generate date range.
#     """
#     try:
#         # Get min/max dates using a single lightweight query
#         bounds = spark.sql("""
#             SELECT MAX(CAST(TRIM(lastEngagedAt) AS DATE)) AS max_date,
#                    MIN(CAST(TRIM(lastEngagedAt) AS DATE)) AS min_date
#             FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports
#             WHERE CAST(TRIM(lastEngagedAt) AS TIMESTAMP) >= '2026-01-01 00:00:00'
#         """).first()

#         min_date = bounds['min_date']
#         today = datetime.now().date()

#         # Get only distinct dates that exist (just the one column, no SELECT *)
#         existing_dates = spark.sql("""
#             SELECT DISTINCT CAST(TRIM(lastEngagedAt) AS DATE) AS lastEngagedAt
#             FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports
#             WHERE CAST(TRIM(lastEngagedAt) AS TIMESTAMP) >= '2026-01-01 00:00:00'
#         """)

#         # Generate all dates in range using Spark's sequence (no Pandas, no driver collect)
#         all_dates = spark.sql(f"""
#             SELECT explode(sequence(
#                 TO_DATE('{min_date}'), 
#                 TO_DATE('{today}'), 
#                 INTERVAL 1 DAY
#             )) AS lastEngagedAt
#         """)

#         # Find missing dates via left_anti join (stays in Spark, no full table scan)
#         missing_dates = all_dates.join(existing_dates, on="lastEngagedAt", how="left_anti")
#         missing_dates = missing_dates.orderBy("lastEngagedAt", ascending=False)

#         # Only collect the small result set of missing date strings
#         return [row['lastEngagedAt'].strftime("%Y-%m-%d") for row in missing_dates.collect()]
#     except Exception as e:
#         raise e

# COMMAND ----------

def find_missing_dates_activity_sept():
    selectQuery = (
        "SELECT MAX(CAST(TRIM(lastEngagedAt) AS TIMESTAMP)) AS max_aud_load_date, "
        "MIN(CAST(TRIM(lastEngagedAt) AS TIMESTAMP)) AS min_aud_load_date "
        "FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports "
        "WHERE CAST(TRIM(lastEngagedAt) AS TIMESTAMP) >= '2025-09-01 00:00:00' "
        "AND CAST(TRIM(lastEngagedAt) AS TIMESTAMP) <= '2025-09-30 23:59:59'"
    )
    selectQuery2 = (
        "SELECT * FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports "
    )

    try:
        # Execute the SQL query
        res = spark.sql(selectQuery).collect()
        
        min_aud_load_date = res[0]['min_aud_load_date'].date()
        max_aud_load_date = res[0]['max_aud_load_date'].date()
        
        res = spark.sql(selectQuery2)
        res = res.withColumn("lastEngagedAt", F.to_date(F.col("lastEngagedAt")))
        res = res.dropDuplicates(["lastEngagedAt"])

        # Generate a DataFrame with all dates in the range
        date_range = [pd.Timestamp(date).date() for date in pd.date_range(min_aud_load_date, max_aud_load_date, freq='D')]
        schema = StructType([StructField("lastEngagedAt", DateType(), True)])
        all_dates = spark.createDataFrame([(date,) for date in date_range], schema)
        # Find missing dates
        # missing_dates = all_dates.join(res, on="lastEngagedAt", how="left_anti")
        missing_dates = all_dates
        missing_dates = missing_dates.orderBy("lastEngagedAt", ascending=False)
        return [row['lastEngagedAt'].strftime("%Y-%m-%d") for row in missing_dates.collect()]
    except Exception as e:
        raise e

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, DateType
from pyspark.sql import functions as F
from datetime import datetime

def find_missing_dates_activity_video():
    """
    Memory-optimized: avoids SELECT * and full table collect.
    Uses only the date column and Spark sequence() for date generation.
    """
    try:
        # Get min/max dates with lightweight query
        bounds = spark.sql("""
            SELECT MAX(CAST(TRIM(dateCompleted) AS DATE)) AS max_date,
                   MIN(CAST(TRIM(dateCompleted) AS DATE)) AS min_date
            FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
            WHERE CAST(TRIM(dateCompleted) AS TIMESTAMP) >= '2026-01-01 00:00:00'
        """).first()

        min_date = bounds['min_date']
        if min_date is None:
            min_date = '2026-01-01'
        today = datetime.now().date()

        # Generate all dates in range using Spark sequence
        all_dates = spark.sql(f"""
            SELECT explode(sequence(
                TO_DATE('{min_date}'),
                TO_DATE('{today}'),
                INTERVAL 1 DAY
            )) AS dateCompleted
        """)

        # Get only distinct existing dates (just one column)
        existing_dates = spark.sql("""
            SELECT DISTINCT CAST(TRIM(dateCompleted) AS DATE) AS dateCompleted
            FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
            WHERE CAST(TRIM(dateCompleted) AS TIMESTAMP) >= '2026-01-01 00:00:00'
        """)

        # Left anti join to find missing dates (all in Spark, no driver memory)
        missing_dates = all_dates.join(existing_dates, on="dateCompleted", how="left_anti")
        missing_dates = missing_dates.orderBy("dateCompleted", ascending=True)

        return [row['dateCompleted'].strftime("%Y-%m-%d") for row in missing_dates.collect()]
    except Exception as e:
        raise e


# COMMAND ----------

def change_schema_to_string(df):
    for col in df.columns:
        df = df.withColumn(col, df[col].cast("string"))
    return df

# COMMAND ----------


# def get_date_ranges():
#     startDate = datetime.strptime("2024-03-01 00:00:00", "%Y-%m-%d %H:%M:%S")
#     endDate = datetime.now().replace(second=0, microsecond=0)
#     # endDate = datetime.strptime("2024-02-01 00:00:00", "%Y-%m-%d %H:%M:%S")
#     endDate = datetime.strptime("2024-04-01", "%Y-%m-%d")
#     date_ranges = []

#     while startDate <= endDate:
#         date_ranges.append(startDate.strftime("%Y-%m-%d %H:%M:%S"))
#         # adding 1 day time interval
#         startDate += timedelta(days=1)

#     print("endDate", endDate.strftime("%Y-%m-%d %H:%M:%S"))
#     # print("date_ranges", date_ranges)
#     # print("StartedAt timestamp ranges: " + ", ".join(date_ranges))
#     return(date_ranges)

# get_date_ranges()

# COMMAND ----------

class APIHandler:
    _session = None

    @classmethod
    def get_session(cls):
        if cls._session is None:
            cls._session = requests.Session()
            cls._session.headers.update({
                "Content-Type": "application/json",
            })
            # Reduced retries from 50 to 5 to avoid long-lived connections consuming memory
            retries = Retry(total=5,
                backoff_factor=1.0,
                status_forcelist=[ 500, 502, 503, 504 ])
            cls._session.mount('http://', HTTPAdapter(max_retries=retries))
            cls._session.mount('https://', HTTPAdapter(max_retries=retries))
        return cls._session


def get_api_response(api_url, access_token):
    retries = 5
    session = APIHandler.get_session()
    session.headers.update({
        "Authorization": f"Bearer {access_token}",
    })
    while retries > 0:
        try:
            res = session.get(api_url)
            if res.status_code == 200:
                return json.loads(res.text)
            elif res.status_code == 429:
                print("Error code 429 obtained due to throttling.")
                access_token = generate_access_token()
                time.sleep(50)
            elif res.status_code == 403: 
                pass
            else:
                print(f"Error in API call, status code: {res.status_code}")
                time.sleep(20)
            retries -= 1
        except requests.ConnectionError as e:
            print(f"Connection exception: {str(e)}")
            retries -= 1
            if retries == 0:
                raise
    print("Max retries exceeded.")
    raise Exception("Max retries exceeded.")

# COMMAND ----------

def set_default(obj):
    if isinstance(obj, set):
        return list(obj)
    raise TypeError


# COMMAND ----------

# DBTITLE 1,Save to S3 with retry
def save_to_s3(final_data, bucket_name, file_key, secret):
    # Initialize the S3 session and resource with adaptive retry for throttling
    s3_retry_config = Config(
        retries={
            'max_attempts': 10,
            'mode': 'adaptive'
        }
    )
    s3_resource = boto3.resource('s3', config=s3_retry_config)
    s3_client = s3_resource.meta.client
    s3_object = s3_resource.Object(bucket_name, file_key)

    @retry_s3_operation(max_retries=5, base_delay=2, description=f"S3 GET {file_key}")
    def _read_s3_object():
        s3_response = s3_object.get()
        return json.loads(s3_response['Body'].read().decode('utf-8'))

    @retry_s3_operation(max_retries=5, base_delay=2, description=f"S3 PUT {file_key}")
    def _write_s3_object(data):
        s3_object.put(Body=json.dumps(data))

    try:
        # Read the existing data from the S3 object with retry
        existing_data = _read_s3_object()
        existing_data.extend(final_data)
    except s3_client.exceptions.NoSuchKey:
        print('exception No Such Key')
        # If the key does not exist, initialize an empty list
        existing_data = final_data

    # Save the updated data back to the S3 object with retry
    _write_s3_object(existing_data)
    close_client(client)
    print(f"Raw data saved to S3 into: {file_key}")

# COMMAND ----------

def order_json_by_date(json_data, date_key):
    try:
        ordered_data = sorted(json_data, key=lambda x: datetime.strptime(x[date_key], '%Y-%m-%d %H:%M:%S'), reverse=True)
        return ordered_data
    except Exception as e:
        print(f"Error ordering JSON data: {str(e)}")
        return json_data

# COMMAND ----------

from pyspark.sql.functions import explode_outer, col, collect_list, concat_ws, flatten, array_distinct
def format_activity_data(final_data):
    # Extract learner details
    # final_data.display()
    content_details = final_data.selectExpr("contentDetails.*", "*").withColumnRenamed("name", "contentName")
    learner_details = content_details.select(
        col("learnerDetails.entity.profileUrn").alias("profileUrn"),
        "learnerDetails.*","*")

    learner_details2 = learner_details.groupBy("profileUrn").agg(
        concat_ws(", ", array_distinct(flatten(collect_list(col("enterpriseGroups"))))).alias("enterpriseGroup"))

    learner_details2 = learner_details2.join(learner_details, on="profileUrn", how="inner")

    # Extract latest data and content details

    final_data = learner_details2.withColumn(
    "contentId", 
    regexp_extract(col("contentUrn"), r":(\d+)", 1)
    )   
    final_data = final_data.drop("contentDetails","learnerDetails","enterpriseGroups","entity")

    # Explode activities
    activities = final_data.withColumn("activity", explode_outer("activities")).select("activity.*","*")

    # Get activity data
    activities = get_activity_data(activities)
    # print(activities.display())
    final_data = final_data.join(activities, on=["profileUrn", "contentUrn"], how="left").drop("activity","activities","locale")
    # print(final_data.display())
    date_columns = ["lastEngagedAt", "dateCompleted", "firstEngagedAt"]
    # converting the epoch timestamp column values in PST timezone
    for col_name in date_columns:
        final_data = final_data.withColumn(col_name, convert_to_pst(col(col_name)))
        # converting the column datatype back to string
        final_data = final_data.withColumn(col_name, date_format(col(col_name), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        print(f"Column {col_name} converted to PST and formatted.")
        print("Epoch timestamp converted to PST Date time")
        # print(final_data.display())

    # trimming the extra whitespaces from the course title
    final_data = final_data.withColumn("contentName", trim(col("contentName")))
    print("Trimmed extra whitespaces from Content Name column")

    # Replacing the nulls in Course title with empty string
    filtered_df = final_data.withColumn("contentName", when(col("contentName").isNull(), "").otherwise(col("contentName")))
    Course_df = filtered_df.select(col("contentName").alias("Course_title_src")).distinct()  
    # Hardcoding the source column name with LinkedInLearning
    Course_df = Course_df.withColumn("source",lit("LinkedinLearning")) 
    # calling the translated course name by calling the getTranslated function and passing the course df
    # return_df = getTranslated(Course_df)
    return_df = Course_df
    # joining the translated df with the filtered df
    df = filtered_df.join(return_df, filtered_df.contentName ==  return_df.Course_title_src,"left" )
    # dropping the extra column
    df = df.drop(df.Course_title_src).distinct()
    df = df.withColumnRenamed("Course_Name_English", "contentNameEnglish")
    df = df.drop(df.source)

    return df

# COMMAND ----------

def fetch_learning_activity_reports_data(startedAt, assetType, access_token):
    # api_responses = []
    startedAt = datetime.strptime(startedAt, '%Y-%m-%d')
    # Remove the seconds and microseconds
    startedAt = startedAt.replace(hour=0, minute=0, second=0, microsecond=0)
    # Convert to timestamp in milliseconds
    startedAt = int(startedAt.timestamp() * 1000)

    initial_url = base_url + "learningActivityReports?aggregationCriteria.primary=INDIVIDUAL&aggregationCriteria.secondary=CONTENT&q=criteria&contentSource=ALL_SOURCES&start=0&assetType=" + str(assetType) + "&startedAt=" + str(startedAt) +"&timeOffset.unit=WEEK&timeOffset.duration=2&count=1000"
    print("Initial url: "+initial_url)
    print("access_token: "+access_token)
    # print("Initial url: "+initial_url)
    # print("access_token: "+access_token)
    
    res = get_api_response(initial_url, access_token)
    # 
    # print(res)
    # res = order_json_by_date(res,"latestDataAt")
    # appending the data in a list
    # if assetType == "VIDEO":
    file_key = 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_raw'+str(assetType)+'.json'
    # else: 
        # file_key='/corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_raw.json'

    save_to_s3(res.get('elements', []), s3_bucket,file_key,secret)
    # getting the total record count from the initial url
    total_count = res.get('paging', {}).get('total', 0)
    print("Total record count from above url: "+ str(total_count))

    # getting the page count, as we will be fetching 1000 records in a single request
    page_count = math.ceil(int(total_count)/1000)
    print("Total page count obtained from record count: " + str(page_count))
    # Save raw data to S3
    
    # looping over the pages to get all the data (pagination)
    for page_no in range(1, page_count):
        start_param = str(page_no*1000)
        api_url =  base_url +"learningActivityReports?aggregationCriteria.primary=INDIVIDUAL&aggregationCriteria.secondary=CONTENT&q=criteria&contentSource=ALL_SOURCES&count=1000&start=" + str(start_param) + "&assetType="  + str(assetType) + "&startedAt=" + str(startedAt) +"&timeOffset.unit=WEEK&timeOffset.duration=2"
        res = get_api_response(api_url, access_token)
        save_to_s3(res.get('elements', []), s3_bucket,file_key,secret)
        print("Raw data saved to S3")
        

# COMMAND ----------

def get_pagination(access_token, assetType, startedAt):
    # preparing teh initial url
    from datetime import datetime
    combined_api_responses= []
    page_ranges =[]
    # startedAt = date_ranges[0]
    startedAt = datetime.strptime(startedAt, '%Y-%m-%d')
    # Remove the seconds and microseconds
    startedAt = startedAt.replace(hour=0, minute=0, second=0, microsecond=0)
    # Convert to timestamp in milliseconds
    startedAt = int(startedAt.timestamp() * 1000)
    
    initial_url = base_url + "learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=0&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)"
    # &assetFilteringCriteria.lastModifiedAfter="+str(startedAt)

    # print("Initial url: "+initial_url)
    res = get_api_response(initial_url, access_token)
    
    # appending the data in a list
    combined_api_responses.extend(res.get('elements', []))

    # getting the total record count from the initial url
    total_count = res.get('paging', {}).get('total', 0)
    print("Total record count from above url: "+ str(total_count))

    # getting the page count, as we will be fetching 1000 records in a single request
    page_count = math.ceil(int(total_count)/100)
    print("Total page count obtained from record count: " + str(page_count))
    if page_count == 1:
        i = 1
        page_size = 100
        page_ranges = [(i * page_size + 1, min((i + 1) * page_size, page_count + 1))]
    else : 

        # looping over the pages to get all the data (pagination)
        for page_no in range(1, page_count):

            page_size = 100
            batches = math.ceil(page_count/page_size)

            page_ranges = [(i * page_size + 1, min((i + 1) * page_size, page_count + 1)) for i in range(batches)]

    return(page_ranges)

# COMMAND ----------

def format_assets_data(final_data):
    # Format the data using selectExpr
    try:
        formatted_data0 = final_data.selectExpr("CASE WHEN details.retiredAt IS NOT NULL THEN details.retiredAt ELSE NULL END as retiredAt","details.timeToComplete.unit as timeToCompleteUnit",
        "details.timeToComplete.duration as timeToCompleteDuration","*").withColumn(
        "timeToComplete", F.expr("""
            case
                when lower(timeToCompleteUnit) = 'second' then timeToCompleteDuration
                when lower(timeToCompleteUnit) = 'minute' then timeToCompleteDuration * 60
                when lower(timeToCompleteUnit) = 'hour' then timeToCompleteDuration * 3600
                else null
            end
        """)
    ).drop("timeToCompleteUnit", "timeToCompleteDuration")
        # display(formatted_data0)

    except: 
        formatted_data0 = final_data.withColumn("retiredAt", F.lit(None).cast("string")).withColumn("timeToComplete", F.lit(None).cast("string"))
        # display(formatted_data0)
    formatted_data = formatted_data0.selectExpr(
        "urn",
        "regexp_extract(urn, r'urn:li:lynd.*?(\d+)', 1) as contentId",
        "'' as assetType",
        "details.lastUpdatedAt as lastUpdatedAt",
        "details.publishedAt as publishedAt",
        "details.classifications as classifications","retiredAt", "timeToComplete"
    ).withColumn(
        "skills", F.expr("filter(transform(classifications, x -> if(lower(x.associatedClassification.type) = 'skill', x.associatedClassification.name.value, null)), x -> x is not null)")
    ).withColumn(
        "topic", F.expr("filter(transform(classifications, x -> if(lower(x.associatedClassification.type) = 'topic', x.associatedClassification.name.value, null)), x -> x is not null)")
    ).withColumn(
        "subject", F.expr("filter(transform(classifications, x -> if(lower(x.associatedClassification.type) = 'subject', x.associatedClassification.name.value, null)), x -> x is not null)")
    ).withColumn(
        "path", F.expr("filter(transform(classifications, x -> if(size(x.path) > 0, concat_ws(', ', transform(x.path, p -> p.name.value)), null)), x -> x is not null)")
    ).withColumn(
        "skills", F.expr("concat_ws(', ', skills)")
    ).withColumn(
        "topic", F.expr("concat_ws(', ', topic)")
    ).withColumn(
        "subject", F.expr("concat_ws(', ', subject)")
    ).withColumn(
        "path", F.expr("concat_ws(', ', path)")
    ).drop("classifications")

    print("Data successfully read from S3.")
    # display(formatted_data)
    df = formatted_data.withColumn("extracted_text", F.regexp_extract(F.lower(F.col("urn")), r"urn:li:lynda(.+)", 1))

    df = df.withColumn(
        "assettype",
        F.when(F.col("extracted_text").contains("course") & (F.col("assettype").isNotNull()), "COURSE")
        .when((F.col("assettype").isNotNull()) & F.col("extracted_text").contains("course") & F.col("extracted_text").contains("video"), "VIDEO")
        .when(~F.col("extracted_text").contains("course") & (F.col("assettype").isNotNull()), "LEARNING_PATH")
        .otherwise(F.col("assettype"))
    )

    df = df.drop("extracted_text")

    # preparing the dataframe from the obtained data
    print("Dataframe created from the data obtained from the API response.")
    try :
        # translated_udf = F.udf(lambda x: translate_text(x) if x is not None else None, StringType())
        translated_udf = udf(translate_text, StringType())

        subject_df_Null = df.withColumn("subject", translated_udf(F.col("subject"))) \
                            .withColumn("topic", translated_udf(F.col("topic"))) \
                            .withColumn("path", translated_udf(F.col("path")))
        # display("translated columns",subject_df_Null)
    except : 
        subject_df_Null = df
        print("issue translating columns")

    date_columns = ["lastUpdatedAt", "publishedAt", "retiredAt"]
    # converting the epoch timestamp column values in PST timezone
    for col_name in date_columns:
        subject_df_Null = df.withColumn(col_name, convert_to_pst(F.col(col_name)))
        # converting the column datatype back to string
        subject_df_Null = subject_df_Null.withColumn(col_name, F.date_format(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        print(f"Column {col_name} converted to PST and formatted.")
    return(subject_df_Null)

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, DateType
from pyspark.sql import functions as F
from datetime import datetime, timedelta

def find_missing_dates_assets():
    """
    Memory-optimized: avoids SELECT * and full table collect.
    Uses Spark sequence() for date generation and SQL-only logic.
    """
    try:
        # Get min/max dates with lightweight query
        bounds = spark.sql("""
            SELECT MAX(CAST(TRIM(lastUpdatedAt) AS DATE)) AS max_date,
                   MIN(CAST(TRIM(lastUpdatedAt) AS DATE)) AS min_date
            FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets
            WHERE CAST(TRIM(lastUpdatedAt) AS TIMESTAMP) >= '2025-01-01 00:00:00'
        """).first()

        min_date = bounds['min_date']
        today = datetime.now().date()

        # Get only distinct existing dates (one column only)
        existing_dates = spark.sql("""
            SELECT DISTINCT CAST(TRIM(lastUpdatedAt) AS DATE) AS lastUpdatedAt
            FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets
            WHERE CAST(TRIM(lastUpdatedAt) AS TIMESTAMP) >= '2025-01-01 00:00:00'
        """)

        # Generate all dates using Spark sequence
        all_dates = spark.sql(f"""
            SELECT explode(sequence(
                TO_DATE('{min_date}'),
                TO_DATE('{today}'),
                INTERVAL 1 DAY
            )) AS lastUpdatedAt
        """)

        # Find missing dates via Spark join
        missing_dates = all_dates.join(existing_dates, on="lastUpdatedAt", how="left_anti")
        missing_dates = missing_dates.orderBy("lastUpdatedAt", ascending=False)

        # Add prev/next dates using Spark (avoid per-row collect + Python loop)
        with_neighbors = missing_dates.select(
            F.date_sub("lastUpdatedAt", 1).alias("prev_date"),
            F.col("lastUpdatedAt"),
            F.date_add("lastUpdatedAt", 1).alias("next_date")
        )

        # Collect only the small result
        result = []
        for row in with_neighbors.collect():
            result.append(row['prev_date'].strftime("%Y-%m-%d"))
            result.append(row['lastUpdatedAt'].strftime("%Y-%m-%d"))
            result.append(row['next_date'].strftime("%Y-%m-%d"))

        return result
    except Exception as e:
        raise e

# COMMAND ----------

def fetch_learning_assets_data(startedAt,assetType, access_token):
    """function to get the API response from learningAssets endpoint"""
    ## TODO: Verify the paging method and implement it
    # api_responses = []
    startedAt = datetime.strptime(startedAt, '%Y-%m-%d')
    startedAt = int(startedAt.timestamp() * 1000)
    # preparing the initial url
    initial_url = base_url + "learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=0&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)&assetFilteringCriteria.lastModifiedAfter="+str(startedAt)
    
    # print("Initial url: "+initial_url)
    # print("access_token: "+access_token)
    res = get_api_response(initial_url, access_token)
    res['assetType'] = assetType
    
    file_key= 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_raw.json'
    
    save_to_s3(res.get('elements', []), s3_bucket,file_key,secret)
  
    total_count = res.get('paging', {}).get('total', 0)
    print("Total record count from above url: "+ str(total_count))
    
    # getting the page count, as we will be fetching 100 records in a single request
    page_count = math.ceil(int(total_count)/100)
    print("Total page count obtained from record count: " + str(page_count))

    # looping over the pages to get all the data (pagination)
    for page_no in range(1, page_count):
        start_param = str(page_no*100)
        api_url =  base_url +"learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=" + start_param + "&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)&assetFilteringCriteria.lastModifiedAfter="+str(startedAt)
        
        print("Fetching data from url: " + api_url)
        res = get_api_response(api_url, access_token)
        res['assetType'] = assetType
        save_to_s3(res.get('elements', []), s3_bucket,file_key,secret)

    print("Raw data saved to S3")
    # print("Data formatting completed", formatted_data),

# COMMAND ----------

from pyspark.sql import functions as F

def get_activity_data(activities):
    """function to get the user activity related data from activity section in API response"""

    activity_df = activities.groupBy(
        "profileUrn", "contentUrn", "firstEngagedAt", "assetType"
    ).agg(
        F.max(
            F.when(F.col("engagementType") == "PROGRESS_PERCENTAGE", F.col("engagementValue"))
        ).alias("progressPercentage"),
        F.sum(
            F.when(F.col("engagementType") == "COMPLETIONS", F.col("engagementValue"))
        ).alias("numberOfAssessmentsCompleted"),
        F.max(
            F.when(
                (F.col("engagementType") == "COMPLETIONS") & 
                (F.col("assetType").isin("COURSE", "LEARNING_PATH", "VIDEO")), 
                F.col("lastEngagedAt")
            )
        ).alias("dateCompleted"),
        F.max(
            F.when(F.col("engagementType") == "SECONDS_VIEWED", F.col("engagementValue"))
        ).alias("secondsViewed"),
        F.max(
            F.when(F.col("engagementType") == "PROGRESS_PERCENTAGE", F.col("lastEngagedAt"))
        ).alias("lastEngagedAt")
    )
    return activity_df

# COMMAND ----------

def translate_text(text):
    """function to translate the text to Englisg using Takeda Hub Translator"""

    try:
        # return the original text if it is emapty test
        if text == '':
            return text
        else:
            headers = {
            'Content-Type': 'application/json; charset=UTF-8',
            'Ocp-Apim-Subscription-Region': subscription_region,
            'Ocp-Apim-Subscription-Key': subscription_key
            }

            url = translation_api_base_url
            # required parameters for converting the text to english
            params = {'api-version':'3.0', 'to':'en'}

            data = [{'Text':text}]
            res = requests.post(url, params=params, data=json.dumps(data), headers=headers)

            if res.status_code == 200:
                data = json.loads(res.text)
                if data:
                    translated_txt = data[0]['translations'][0]['text']
                    return translated_txt
                
                print('Error in translating the Course name:'+ str(text))
                raise ValueError('Error in translating the Course name. Translation result is empty for input text: '+ str(text)) 

            print('Error in translating the Course name:'+ str(text))
            raise ValueError('Error in translating the Course name:'+ str(text)) 

    except requests.exceptions.RequestException as req_err:
        print('Error in making the translation request: ' + str(req_err))
        raise req_err

    except (ValueError, KeyError) as value_err:
        print('Error in translating the Course name: ' + str(text))
        raise value_err

    except Exception as e:
        print('An unexpected error occurred in translating the Course name: ' + str(e))
        raise e

# COMMAND ----------

def getTranslated(Course_df):
    """function to get the translated course names df from the source course df"""

    # Register the translation UDF
    translated_udf = udf(translate_text, StringType())

    # getting the stored course name and its translation from the reference table
    CourseName_NLP = spark.sql("SELECT distinct Course_name,Course_Name_English FROM corp_us_hub.Ref_Hub_Corp_DD_Learning_CourseName_NLP_Glbl")
    print("Data obtained from the reference table")
    Course_df = Course_df.join(CourseName_NLP, Course_df.Course_title_src ==  CourseName_NLP.Course_name,"left")
    print("Course df data joined with the reference table")
    Course_df = Course_df.drop(Course_df.Course_name)
    print("Course name column removed from Course_df")

    Course_df_Null = Course_df.filter(col("Course_Name_English").isNull())
    Course_df_NotNull = Course_df.filter(col("Course_Name_English").isNotNull())
    print("Filtered the Course df data based on null present in Course_Name_english column")

    Course_df_Null = Course_df_Null.drop(Course_df_Null.Course_Name_English).withColumn("Course_title_src", regexp_replace(col("Course_title_src"), "\\.", "@qwerty@"))
    print("Required text replacement done for course_df_null df")

    Course_df_Null = Course_df_Null.repartition(5)
    Course_df_Null = Course_df_Null.withColumn("Course_Name_English", translated_udf(col("Course_title_src")))
    print("Required translation done for course names.")
    Course_df_Null = Course_df_Null.repartition(1).withColumn("Course_Name_English", regexp_replace(col("Course_Name_English"), "@qwerty@", ".")).withColumn("Course_Name_English", regexp_replace(col("Course_Name_English"), " @ qwerty @", ".")).withColumn("Course_title_src", regexp_replace(col("Course_title_src"), "@qwerty@", "."))

    if not Course_df_Null.rdd.isEmpty():
        new_df = Course_df_Null.replace('nan', 'null')
        new_df = new_df.withColumnRenamed("Course_title_src","Course_name").distinct()
        # writing the new translated course names and translated text in reference table
        new_df.write.format("delta").mode("append").option("mergeSchema","true").saveAsTable("corp_us_hub.Ref_Hub_Corp_DD_Learning_CourseName_NLP_Glbl")
        print("Translation done!")
        print(str(datetime.utcnow()) + ' - Writing Translated data in reference table done')

    Course_df = Course_df_Null.unionAll(Course_df_NotNull)
    Course_df = Course_df.replace('nan', 'null').distinct()

    return Course_df

# COMMAND ----------

# DBTITLE 1,Archive file with retry
def archive_file(bucket_name, key, destination):
    """function to archive the file in archive folder
    :param bucket_name: bucket to be used
    :param key: directory path of file
    :param destination: path where the file is to copied
    """

    copy_source = {'Bucket': bucket_name, 'Key': key}

    @retry_s3_operation(max_retries=5, base_delay=2, description=f"S3 COPY {key} -> {destination}")
    def _copy_object():
        s3_resource.Object(bucket_name, destination).copy_from(CopySource=copy_source)

    try:
        # copy the zip from source location to the destination path where it is to be archived
        print("destination path is: "+destination)
        _copy_object()
        print("Archive is success")
    except Exception as e:
        print("Error occurred while archiving the file:" + str(e))
        raise e

    return True

# COMMAND ----------

def convert_to_pst(column):
    """Function to convert epoch time to PST timezone"""
    
    return from_utc_timestamp((column / 1000).cast("timestamp"), "PST")

# COMMAND ----------

def parse_save(response, record):
    global output_data
    ...
    output_data.append(record)

# COMMAND ----------

# function for initializing the worker thread
def initializer_worker():
    try:
        # raises an exception
        raise Exception("This is a test exception")
    except Exception as e:
        raise e


# COMMAND ----------

def fix_date(final_data, date_col):
    for data in final_data:
        if isinstance(data[date_col], int):
            data[date_col] = convert_to_pst(data[date_col])
        elif isinstance(data[date_col], TimestampType):
            pass
        else:
            final_data.remove(data)

# COMMAND ----------

def process_and_write_data(df, entity_name, endpoint_name, batch_name, s3_bucket, folder_location):
    try: 
        selectQuery = "SELECT Batch_Run_Id||'-12345' Batch_Run_Id FROM eds_us_lake_cdp.cdp_batch_log WHERE Batch_Status = 'IN PROGRESS' and Batch_Id in (select  batch_id from eds_us_lake_cdp.batch_metadata where batch_name = '{}' and app_id = '{}')".format(batch_name, 'CORP-DATA-DIGITAL')
        app_id = 'CORP-DATA-DIGITAL'
        aud_batch_load_wid = spark.sql(selectQuery).first()[0]
    except Exception as e:
        try:
            selectQuery = "SELECT Batch_Run_Id||'-12345' Batch_Run_Id FROM eds_us_lake_cdp.cdp_batch_log WHERE Batch_Status = 'IN PROGRESS' and Batch_Id in (select  batch_id from eds_us_lake_cdp.batch_metadata where batch_name = '{}' and app_id = '{}')".format(batch_name, 'APMS-10137|AppSrvc-EDBCorp-GLBL')
            app_id = 'APMS-10137|AppSrvc-EDBCorp-GLBL'
            aud_batch_load_wid = spark.sql(selectQuery).first()[0]
        except Exception as e:
            try:
                selectQuery = "SELECT Batch_Run_Id||'-12345' Batch_Run_Id FROM eds_us_lake_cdp.cdp_batch_log WHERE Batch_Status = 'IN PROGRESS' and Batch_Id in (select  batch_id from eds_us_lake_cdp.batch_metadata where batch_name = '{}' and app_id = '{}')".format(batch_name, 'APMS-10137|AppSrvc-EDBCorpUSBoston')
                app_id = 'APMS-10137|AppSrvc-EDBCorp-GLBL'
                aud_batch_load_wid = spark.sql(selectQuery).first()[0]
            except: 
                aud_batch_load_wid = 'First time'
                app_id = 'CORP-DATA-DIGITAL'
                pass
    print("Conditional app_id passed: " + app_id)
    print("batch_id is:" + aud_batch_load_wid)
    session_time_stamp = datetime.utcnow()

    file_name = entity_name + "_" + endpoint_name + "_API_Internal" + ".parquet"
    print("target file name is:" + file_name)
    s3_path = "s3://" + s3_bucket + "/" + folder_location
    print("s3 path used for writing is:" + s3_path)

    updated_df = df.withColumn("aud_batch_load_wid", lit(aud_batch_load_wid)) \
                   .withColumn("aud_file_nm", lit(file_name)) \
                   .withColumn("aud_load_dts", lit(str(session_time_stamp))) \
                   .withColumn("aud_row_status_ind", lit('0')) \
                   .withColumn("aud_src_sys_id", lit(app_id)) \
                   .withColumn("aud_upd_dts", lit(str(session_time_stamp)))
    updated_df = change_schema_to_string(updated_df)

    # Skip expensive left_anti join with full existing data — just append.
    # Deduplication should happen downstream in the processing layer.
    # This avoids reading potentially GBs of existing parquet into memory.
    # display(updated_df.limit(20))
    # print(s3_path)
    # Use coalesce instead of repartition for writing — avoids full shuffle
    updated_df.coalesce(4).write.mode("append").option("mergeSchema", "true").format("parquet").save(s3_path)
    print("parquet write successful")
    
    return updated_df

# COMMAND ----------

# DBTITLE 1,Archive parquet files with retry
def archive_parquet_files(s3_client, s3_bucket, folder_location, entity_name, endpoint_name, session_time_stamp, archive_location):
    @retry_s3_operation(max_retries=5, base_delay=2, description="S3 list_objects_v2")
    def _list_objects():
        return s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=folder_location, Delimiter="/")

    @retry_s3_operation(max_retries=5, base_delay=2, description="S3 copy_object")
    def _copy_object(source_key, dest_key):
        s3_client.copy_object(Bucket=s3_bucket, CopySource={"Bucket": s3_bucket, "Key": source_key}, Key=dest_key)

    @retry_s3_operation(max_retries=5, base_delay=2, description="S3 delete_object")
    def _delete_object(key):
        s3_client.delete_object(Bucket=s3_bucket, Key=key)

    objs = _list_objects()

    # separating the list of parquet and non-parquet files obtained from the s3 location
    parquet_files = []
    non_parquet_files = []
    for obj in objs['Contents']:
        if obj['Key'].endswith('.parquet'):
            parquet_files.append(obj['Key'])
        else:
            non_parquet_files.append(obj['Key'])
    file_name = entity_name + "_" + endpoint_name + "_API_Internal" + ".parquet"
    new_key = folder_location + file_name
    print("new key to rename is:" + new_key)
    for parquet_file_key in parquet_files:    
        print("renaming this parquet file here: " + parquet_file_key)
        _copy_object(parquet_file_key, new_key)
        print("deleting this parquet file: " + parquet_file_key)
        _delete_object(parquet_file_key) 
        print("file is deleted") 

    for non_parquet_file_key in non_parquet_files:
        _delete_object(non_parquet_file_key) 
        print("deleting this non parquet file: " + non_parquet_file_key)
    session_time_stamp = datetime.utcnow()
    # file archival logic
    archive_file_name = entity_name + "_" + endpoint_name + "_API_Internal_" + str(session_time_stamp.strftime('%Y%m%d%H%M%S')) + ".parquet"
    print("archival file name is:" + archive_file_name)

    archive_s3_key = archive_location + archive_file_name if archive_location.endswith("/") else archive_location + '/' + archive_file_name
    print("archive location is:" + archive_s3_key)

    archive = archive_file(s3_bucket, new_key, archive_s3_key)
    if archive:
        print("file archived!")

# COMMAND ----------

# def main_activityreports(assetTypes, endpoint_name, s3_bucket, access_token,isvideo, done = True):
assetTypes = ['COURSE','LEARNING_PATH']
# generate an access token
access_token = generate_access_token()
final_data = []
# Define a lock for thread-safe access to final_data
data_lock = threading.Lock()     
# output_data = []  
endpoint_name = "activityreports"

print("Asset type for current execution: " + str(endpoint_name))

date_ranges = find_missing_dates_activity()
startedAt = date_ranges[0]
    
final_datas = None
istrue = dbutils.widgets.get('is_true')
print(istrue)
if istrue == "True":
    print('true')
    done = True
else:
    print('false')
    done = False
for assetType in assetTypes:
    if not done:
        try:
            # Reduced n_jobs from 5 to 2 to limit concurrent memory usage
            # Process in smaller batches to avoid accumulating too much in memory
            batch_size = 10
            for i in range(0, len(date_ranges), batch_size):
                batch = date_ranges[i:i+batch_size]
                Parallel(n_jobs=2, pre_dispatch='1*n_jobs', prefer="threads")(
                    delayed(fetch_learning_activity_reports_data)(
                        startedAt, assetType, access_token
                    ) for startedAt in batch
                )
                time.sleep(2)
        except Exception as e:
            print('Exception occured on' + str(assetType))
            raise(e)
    print("Finished concurrents for first json: " )

    folder_location_activity_raw = '/corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_raw'+str(assetType)+'.json'
    time.sleep(1)

    s3path = 's3://'+str(s3_bucket) + folder_location_activity_raw
    print(s3path)
    final_data = spark.read.option("multiLine", "true").json(s3path)
    # Repartition to match cluster cores (i3.2xlarge = 8 cores), not 200
    final_data = final_data.repartition(16)
    if final_datas is None:
        final_datas = final_data
    else:
        final_datas = final_datas.unionByName(final_data, allowMissingColumns=True)

# Format after union (outside loop) to avoid repeated expensive transforms
final_datas = final_datas.repartition(16)
df = format_activity_data(final_datas)
print("Finished formatting activity data")

# Clear cache to free memory
spark.catalog.clearCache()

# Order by lastEngagedAt descending — limit display to avoid driver OOM
df = df.orderBy("lastEngagedAt", ascending=False)
# display(df.limit(100))

session_time_stamp = datetime.utcnow()
updated_df = process_and_write_data(df, entity_name, endpoint_name, batch_name, s3_bucket, folder_location)
archive_parquet_files(s3_client, s3_bucket, folder_location, entity_name, endpoint_name, session_time_stamp, archive_location)
    # return updated_df
    # Explicit cleanup
    # del final_datas, df
    # spark.catalog.clearCache()

# COMMAND ----------

def main_assets(assetTypes, s3_bucket, access_token, done = True):
    date_ranges = find_missing_dates_assets()
    startedAt = date_ranges[0]
    for assetType in assetTypes:
        print("Asset type for current execution: " + str(assetType))
        try:
            if not done:
                # Process in smaller batches with reduced parallelism
                batch_size = 10
                for i in range(0, len(date_ranges), batch_size):
                    batch = date_ranges[i:i+batch_size]
                    Parallel(n_jobs=2, pre_dispatch='1*n_jobs', prefer="threads")(
                        delayed(fetch_learning_assets_data)(startedAt, assetType, access_token) for startedAt in batch)
                    time.sleep(2)
        except Exception as e:
            print('Exception occured on '+ str(assetType))
            print(e)
        print("Finished concurrents for first json: ")
        time.sleep(1)

    s3path = 's3://' + str(s3_bucket) + '/corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_raw.json'
    session_time_stamp = datetime.utcnow()
    final_data = spark.read.json(s3path)
    # Repartition to match cluster cores (8 cores x 2 = 16 partitions)
    final_data = final_data.repartition(16)
    df = format_assets_data(final_data)
    print("Finished concurrents for second df")

    spark.catalog.clearCache()
    process_and_write_data(df, entity_name, endpoint_name, batch_name, s3_bucket, folder_location)
    archive_parquet_files(s3_client, s3_bucket, folder_location, entity_name, endpoint_name, session_time_stamp, archive_location)

    # Explicit cleanup
    del final_data, df
    spark.catalog.clearCache()

# COMMAND ----------

# def main():
# try:
    # get required date ranges 
    # defining the different asset types for which data needs to be fetched
isvideo = dbutils.widgets.get('isvideo')
print(isvideo)
if isvideo == "True":
    assetTypes = ['VIDEO']
    
else: 
    assetTypes = ['COURSE','LEARNING_PATH']

istrue = dbutils.widgets.get('is_true')
print(istrue)
if istrue == "True":
    print('true')
    done = True
else:
    print('false')
    done = False
# generate an access token
access_token = generate_access_token()
final_data = []
# Define a lock for thread-safe access to final_data
data_lock = threading.Lock()     
# output_data = []  
if endpoint_name.lower() == "activityreports":
    
    updated_df =main_activityreports(assetTypes, endpoint_name, s3_bucket, access_token,isvideo, done = done)
        
elif endpoint_name.lower() == "assets":
    
    main_assets(assetTypes, s3_bucket, access_token)

#getting the aud_batch_load_wid audit column using the below query

# except Exception as e:

#     print("exception came in")
#     print (f"Error occurred during the data processing: {str(e)}")
#     raise e

# COMMAND ----------



# COMMAND ----------

# s3_path = "s3://" + s3_bucket + "/" + folder_location
# updated_df.coalesce(4).write.mode("append").option("mergeSchema", "true").format("parquet").save(s3_path)

# COMMAND ----------

# s3_path = "s3://" + s3_bucket + "/" + folder_location
# .coalesce(4)
# updated_df.write.mode("append").option("mergeSchema", "true").format("parquet").save(s3_path)

# COMMAND ----------

# "tpc-aws-ted-prd-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_rawCOURSE.json"
df = spark.read.option("multiLine", "true").json("s3://tpc-aws-ted-prd-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_rawCOURSE.json")
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# from pyspark.sql.functions import explode_outer
# df = spark.read.option("multiLine", "true").json("s3://tpc-aws-ted-prd-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_rawLEARNING_PATH.json")

# content_details = final_data.selectExpr("contentDetails.*", "*").withColumnRenamed("name", "contentName")
# learner_details = content_details.select(
#     col("learnerDetails.entity.profileUrn").alias("profileUrn"),
#     "learnerDetails.*","*")

# learner_details2 = learner_details.groupBy("profileUrn").agg(
#     concat_ws(", ", array_distinct(flatten(collect_list(col("enterpriseGroups"))))).alias("enterpriseGroup"))

# learner_details2 = learner_details2.join(learner_details, on="profileUrn", how="inner")

# # Extract latest data and content details

# final_data = learner_details2.withColumn(
# "contentId", 
# regexp_extract(col("contentUrn"), r":(\d+)", 1)
# )   
# final_data = final_data.drop("contentDetails","learnerDetails","enterpriseGroups","entity")

# # Explode activities
# activities = final_data.withColumn("activity", explode_outer("activities")).select("activity.*","*")

# # Get activity data
# activities = get_activity_data(activities)
# # print(activities.display())
# final_data = final_data.join(activities, on=["profileUrn", "contentUrn"], how="left").drop("activity","activities","locale")
# # print(final_data.display())
# date_columns = ["lastEngagedAt", "dateCompleted", "firstEngagedAt"]
# # converting the epoch timestamp column values in PST timezone
# for col_name in date_columns:
#     final_data = final_data.withColumn(col_name, convert_to_pst(col(col_name)))
#     # converting the column datatype back to string
#     final_data = final_data.withColumn(col_name, date_format(col(col_name), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
#     print(f"Column {col_name} converted to PST and formatted.")
#     print("Epoch timestamp converted to PST Date time")
#     # print(final_data.display())

# # trimming the extra whitespaces from the course title
# final_data = final_data.withColumn("contentName", trim(col("contentName")))
# print("Trimmed extra whitespaces from Content Name column")

# # Replacing the nulls in Course title with empty string
# filtered_df = final_data.withColumn("contentName", when(col("contentName").isNull(), "").otherwise(col("contentName")))
# Course_df = filtered_df.select(col("contentName").alias("Course_title_src")).distinct()  
# # Hardcoding the source column name with LinkedInLearning
# Course_df = Course_df.withColumn("source",lit("LinkedinLearning")) 
# # calling the translated course name by calling the getTranslated function and passing the course df
# # return_df = getTranslated(Course_df)
# return_df = Course_df
# # joining the translated df with the filtered df
# df = filtered_df.join(return_df, filtered_df.contentName ==  return_df.Course_title_src,"left" )
# # dropping the extra column
# df = df.drop(df.Course_title_src).distinct()
# df = df.withColumnRenamed("Course_Name_English", "contentNameEnglish")
# df = df.drop(df.source)

# COMMAND ----------



# COMMAND ----------

from pyspark.sql.functions import col, when

df = spark.read.format("parquet").load("s3://tpc-aws-ted-prd-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/")

# df = df.filter(col("assetType") == "ASSESMENT")

display(df)

# COMMAND ----------

# DBTITLE 0,Inspect activity reports
# from pyspark.sql.functions import col, when

# df = spark.read.format("parquet").load("s3://tpc-aws-ted-prd-edpp-lake-corp-us-east-1/corp_us_lake/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/")

# df_transformed = df.withColumn(
#     "firstEngagedAt",
#     when(col("assetType") == "ASSESMENT", col("lastEngagedAt")).otherwise(col("firstEngagedAt"))
# ).withColumn(
#     "dateCompleted",
#     when(col("assetType") == "ASSESMENT", col("lastEngagedAt")).otherwise(col("dateCompleted"))
# ).withColumn(
#     "progressPercentage",
#     when(col("assetType") == "ASSESMENT", 100).otherwise(col("progressPercentage"))
# ).filter(
#     col("assetType") == "ASSESMENT"
# )

# display(
#     df_transformed
#     .orderBy("aud_upd_dts", ascending=False)
# )

# COMMAND ----------

# try:
#     main()

# except Exception as e:
#     #Any Error In The User's Code 
#     # Will Execute This Block And Updating The Default error_msg Value In The Dictionary
#     print(e)
#     print("Exception came, the error is :"+str(e))
#     return_dict.update({"error_msg":str(e)})
#     raise e

# finally:
#     #The Notebook Exit Command Will Exit Once The User's Code Is Executed And It Returns The User-Updated Dictionary In String Format
#     return_dict.update({"message":message})
#     dbutils.notebook.exit(json.dumps(return_dict))
#     print("finally executed")