# Databricks notebook source
# OPTIMIZED VERSION
# Key changes:
# 1) Raw API pages are written as independent NDJSON objects (no read/append/rewrite).
# 2) Activity missing dates are compacted into 14-day API windows.
# 3) learningAssets is fetched once from the earliest missing date.
# 4) HTTP timeouts, bounded retries, Retry-After handling, thread-local sessions.
# 5) Removed redundant Spark self-join/distinct/global sort and production debug displays.
# 6) Single-file Parquet staging prevents S3 part files overwriting one another.

# COMMAND ----------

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
import random
import uuid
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

def find_missing_dates_activity(isvideo=False, start_date="2026-01-01", end_date=None):
    """
    Return only dates that are missing from the target activity table.

    The previous implementation returned every date in the range because the
    left-anti join was commented out. That caused overlapping 2-week API
    windows to be requested repeatedly.
    """
    target_table = (
        "corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video"
        if str(isvideo).lower() == "true"
        else "corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports"
    )
    date_col = "dateCompleted" if str(isvideo).lower() == "true" else "lastEngagedAt"

    end_date = end_date or datetime.now().date().strftime("%Y-%m-%d")

    existing_dates = spark.sql(f"""
        SELECT DISTINCT CAST(TRIM({date_col}) AS DATE) AS activity_date
        FROM {target_table}
        WHERE CAST(TRIM({date_col}) AS DATE)
              BETWEEN TO_DATE('{start_date}') AND TO_DATE('{end_date}')
    """)

    all_dates = spark.sql(f"""
        SELECT explode(sequence(
            TO_DATE('{start_date}'),
            TO_DATE('{end_date}'),
            INTERVAL 1 DAY
        )) AS activity_date
    """)

    missing_dates = (
        all_dates
        .join(existing_dates, on="activity_date", how="left_anti")
        .orderBy("activity_date", ascending=True)
    )

    return [
        row["activity_date"].strftime("%Y-%m-%d")
        for row in missing_dates.collect()
    ]


def compact_dates_to_api_windows(date_strings, window_days=14):
    """
    Collapse missing dates into non-overlapping API window anchors.

    learningActivityReports is requested with a 2-week window. If several
    missing dates fall inside the same window, only one API request sequence
    is required.
    """
    if not date_strings:
        return []

    dates = sorted({datetime.strptime(d, "%Y-%m-%d").date() for d in date_strings})
    anchors = []
    i = 0

    while i < len(dates):
        anchor = dates[i]
        anchors.append(anchor.strftime("%Y-%m-%d"))
        window_end = anchor + timedelta(days=window_days - 1)
        i += 1
        while i < len(dates) and dates[i] <= window_end:
            i += 1

    return anchors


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

from datetime import datetime, timedelta

def get_all_dates_activity(start_date="2026-01-01", end_date=None):
    """
    Return every date between start_date and end_date.
    Same output format as find_missing_dates_activity().
    """

    end_date = end_date or datetime.now().date().strftime("%Y-%m-%d")

    start_dt = datetime.strptime(start_date, "%Y-%m-%d").date()
    end_dt = datetime.strptime(end_date, "%Y-%m-%d").date()

    dates = []

    current = start_dt

    while current <= end_dt:
        dates.append(current.strftime("%Y-%m-%d"))
        current += timedelta(days=1)

    return dates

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
    """Cast all columns in one projection instead of a long withColumn chain."""
    return df.select(*[F.col(c).cast("string").alias(c) for c in df.columns])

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
    """
    One requests.Session per worker thread.

    requests.Session objects are not guaranteed to be thread-safe. Thread-local
    sessions preserve connection pooling without sharing mutable headers across
    concurrent API calls.
    """
    _local = threading.local()

    @classmethod
    def get_session(cls):
        if not hasattr(cls._local, "session"):
            session = requests.Session()
            session.headers.update({"Content-Type": "application/json"})

            retries = Retry(
                total=3,
                connect=3,
                read=3,
                status=3,
                backoff_factor=1.0,
                status_forcelist=[500, 502, 503, 504],
                allowed_methods=frozenset(["GET"]),
                respect_retry_after_header=True,
                raise_on_status=False,
            )
            adapter = HTTPAdapter(
                max_retries=retries,
                pool_connections=16,
                pool_maxsize=16,
            )
            session.mount("http://", adapter)
            session.mount("https://", adapter)
            cls._local.session = session

        return cls._local.session


def get_api_response(api_url, access_token, max_attempts=5):
    """
    GET with explicit connect/read timeouts and bounded retry.

    HTTP 429 is throttling, not an authentication error, so a new OAuth token is
    not generated for rate limiting. Retry-After is honored when supplied.
    """
    session = APIHandler.get_session()
    headers = {"Authorization": f"Bearer {access_token}"}

    last_error = None
    for attempt in range(1, max_attempts + 1):
        try:
            res = session.get(
                api_url,
                headers=headers,
                timeout=(10, 60),
            )

            if res.status_code == 200:
                return res.json()

            if res.status_code == 429:
                retry_after = res.headers.get("Retry-After")
                try:
                    delay = float(retry_after) if retry_after else min(2 ** attempt, 30)
                except (TypeError, ValueError):
                    delay = min(2 ** attempt, 30)

                delay += random.uniform(0, 1)
                print(
                    f"HTTP 429 throttling. Attempt {attempt}/{max_attempts}; "
                    f"retrying in {delay:.1f}s."
                )
                time.sleep(delay)
                continue

            if res.status_code in (401, 403):
                raise PermissionError(
                    f"LinkedIn API authorization failed with HTTP {res.status_code}: "
                    f"{res.text[:500]}"
                )

            last_error = RuntimeError(
                f"LinkedIn API returned HTTP {res.status_code}: {res.text[:500]}"
            )
            if attempt < max_attempts:
                delay = min(2 ** attempt, 20) + random.uniform(0, 1)
                print(f"{last_error}. Retrying in {delay:.1f}s.")
                time.sleep(delay)

        except (requests.ConnectionError, requests.Timeout) as exc:
            last_error = exc
            if attempt < max_attempts:
                delay = min(2 ** attempt, 20) + random.uniform(0, 1)
                print(
                    f"API connection/timeout error on attempt {attempt}/{max_attempts}: "
                    f"{exc}. Retrying in {delay:.1f}s."
                )
                time.sleep(delay)

    raise RuntimeError(f"Max API attempts exceeded. Last error: {last_error}")

# COMMAND ----------

def set_default(obj):
    if isinstance(obj, set):
        return list(obj)
    raise TypeError


# COMMAND ----------

# DBTITLE 1,Write raw API pages to S3
RAW_RUN_ID = datetime.utcnow().strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:8]


def save_page_to_s3(records, bucket_name, file_key):
    """
    Write one API page as NDJSON.

    This deliberately does NOT read the previous object before writing.
    The old implementation re-downloaded and rewrote the full accumulated JSON
    for every page, causing runtime to grow with historical file size.
    """
    if not records:
        return

    body = "".join(
        json.dumps(record, separators=(",", ":"), default=set_default) + "\n"
        for record in records
    ).encode("utf-8")

    @retry_s3_operation(max_retries=5, base_delay=2, description=f"S3 PUT {file_key}")
    def _write_page():
        s3_client.put_object(
            Bucket=bucket_name,
            Key=file_key,
            Body=body,
            ContentType="application/x-ndjson",
        )

    _write_page()
    print(f"Raw API page saved to s3://{bucket_name}/{file_key}")


def activity_raw_prefix(asset_type):
    return (
        "corp_us_raw/DDTLearningAnalyticsHub/"
        "corp_dd_learning_linkedinlearning_activity_raw_v2/"
        f"run_id={RAW_RUN_ID}/assetType={asset_type}/"
    )


def assets_raw_prefix(asset_type):
    return (
        "corp_us_raw/DDTLearningAnalyticsHub/"
        "corp_dd_learning_linkedinlearning_assets_raw_v2/"
        f"run_id={RAW_RUN_ID}/assetType={asset_type}/"
    )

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
    """Flatten and aggregate activity data with unnecessary shuffles removed."""
    content_details = (
        final_data
        .selectExpr("contentDetails.*", "*")
        .withColumnRenamed("name", "contentName")
    )

    learner_details = content_details.select(
        col("learnerDetails.entity.profileUrn").alias("profileUrn"),
        "learnerDetails.*",
        "*",
    )

    enterprise_groups = learner_details.groupBy("profileUrn").agg(
        concat_ws(
            ", ",
            array_distinct(flatten(collect_list(col("enterpriseGroups")))),
        ).alias("enterpriseGroup")
    )

    final_data = (
        learner_details
        .join(enterprise_groups, on="profileUrn", how="left")
        .withColumn("contentId", regexp_extract(col("contentUrn"), r":(\d+)", 1))
        .drop("contentDetails", "learnerDetails", "enterpriseGroups", "entity")
    )

    activities = (
        final_data
        .withColumn("activity", explode_outer("activities"))
        .select("activity.*", "*")
    )
    activities = get_activity_data(activities)

    final_data = (
        final_data
        .join(activities, on=["profileUrn", "contentUrn"], how="left")
        .drop("activity", "activities", "locale")
    )

    for col_name in ["lastEngagedAt", "dateCompleted", "firstEngagedAt"]:
        final_data = final_data.withColumn(
            col_name,
            date_format(
                convert_to_pst(col(col_name)),
                "yyyy-MM-dd'T'HH:mm:ss'Z'",
            ),
        )

    # Translation is currently disabled in the original notebook. Do not build
    # a distinct course-name DF + self-join when it simply returns the same names.
    return final_data.withColumn(
        "contentName",
        trim(F.coalesce(col("contentName"), lit(""))),
    )

# COMMAND ----------

def fetch_learning_activity_reports_data(startedAt, assetType, access_token):
    """Fetch one 2-week activity window and persist each API page independently."""
    started_at_str = startedAt
    started_at_dt = datetime.strptime(startedAt, "%Y-%m-%d").replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    started_at_ms = int(started_at_dt.timestamp() * 1000)

    base_query = (
        "learningActivityReports?"
        "aggregationCriteria.primary=INDIVIDUAL&"
        "aggregationCriteria.secondary=CONTENT&"
        "q=criteria&contentSource=ALL_SOURCES&"
        f"assetType={assetType}&"
        f"startedAt={started_at_ms}&"
        "timeOffset.unit=WEEK&timeOffset.duration=2&"
        "count=1000"
    )

    initial_url = base_url + base_query + "&start=0"
    res = get_api_response(initial_url, access_token)

    total_count = int(res.get("paging", {}).get("total", 0) or 0)
    page_count = max(1, math.ceil(total_count / 1000)) if total_count else 1
    print(
        f"Activity {assetType} window {started_at_str}: "
        f"{total_count} records across {page_count} page(s)"
    )

    prefix = activity_raw_prefix(assetType) + f"startedAt={started_at_str}/"
    save_page_to_s3(
        res.get("elements", []),
        s3_bucket,
        prefix + "page=00000.json",
    )

    for page_no in range(1, page_count):
        start_param = page_no * 1000
        api_url = base_url + base_query + f"&start={start_param}"
        page_res = get_api_response(api_url, access_token)
        save_page_to_s3(
            page_res.get("elements", []),
            s3_bucket,
            prefix + f"page={page_no:05d}.json",
        )

    return prefix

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
    """Format asset metadata without row-by-row translation API UDFs."""
    try:
        formatted_data0 = (
            final_data
            .selectExpr(
                "CASE WHEN details.retiredAt IS NOT NULL THEN details.retiredAt ELSE NULL END as retiredAt",
                "details.timeToComplete.unit as timeToCompleteUnit",
                "details.timeToComplete.duration as timeToCompleteDuration",
                "*",
            )
            .withColumn(
                "timeToComplete",
                F.expr("""
                    CASE
                        WHEN lower(timeToCompleteUnit) = 'second' THEN timeToCompleteDuration
                        WHEN lower(timeToCompleteUnit) = 'minute' THEN timeToCompleteDuration * 60
                        WHEN lower(timeToCompleteUnit) = 'hour' THEN timeToCompleteDuration * 3600
                        ELSE NULL
                    END
                """),
            )
            .drop("timeToCompleteUnit", "timeToCompleteDuration")
        )
    except Exception:
        formatted_data0 = (
            final_data
            .withColumn("retiredAt", F.lit(None).cast("string"))
            .withColumn("timeToComplete", F.lit(None).cast("string"))
        )

    df = (
        formatted_data0
        .selectExpr(
            "urn",
            "regexp_extract(urn, r'urn:li:lynd.*?(\\d+)', 1) as contentId",
            "details.lastUpdatedAt as lastUpdatedAt",
            "details.publishedAt as publishedAt",
            "details.classifications as classifications",
            "retiredAt",
            "timeToComplete",
        )
        .withColumn(
            "skills",
            F.expr(
                "filter(transform(classifications, x -> "
                "if(lower(x.associatedClassification.type) = 'skill', "
                "x.associatedClassification.name.value, null)), x -> x is not null)"
            ),
        )
        .withColumn(
            "topic",
            F.expr(
                "filter(transform(classifications, x -> "
                "if(lower(x.associatedClassification.type) = 'topic', "
                "x.associatedClassification.name.value, null)), x -> x is not null)"
            ),
        )
        .withColumn(
            "subject",
            F.expr(
                "filter(transform(classifications, x -> "
                "if(lower(x.associatedClassification.type) = 'subject', "
                "x.associatedClassification.name.value, null)), x -> x is not null)"
            ),
        )
        .withColumn(
            "path",
            F.expr(
                "filter(transform(classifications, x -> "
                "if(size(x.path) > 0, concat_ws(', ', transform(x.path, p -> p.name.value)), "
                "null)), x -> x is not null)"
            ),
        )
        .withColumn("skills", F.expr("concat_ws(', ', skills)"))
        .withColumn("topic", F.expr("concat_ws(', ', topic)"))
        .withColumn("subject", F.expr("concat_ws(', ', subject)"))
        .withColumn("path", F.expr("concat_ws(', ', path)"))
        .drop("classifications")
    )

    extracted = F.regexp_extract(F.lower(F.col("urn")), r"urn:li:lynda(.+)", 1)
    df = df.withColumn("_urn_suffix", extracted)

    # Check VIDEO before COURSE because some video URNs also include "course".
    df = (
        df
        .withColumn(
            "assetType",
            F.when(F.col("_urn_suffix").contains("video"), F.lit("VIDEO"))
            .when(F.col("_urn_suffix").contains("course"), F.lit("COURSE"))
            .otherwise(F.lit("LEARNING_PATH")),
        )
        .drop("_urn_suffix")
    )

    for col_name in ["lastUpdatedAt", "publishedAt", "retiredAt"]:
        df = df.withColumn(
            col_name,
            F.date_format(
                convert_to_pst(F.col(col_name)),
                "yyyy-MM-dd'T'HH:mm:ss'Z'",
            ),
        )

    return df

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, DateType
from pyspark.sql import functions as F
from datetime import datetime, timedelta

def find_missing_dates_assets(start_date="2025-01-01", end_date=None):
    """
    Return actual missing lastUpdatedAt dates only.

    The previous implementation expanded every missing date to prev/current/next,
    multiplying calls even though learningAssets uses lastModifiedAfter.
    """
    end_date = end_date or datetime.now().date().strftime("%Y-%m-%d")

    existing_dates = spark.sql(f"""
        SELECT DISTINCT CAST(TRIM(lastUpdatedAt) AS DATE) AS asset_date
        FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets
        WHERE CAST(TRIM(lastUpdatedAt) AS DATE)
              BETWEEN TO_DATE('{start_date}') AND TO_DATE('{end_date}')
    """)

    all_dates = spark.sql(f"""
        SELECT explode(sequence(
            TO_DATE('{start_date}'),
            TO_DATE('{end_date}'),
            INTERVAL 1 DAY
        )) AS asset_date
    """)

    missing_dates = (
        all_dates
        .join(existing_dates, on="asset_date", how="left_anti")
        .orderBy("asset_date", ascending=True)
    )

    return [
        row["asset_date"].strftime("%Y-%m-%d")
        for row in missing_dates.collect()
    ]

# COMMAND ----------

def fetch_learning_assets_data(startedAt, assetType, access_token):
    """Fetch assets modified after startedAt and write each page independently."""
    started_at_str = startedAt
    started_at_ms = int(datetime.strptime(startedAt, "%Y-%m-%d").timestamp() * 1000)

    base_query = (
        "learningAssets?q=criteria&"
        f"assetFilteringCriteria.assetTypes[0]={assetType}&"
        "assetRetrievalCriteria.includeRetired=true&"
        "assetFilteringCriteria.licensedOnly=true&"
        "count=100&"
        "fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)&"
        f"assetFilteringCriteria.lastModifiedAfter={started_at_ms}"
    )

    initial_url = base_url + base_query + "&start=0"
    res = get_api_response(initial_url, access_token)

    total_count = int(res.get("paging", {}).get("total", 0) or 0)
    page_count = max(1, math.ceil(total_count / 100)) if total_count else 1
    print(
        f"Assets {assetType} modified after {started_at_str}: "
        f"{total_count} records across {page_count} page(s)"
    )

    prefix = assets_raw_prefix(assetType) + f"modifiedAfter={started_at_str}/"
    save_page_to_s3(
        res.get("elements", []),
        s3_bucket,
        prefix + "page=00000.json",
    )

    for page_no in range(1, page_count):
        start_param = page_no * 100
        api_url = base_url + base_query + f"&start={start_param}"
        page_res = get_api_response(api_url, access_token)
        save_page_to_s3(
            page_res.get("elements", []),
            s3_bucket,
            prefix + f"page={page_no:05d}.json",
        )

    return prefix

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
    """
    Write the current batch as one Parquet object without overwriting partition
    files one-by-one.
    """
    try:
        selectQuery = (
            "SELECT Batch_Run_Id||'-12345' Batch_Run_Id "
            "FROM eds_us_lake_cdp.cdp_batch_log "
            "WHERE Batch_Status = 'IN PROGRESS' "
            "and Batch_Id in (select batch_id from eds_us_lake_cdp.batch_metadata "
            "where batch_name = '{}' and app_id = '{}')"
        ).format(batch_name, "CORP-DATA-DIGITAL")
        app_id = "CORP-DATA-DIGITAL"
        aud_batch_load_wid = spark.sql(selectQuery).first()[0]
    except Exception:
        try:
            selectQuery = (
                "SELECT Batch_Run_Id||'-12345' Batch_Run_Id "
                "FROM eds_us_lake_cdp.cdp_batch_log "
                "WHERE Batch_Status = 'IN PROGRESS' "
                "and Batch_Id in (select batch_id from eds_us_lake_cdp.batch_metadata "
                "where batch_name = '{}' and app_id = '{}')"
            ).format(batch_name, "APMS-10137|AppSrvc-EDBCorp-GLBL")
            app_id = "APMS-10137|AppSrvc-EDBCorp-GLBL"
            aud_batch_load_wid = spark.sql(selectQuery).first()[0]
        except Exception:
            try:
                selectQuery = (
                    "SELECT Batch_Run_Id||'-12345' Batch_Run_Id "
                    "FROM eds_us_lake_cdp.cdp_batch_log "
                    "WHERE Batch_Status = 'IN PROGRESS' "
                    "and Batch_Id in (select batch_id from eds_us_lake_cdp.batch_metadata "
                    "where batch_name = '{}' and app_id = '{}')"
                ).format(batch_name, "APMS-10137|AppSrvc-EDBCorpUSBoston")
                app_id = "APMS-10137|AppSrvc-EDBCorp-GLBL"
                aud_batch_load_wid = spark.sql(selectQuery).first()[0]
            except Exception:
                aud_batch_load_wid = "First time"
                app_id = "CORP-DATA-DIGITAL"

    print("Conditional app_id passed: " + app_id)
    print("batch_id is:" + aud_batch_load_wid)

    session_time_stamp = datetime.utcnow()
    file_name = f"{entity_name}_{endpoint_name}_API_Internal.parquet"
    normalized_folder = folder_location.lstrip("/").rstrip("/") + "/"
    final_key = normalized_folder + file_name

    updated_df = (
        df
        .withColumn("aud_batch_load_wid", lit(aud_batch_load_wid))
        .withColumn("aud_file_nm", lit(file_name))
        .withColumn("aud_load_dts", lit(str(session_time_stamp)))
        .withColumn("aud_row_status_ind", lit("0"))
        .withColumn("aud_src_sys_id", lit(app_id))
        .withColumn("aud_upd_dts", lit(str(session_time_stamp)))
    )
    updated_df = change_schema_to_string(updated_df)

    staging_prefix = (
        normalized_folder
        + "_staging/"
        + f"{entity_name}_{endpoint_name}_{RAW_RUN_ID}/"
    )
    staging_path = f"s3://{s3_bucket}/{staging_prefix}"

    # Downstream expects one named parquet object.
    updated_df.coalesce(1).write.mode("overwrite").format("parquet").save(staging_path)

    listing = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=staging_prefix)
    part_files = [
        obj["Key"]
        for obj in listing.get("Contents", [])
        if obj["Key"].endswith(".parquet") and "/part-" in obj["Key"]
    ]
    if len(part_files) != 1:
        raise RuntimeError(
            f"Expected exactly one staged parquet under {staging_prefix}; "
            f"found {len(part_files)}"
        )

    s3_client.copy_object(
        Bucket=s3_bucket,
        CopySource={"Bucket": s3_bucket, "Key": part_files[0]},
        Key=final_key,
    )

    for obj in listing.get("Contents", []):
        s3_client.delete_object(Bucket=s3_bucket, Key=obj["Key"])

    print(f"Parquet write successful: s3://{s3_bucket}/{final_key}")
    return updated_df


def archive_parquet_files(
    s3_client,
    s3_bucket,
    folder_location,
    entity_name,
    endpoint_name,
    session_time_stamp,
    archive_location,
):
    """Archive the already-complete single Parquet object."""
    normalized_folder = folder_location.lstrip("/").rstrip("/") + "/"
    source_key = normalized_folder + f"{entity_name}_{endpoint_name}_API_Internal.parquet"

    archive_file_name = (
        f"{entity_name}_{endpoint_name}_API_Internal_"
        f"{datetime.utcnow().strftime('%Y%m%d%H%M%S')}.parquet"
    )
    archive_prefix = archive_location.lstrip("/").rstrip("/") + "/"
    archive_key = archive_prefix + archive_file_name

    @retry_s3_operation(
        max_retries=5,
        base_delay=2,
        description=f"S3 archive {source_key} -> {archive_key}",
    )
    def _archive():
        s3_client.copy_object(
            Bucket=s3_bucket,
            CopySource={"Bucket": s3_bucket, "Key": source_key},
            Key=archive_key,
        )

    _archive()
    print(f"Archived parquet to s3://{s3_bucket}/{archive_key}")
    return True

# COMMAND ----------

def main_activityreports(
    assetTypes,
    endpoint_name,
    s3_bucket,
    access_token,
    isvideo,
    done=True,
):
    """Optimized activity extraction + formatting pipeline."""
    if done:
        print("is_true=True: API extraction is marked done; no activity extraction executed.")
        return None

    missing_dates = get_all_dates_activity()
    date_ranges = compact_dates_to_api_windows(missing_dates, window_days=14)

    if not date_ranges:
        print("No missing activity dates found. Nothing to extract.")
        return None

    print(
        f"{len(missing_dates)} missing activity date(s) collapsed into "
        f"{len(date_ranges)} two-week API window(s)."
    )

    final_datas = None

    for assetType in assetTypes:
        print(f"Asset type for current execution: {assetType}")

        batch_size = 8
        for i in range(0, len(date_ranges), batch_size):
            batch = date_ranges[i:i + batch_size]
            Parallel(
                n_jobs=2,
                pre_dispatch="1*n_jobs",
                prefer="threads",
            )(
                delayed(fetch_learning_activity_reports_data)(
                    startedAt,
                    assetType,
                    access_token,
                )
                for startedAt in batch
            )

        raw_prefix = activity_raw_prefix(assetType)
        s3path = f"s3://{s3_bucket}/{raw_prefix}"
        print(f"Reading raw pages from {s3path}")

        final_data = (
            spark.read
            .option("recursiveFileLookup", "true")
            .json(s3path)
        )

        if final_datas is None:
            final_datas = final_data
        else:
            final_datas = final_datas.unionByName(
                final_data,
                allowMissingColumns=True,
            )

    if final_datas is None:
        print("No activity raw data was produced.")
        return None

    df = format_activity_data(final_datas)
    print("Finished formatting activity data")

    # Global orderBy(lastEngagedAt) removed: it forced a full shuffle solely
    # to write data that downstream does not require in physical sort order.
    session_time_stamp = datetime.utcnow()
    updated_df = process_and_write_data(
        df,
        entity_name,
        endpoint_name,
        batch_name,
        s3_bucket,
        folder_location,
    )
    archive_parquet_files(
        s3_client,
        s3_bucket,
        folder_location,
        entity_name,
        endpoint_name,
        session_time_stamp,
        archive_location,
    )

    spark.catalog.clearCache()
    return updated_df


def main_assets(assetTypes, s3_bucket, access_token, done=True):
    """
    Optimized assets pipeline.

    learningAssets uses lastModifiedAfter, so extracting once from the earliest
    missing date covers all subsequent modifications.
    """
    if done:
        print("is_true=True: API extraction is marked done; no assets extraction executed.")
        return None

    missing_dates = find_missing_dates_assets()
    if not missing_dates:
        print("No missing asset dates found. Nothing to extract.")
        return None

    startedAt = min(missing_dates)
    print(
        f"{len(missing_dates)} missing asset date(s); extracting once from "
        f"earliest missing date {startedAt}."
    )

    for assetType in assetTypes:
        print(f"Asset type for current execution: {assetType}")
        fetch_learning_assets_data(startedAt, assetType, access_token)

    raw_root = (
        "corp_us_raw/DDTLearningAnalyticsHub/"
        f"corp_dd_learning_linkedinlearning_assets_raw_v2/run_id={RAW_RUN_ID}/"
    )
    s3path = f"s3://{s3_bucket}/{raw_root}"
    print(f"Reading raw asset pages from {s3path}")

    final_data = (
        spark.read
        .option("recursiveFileLookup", "true")
        .json(s3path)
    )

    df = format_assets_data(final_data)
    print("Finished formatting assets data")

    session_time_stamp = datetime.utcnow()
    updated_df = process_and_write_data(
        df,
        entity_name,
        endpoint_name,
        batch_name,
        s3_bucket,
        folder_location,
    )
    archive_parquet_files(
        s3_client,
        s3_bucket,
        folder_location,
        entity_name,
        endpoint_name,
        session_time_stamp,
        archive_location,
    )

    spark.catalog.clearCache()
    return updated_df


# COMMAND ----------

# Production entrypoint. Debug/display cells from the original notebook were
# intentionally removed so scheduled jobs do not re-read large S3 datasets.

isvideo = dbutils.widgets.get("isvideo")
istrue = dbutils.widgets.get("is_true")
done = istrue == "True"

if isvideo == "True":
    assetTypes = ["VIDEO"]
else:
    assetTypes = ["COURSE", "LEARNING_PATH"]

access_token = generate_access_token()

try:
    if endpoint_name.lower() == "activityreports":
        updated_df = main_activityreports(
            assetTypes,
            endpoint_name,
            s3_bucket,
            access_token,
            isvideo,
            done=done,
        )
    elif endpoint_name.lower() == "assets":
        updated_df = main_assets(
            assetTypes,
            s3_bucket,
            access_token,
            done=done,
        )
    else:
        raise ValueError(f"Unsupported endpoint_name: {endpoint_name}")

except Exception as e:
    print(f"Error occurred during data processing: {e}")
    return_dict.update({"error_msg": str(e)})
    raise

finally:
    return_dict.update({"message": message})

# COMMAND ----------

# DBTITLE 1,Sync RAW rows into LAKE (append-only, dedup by identity key)
# ── RAW → LAKE sync ──────────────────────────────────────────────────────────
# Mirrors the production append-only pattern: each monthly load is a distinct
# snapshot identified by (profileUrn, contentName, firstEngagedAt, assetType,
# lastEngagedAt, aud_load_dts).  Only rows whose identity key is absent from
# LAKE are inserted — existing rows are never modified or deleted.
# ──────────────────────────────────────────────────────────────────────────────
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark import StorageLevel

_RAW_TABLE = "corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports"
_LAKE_TABLE = "corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports"

_IDENTITY_COLUMNS = [
    "profileUrn", "contentName", "firstEngagedAt",
    "assetType", "lastEngagedAt", "aud_load_dts",
]


def _align_to_table(df, table_name):
    """Cast and reorder source columns to match the target table schema."""
    target_schema = spark.table(table_name).schema
    aligned = df
    for field in target_schema.fields:
        if field.name not in aligned.columns:
            aligned = aligned.withColumn(field.name, F.lit(None).cast(field.dataType))
        else:
            aligned = aligned.withColumn(field.name, F.col(field.name).cast(field.dataType))
    return aligned.select(*[field.name for field in target_schema.fields])


def _add_identity_hash(df, identity_columns):
    """Compute a SHA-256 hash over the identity columns (NULL-safe)."""
    return df.withColumn(
        "_id_hash",
        F.sha2(
            F.concat_ws(
                "||",
                *[F.coalesce(F.col(c).cast("string"), F.lit("<NULL>"))
                  for c in identity_columns],
            ),
            256,
        ),
    )


def _insert_missing_rows(source_df, target_table, identity_columns):
    """Insert rows from source that don't exist in target (by identity hash)."""
    target_columns = spark.table(target_table).columns

    source_h = (
        _add_identity_hash(source_df, identity_columns)
        .dropDuplicates(["_id_hash"])
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    target_h = (
        _add_identity_hash(spark.table(target_table), identity_columns)
        .select("_id_hash")
        .distinct()
    )
    missing = (
        source_h.join(target_h, on="_id_hash", how="left_anti")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    source_count = source_h.count()
    inserted_count = missing.count()

    if inserted_count:
        missing.select(*target_columns).write.mode("append").insertInto(target_table)

    source_h.unpersist()
    missing.unpersist()
    return source_count, inserted_count


# ── Execute sync ──────────────────────────────────────────────────────────────
try:
    raw_aligned = _align_to_table(spark.table(_RAW_TABLE), _LAKE_TABLE)
    src_count, ins_count = _insert_missing_rows(
        raw_aligned, _LAKE_TABLE, _IDENTITY_COLUMNS,
    )
    print(
        f"RAW → LAKE sync complete: {ins_count:,} rows inserted "
        f"(out of {src_count:,} distinct identity keys in RAW)"
    )
    step_control_log(
        f"RAW to LAKE sync: {ins_count} rows inserted out of {src_count} identity keys"
    )
except Exception as e:
    print(f"RAW → LAKE sync failed: {e}")
    step_control_log(f"RAW to LAKE sync failed: {str(e)[:500]}")
    raise

# COMMAND ----------

course_path = """
s3://tpc-aws-ted-prd-edpp-raw-corp-us-east-1/
corp_us_raw/DDTLearningAnalyticsHub/
corp_dd_learning_linkedinlearning_activity_raw_v2/
run_id=20260828T013517_837a0eaf/
assetType=COURSE/
""".replace("\n", "")

df_course = spark.read.json(course_path)

display(df_course)

# COMMAND ----------


df =  spark.read.format("parquet").load("s3://tpc-aws-ted-prd-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/LinkedInLearning_activityreports_API_Internal.parquet")
df.display()

# COMMAND ----------

df = spark.table(
    "corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports"
)

df.groupBy("assetType").count().display()

# COMMAND ----------

table_name = (
    "corp_us_lake."
    "Corp_DD_Learning_LinkedInLearning_ActivityReports"
)

detail = spark.sql(f"DESCRIBE DETAIL {table_name}")

display(
    detail.select(
        "format",
        "location",
        "partitionColumns"
    )
)

# COMMAND ----------

df = (
    spark.read
    .format("delta")
    .load(
        "s3://tpc-aws-ted-prd-edpp-lake-corp-us-east-1/corp_us_lake/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports"
    )
)
df.display()

# COMMAND ----------

from pyspark.sql import functions as F


def load_activity_raw_run(
    run_id,
    s3_bucket,
    asset_types=("COURSE", "LEARNING_PATH")
):
    """
    Load one historical API raw run without calling LinkedIn again.
    """

    dfs = []

    for asset_type in asset_types:

        path = (
            f"s3://{s3_bucket}/"
            "corp_us_raw/DDTLearningAnalyticsHub/"
            "corp_dd_learning_linkedinlearning_activity_raw_v2/"
            f"run_id={run_id}/"
            f"assetType={asset_type}/"
        )

        print(f"Reading {asset_type}: {path}")

        try:
            df = (
                spark.read
                .option("recursiveFileLookup", "true")
                .json(path)
            )

            count = df.count()

            print(
                f"{asset_type}: {count:,} raw API records"
            )

            if count > 0:
                dfs.append(df)

        except Exception as e:
            print(
                f"Could not read {asset_type}: {e}"
            )

    if not dfs:
        raise ValueError(
            f"No data found for run_id={run_id}"
        )

    result = dfs[0]

    for df in dfs[1:]:
        result = result.unionByName(
            df,
            allowMissingColumns=True
        )

    return result