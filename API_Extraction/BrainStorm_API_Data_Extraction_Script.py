# Databricks notebook source
# MAGIC %md
# MAGIC # BrainStorm API Data Extraction (API → S3 Raw)
# MAGIC
# MAGIC Pulls learning data from the BrainStorm platform API and lands it as a single Parquet file in the
# MAGIC S3 raw zone (plus a timestamped archive copy), following the same CDP framework contract as the other
# MAGIC `API_Extraction` notebooks (widgets in → `return_dict` out via `dbutils.notebook.exit`).
# MAGIC
# MAGIC **Values marked `DUMMY` are placeholders** for details not yet known (auth scheme, account id, users endpoint,
# MAGIC response field names, secret ARN, bucket). Replace them in the *Configuration* cell / Secrets Manager before go-live.
# MAGIC Any mapped target column whose source field is absent from the API response is filled with `UNKNOWN`.
# MAGIC
# MAGIC | Entity | BrainStorm endpoint | Use |
# MAGIC |---|---|---|
# MAGIC | `BrainStorm` | `api/reports/v3/users/interaction/details` (activityType `Flows Started` / `Flows Completed`) | Flow completion (started / in progress); courses completed = `Activity_Type = 'Flows Completed'` |
# MAGIC | `BrainStormCourses` | `api/v4/flows` | Flow catalogue + duration (seconds of content viewed) |
# MAGIC | `BrainStormContent` | `api/content` (one call per `contentType`) | Asset catalogue + duration (seconds of content viewed) |
# MAGIC | `BrainStormUsers` | `DUMMY` - not provided yet | User attributes |
# MAGIC
# MAGIC | Widget | Purpose | Default (dummy) |
# MAGIC |---|---|---|
# MAGIC | `s3_bucket` | Raw-zone bucket | `DUMMY-S3-RAW-BUCKET` |
# MAGIC | `folder_location` | Landing prefix (must end with `/`) | `corp_us_raw/DDTLearningAnalyticsHub/BrainStorm/<entity>/` |
# MAGIC | `archive_location` | Archive prefix | `corp_us_raw/DDTLearningAnalyticsHub/archive/BrainStorm/` |
# MAGIC | `entity_name` | One of `BrainStorm`, `BrainStormUsers`, `BrainStormCourses`, `BrainStormContent` | `BrainStorm` |
# MAGIC | `batch_name` / `App_Id` | CDP batch metadata | dummy batch / `CORP-DATA-DIGITAL` |
# MAGIC | `secrets_arn` | AWS Secrets Manager ARN | dummy ARN |
# MAGIC | `use_mock_api` | `true` = generate dummy records instead of calling the API | `false` |
# MAGIC | `trigger_layer_processing` | `true` = after landing, run the raw → lake → hub → mart load (skipped in mock mode) | `true` |
# MAGIC | `layer_processing_notebook` | Notebook that performs the layer load | `../Lake_Processing/BrainStorm_Raw_To_Lake_Hub_Mart` |
# MAGIC
# MAGIC **Expected secret JSON** (keys not present fall back to dummy values):
# MAGIC `{"base_url": "https://api.brainstorminc.com/", "account_id": "...", "auth_type": "api_key|oauth2", "api_key": "...", "api_key_header": "...",
# MAGIC "token_url": "...", "client_id": "...", "client_secret": "...", "scope": "..."}`

# COMMAND ----------

import json
import time
from datetime import datetime, timedelta

import boto3
import requests
from pyspark.sql.functions import col, lit
from pyspark.sql.types import StringType, StructField, StructType

# COMMAND ----------

#Maintains The Each Step Of The Main Pipeline Execution Used For Logging (Optional)
message = ''
def step_control_log(log):
    global message
    message += "\n" + log.replace("'", "")

# COMMAND ----------

#Default Dictionary To Be Returned To The CDP Wrapper Notebook
return_dict = {
              "source_layer": "",
              "target_layer": "",
              "source_object_location": "",
              "source_object_name": "",
              "target_object_location": "",
              "target_object_name": "",
              "source_count": 0,
              "target_count": 0,
              "error_msg": "No Error",
              "message": ""
            }

# COMMAND ----------

# DBTITLE 1,Configuration (replace DUMMY values before go-live)
DUMMY_MARKER = "DUMMY"
UNKNOWN_FILL_VALUE = "UNKNOWN"

DUMMY_DEFAULTS = {
    "base_url": "https://api.brainstorminc.com/",
    "account_id": "DUMMY_ACCOUNT_ID",
    "auth_type": "api_key",
    "api_key": "DUMMY_API_KEY",
    "api_key_header": "DUMMY-Api-Key-Header",
    "token_url": "https://DUMMY-brainstorm-auth.example.com/oauth/token",
    "client_id": "DUMMY_CLIENT_ID",
    "client_secret": "DUMMY_CLIENT_SECRET",
    "scope": "DUMMY_SCOPE",
}

# Incremental-load settings
LAKE_TABLE = "corp_us_lake.corp_dd_learning_brainstorm"
DEFAULT_START_DATE = datetime(2026, 1, 1).date()
DATE_WINDOW_DAYS = 90
API_DATE_FORMAT = "%Y-%m-%d"

# Offset pagination (BrainStorm uses top/skip)
TOP_PARAM = "top"
SKIP_PARAM = "skip"
DEFAULT_PAGE_SIZE = 1000
MAX_PAGES = 10000

# Keys tried (in order) when a response is a wrapped object and no records_key is configured
RECORDS_KEY_CANDIDATES = ["items", "data", "results", "value", "records"]

INTERACTION_ACTIVITY_TYPES = ["Flows Started", "Flows Completed"]

# All activity types supported by the interaction details endpoint (add to INTERACTION_ACTIVITY_TYPES as needed)
ALL_INTERACTION_ACTIVITY_TYPES = [
    "PDFs Completed", "Videos Started", "Videos Completed", "Flows Started", "Flows Completed",
    "Events Registered", "Events Attended", "Surveys Completed", "Emails Opened", "Emails Clicked",
    "Links Clicked", "Messages Clicked", "Embedded Videos Started", "Embedded Videos Completed",
    "SCORM Completed", "SCORM Started",
]

CONTENT_TYPES = ["externalevent", "video", "pdf", "survey", "link", "scorm", "email", "Message", "assessment"]

# HTTP retry settings
REQUEST_TIMEOUT_SECONDS = 120
MAX_RETRIES = 5
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}

# Per-entity endpoint + response mapping. "columns" maps TARGET column -> SOURCE field in the API response.
# Target names follow the conventions used by the other learning sources (Email, Course_Name, Date_Completed, ...).
# "fan_out" calls the endpoint once per value of a query parameter and stamps that value onto each record
# under "record_field" so the results can be told apart after they are combined.
# "account_param" sends the BrainStorm account id (secret key "account_id") on each request.
# Response field names (the right-hand side of "columns") are still assumed and need confirming against a real response.
ENTITY_CONFIG = {
    # Flow completion (started / in progress / completed). Courses completed = Activity_Type 'Flows Completed'.
    "BrainStorm": {
        "endpoint": "api/reports/v3/users/interaction/details",
        "incremental": True,
        "from_param": "dateFrom",
        "to_param": "dateTo",
        "paginated": True,
        "page_size": 1000,
        "records_key": None,
        "account_param": "accounts",
        "static_params": {"includeMyData": "true", "type": "account", "sortOrder": "desc"},
        "fan_out": {"param": "activityType", "values": INTERACTION_ACTIVITY_TYPES, "record_field": "requestActivityType"},
        "columns": {
            "Activity_Type": "requestActivityType",
            "Activity_Id": "activityId",
            "User_Id": "userId",
            "First_Name": "firstName",
            "Last_Name": "lastName",
            "Email": "email",
            "Department": "department",
            "Job_Title": "jobTitle",
            "Country": "country",
            "Course_Id": "courseId",
            "Course_Name": "courseTitle",
            "Content_Type": "contentType",
            "Category_Name": "category",
            "Duration": "duration",
            "Date_Started": "dateStarted",
            "Date_Completed": "dateCompleted",
            "Percentage_Complete": "percentComplete",
            "Status": "status",
            "Url": "url",
        },
    },
    # No users endpoint has been provided yet
    "BrainStormUsers": {
        "endpoint": "DUMMY/v1/users",
        "incremental": False,
        "paginated": True,
        "records_key": None,
        "columns": {
            "User_Id": "userId",
            "First_Name": "firstName",
            "Last_Name": "lastName",
            "Email": "email",
            "Department": "department",
            "Job_Title": "jobTitle",
            "Country": "country",
            "Status": "status",
            "Created_On": "createdOn",
        },
    },
    # Flow catalogue - source of flow duration for "seconds of content viewed"
    "BrainStormCourses": {
        "endpoint": "api/v4/flows",
        "incremental": False,
        "paginated": True,
        "page_size": 10000,
        "records_key": None,
        "static_params": {"showPurchased": "true"},
        "columns": {
            "Course_Id": "id",
            "Course_Name": "title",
            "Description": "description",
            "Content_Type": "contentType",
            "Category_Name": "category",
            "Duration": "duration",
            "Language": "language",
            "Url": "url",
        },
    },
    # Asset catalogue (videos, PDFs, SCORM, ...) - source of asset duration for "seconds of content viewed"
    "BrainStormContent": {
        "endpoint": "api/content",
        "incremental": False,
        "paginated": True,
        "page_size": 1000,
        "records_key": None,
        "static_params": {"sortBy": "DateCreated", "sortOrder": "desc", "showPurchased": "true"},
        "fan_out": {"param": "contentType", "values": CONTENT_TYPES, "record_field": "requestContentType"},
        "columns": {
            "Content_Id": "id",
            "Content_Name": "title",
            "Content_Type": "requestContentType",
            "Description": "description",
            "Category_Name": "category",
            "Duration": "duration",
            "Language": "language",
            "Url": "url",
            "Date_Created": "dateCreated",
        },
    },
}

# COMMAND ----------

"""notebook parameters"""
try:
    dbutils.widgets.text("s3_bucket", "DUMMY-S3-RAW-BUCKET")
    dbutils.widgets.text("folder_location", "corp_us_raw/DDTLearningAnalyticsHub/BrainStorm/BrainStorm/")
    dbutils.widgets.text("archive_location", "corp_us_raw/DDTLearningAnalyticsHub/archive/BrainStorm/")
    dbutils.widgets.text("entity_name", "BrainStorm")
    dbutils.widgets.text("batch_name", "CDP-CORP-DATA-DIGITAL-LEARNING-BRAINSTORM-API-INGESTION-DUMMY")
    dbutils.widgets.text("App_Id", "CORP-DATA-DIGITAL")
    dbutils.widgets.text("secrets_arn", "arn:aws:secretsmanager:us-east-1:000000000000:secret:DUMMY-BRAINSTORM-SECRETMANAGER-XXXXXX")
    dbutils.widgets.text("use_mock_api", "false")
    dbutils.widgets.text("trigger_layer_processing", "true")
    dbutils.widgets.text("layer_processing_notebook", "../Lake_Processing/BrainStorm_Raw_To_Lake_Hub_Mart")

    s3_bucket = dbutils.widgets.get('s3_bucket').strip()
    folder_location = dbutils.widgets.get('folder_location').strip()
    folder_location = folder_location if folder_location.endswith("/") else folder_location + "/"
    archive_location = dbutils.widgets.get('archive_location').strip()
    entity_name = dbutils.widgets.get('entity_name').strip()
    batch_name = dbutils.widgets.get('batch_name').strip()
    app_id = dbutils.widgets.get('App_Id').strip()
    secrets_arn = dbutils.widgets.get('secrets_arn').replace("'", "").strip()
    use_mock_api = dbutils.widgets.get('use_mock_api').strip().lower() == "true"
    trigger_layer_processing = dbutils.widgets.get('trigger_layer_processing').strip().lower() == "true"
    layer_processing_notebook = dbutils.widgets.get('layer_processing_notebook').strip()

    step_control_log("s3_bucket is: " + s3_bucket)
    step_control_log("folder_location is: " + folder_location)
    step_control_log("archive_location is: " + archive_location)
    step_control_log("entity_name is: " + entity_name)
    step_control_log("batch_name is: " + batch_name)
    step_control_log("app_id is: " + app_id)
    step_control_log("secrets_arn is: " + secrets_arn)
    step_control_log("use_mock_api is: " + str(use_mock_api))
    step_control_log("trigger_layer_processing is: " + str(trigger_layer_processing))

    if entity_name not in ENTITY_CONFIG:
        raise ValueError(f"Unsupported entity_name '{entity_name}'. Expected one of {list(ENTITY_CONFIG)}")

except Exception as e:
    step_control_log("Error while reading the notebook parameters:" + str(e))
    raise e

# COMMAND ----------

"""creating the boto3 resource and client"""
try:
    s3_resource = boto3.resource('s3')
    s3_client = s3_resource.meta.client
except Exception as e:
    step_control_log("Error while creating S3 client and resource:" + str(e))
    raise e

# COMMAND ----------

"""secret manager code to get values using secret arn (dummy values used for any missing key)"""
secval = {}
try:
    if use_mock_api:
        step_control_log("Mock mode enabled - skipping Secrets Manager lookup")
    else:
        session = boto3.session.Session()
        client = session.client(service_name='secretsmanager', region_name='us-east-1')
        get_secret_value_response = client.get_secret_value(SecretId=secrets_arn)
        secval = json.loads(get_secret_value_response['SecretString'])
        step_control_log("Secrets obtained from secret manager")
except Exception as e:
    step_control_log("Error while reading the values from secret manager:" + str(e))
    raise e

def get_secret_setting(key):
    """Return the secret value for key, falling back to the dummy default (logged) when absent."""
    value = secval.get(key)
    if value in (None, ""):
        step_control_log(f"Secret key '{key}' not found - using dummy value")
        return DUMMY_DEFAULTS[key]
    return value

base_url = get_secret_setting("base_url")
base_url = base_url if base_url.endswith("/") else base_url + "/"
auth_type = get_secret_setting("auth_type").lower()

# COMMAND ----------

def ensure_not_dummy(name, value):
    """Fail fast with a clear message instead of calling the API with a placeholder value."""
    if DUMMY_MARKER in str(value):
        raise ValueError(
            f"'{name}' is still a dummy placeholder ({value}). Update the secret / ENTITY_CONFIG, "
            "or run with use_mock_api=true."
        )

_oauth_token = None

def get_oauth_token():
    """Get (and cache) an OAuth2 client-credentials access token."""
    global _oauth_token
    if _oauth_token:
        return _oauth_token

    token_url = get_secret_setting("token_url")
    ensure_not_dummy("token_url", token_url)
    payload = {
        "grant_type": "client_credentials",
        "client_id": get_secret_setting("client_id"),
        "client_secret": get_secret_setting("client_secret"),
        "scope": get_secret_setting("scope"),
    }
    response = requests.post(token_url, data=payload, timeout=REQUEST_TIMEOUT_SECONDS)
    step_control_log("Token endpoint response code: " + str(response.status_code))
    if response.status_code != 200:
        raise ValueError("Unable to generate BrainStorm access token. Please check the client credentials!")

    _oauth_token = response.json()["access_token"]
    return _oauth_token

def build_headers():
    """Build request headers for the configured auth scheme."""
    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    if auth_type == "oauth2":
        headers["Authorization"] = f"Bearer {get_oauth_token()}"
    else:
        api_key = get_secret_setting("api_key")
        ensure_not_dummy("api_key", api_key)
        headers[get_secret_setting("api_key_header")] = api_key
    return headers

# COMMAND ----------

def get_api_response(url, params=None):
    """GET a BrainStorm API URL with retry/backoff on throttling and transient server errors."""
    headers = build_headers()
    for attempt in range(1, MAX_RETRIES + 1):
        response = requests.get(url, headers=headers, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
        step_control_log(f"GET {url} params={params} -> {response.status_code} (attempt {attempt})")

        if response.status_code == 200:
            return response.json() if response.text else []

        if response.status_code in (401, 403):
            raise ValueError("Unauthorized Access. Client authentication failed. Please check the client credentials!")

        if response.status_code in RETRYABLE_STATUS_CODES and attempt < MAX_RETRIES:
            wait_seconds = int(response.headers.get("Retry-After", 2 ** attempt))
            time.sleep(wait_seconds)
            continue

        raise ValueError(f"Error fetching data from BrainStorm API ({response.status_code}): {url}")

def extract_records(payload, records_key):
    """Pull the list of records out of a response that is either a list or a wrapped object."""
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        if records_key:
            return payload.get(records_key) or []
        for key in RECORDS_KEY_CANDIDATES:
            if isinstance(payload.get(key), list):
                return payload[key]
        return [payload]
    return []

def fetch_records(entity_cfg, extra_params=None):
    """Fetch all records for one endpoint call, following top/skip offset pagination when enabled."""
    url = base_url + entity_cfg["endpoint"].lstrip("/")
    params = dict(entity_cfg.get("static_params") or {})
    params.update(extra_params or {})

    if not entity_cfg.get("paginated"):
        return extract_records(get_api_response(url, params), entity_cfg.get("records_key"))

    page_size = entity_cfg.get("page_size", DEFAULT_PAGE_SIZE)
    records = []
    for page in range(MAX_PAGES):
        params.update({TOP_PARAM: page_size, SKIP_PARAM: page * page_size})
        page_records = extract_records(get_api_response(url, params), entity_cfg.get("records_key"))
        records.extend(page_records)
        if len(page_records) < page_size:
            break
    else:
        step_control_log(f"MAX_PAGES ({MAX_PAGES}) reached for {url} - results may be truncated")

    return records

def fetch_fan_out(entity_cfg, extra_params=None):
    """Call the endpoint once per fan-out value (e.g. activityType / contentType), tagging each record with it."""
    fan_out = entity_cfg.get("fan_out")
    if not fan_out:
        return fetch_records(entity_cfg, extra_params)

    records = []
    for value in fan_out["values"]:
        params = dict(extra_params or {})
        params[fan_out["param"]] = value
        batch = fetch_records(entity_cfg, params)
        for record in batch:
            if isinstance(record, dict):
                record[fan_out["record_field"]] = value
        step_control_log(f"{fan_out['param']}={value}: {len(batch)} records")
        records.extend(batch)
    return records

# COMMAND ----------

def get_date_windows():
    """Build [from, to] windows from the lake table's latest Date_Completed (minus 1 day overlap) to today."""
    try:
        res = spark.sql(f"SELECT MAX(TO_DATE(LEFT(TRIM(Date_Completed), 10))) AS max_dt FROM {LAKE_TABLE}")
        max_dt = res.collect()[0].max_dt
    except Exception as e:
        step_control_log(f"Could not read {LAKE_TABLE} (it may not exist yet): {str(e)[:200]}")
        max_dt = None

    start_date = (max_dt - timedelta(days=1)) if max_dt else DEFAULT_START_DATE
    end_date = datetime.utcnow().date()
    step_control_log(f"Incremental load window: {start_date} to {end_date}")

    windows = []
    while start_date <= end_date:
        window_end = min(start_date + timedelta(days=DATE_WINDOW_DAYS), end_date)
        windows.append((start_date.strftime(API_DATE_FORMAT), window_end.strftime(API_DATE_FORMAT)))
        start_date = window_end + timedelta(days=1)
    return windows

def generate_mock_records(entity_cfg, record_count=5):
    """Generate dummy API records shaped like the configured source fields (used when use_mock_api=true)."""
    today = datetime.utcnow().strftime(API_DATE_FORMAT)
    records = []
    for i in range(1, record_count + 1):
        record = {}
        for source_field in entity_cfg["columns"].values():
            field = source_field.lower()
            if "email" in field:
                record[source_field] = f"dummy.user{i}@example.com"
            elif "percent" in field:
                record[source_field] = 100
            elif "duration" in field:
                record[source_field] = 0.5 * i
            elif "date" in field or field.endswith("on"):
                record[source_field] = today
            else:
                record[source_field] = f"DUMMY_{source_field}_{i}"
        records.append(record)
    return records

def get_entity_data(entity_cfg):
    """Return raw records for the entity from the API (or mock generator)."""
    if use_mock_api:
        step_control_log("Generating mock records")
        return generate_mock_records(entity_cfg)

    ensure_not_dummy("base_url", base_url)
    ensure_not_dummy("endpoint", entity_cfg["endpoint"])

    base_params = {}
    if entity_cfg.get("account_param"):
        account_id = str(get_secret_setting("account_id"))
        ensure_not_dummy("account_id", account_id)
        base_params[entity_cfg["account_param"]] = account_id

    if not entity_cfg.get("incremental"):
        return fetch_fan_out(entity_cfg, base_params)

    records = []
    for from_date, to_date in get_date_windows():
        window_params = dict(base_params)
        window_params.update({entity_cfg["from_param"]: from_date, entity_cfg["to_param"]: to_date})
        records.extend(fetch_fan_out(entity_cfg, window_params))
    return records

# COMMAND ----------

def create_df(records):
    """Create an all-string DataFrame from a list of dicts, using the union of keys across all records."""
    columns = []
    for record in records:
        for key in record:
            if key not in columns:
                columns.append(key)

    def to_str(value):
        if value is None:
            return None
        if isinstance(value, (dict, list)):
            return json.dumps(value)
        return str(value)

    rows = [tuple(to_str(record.get(c)) for c in columns) for record in records]
    schema = StructType([StructField(c, StringType(), nullable=True) for c in columns])
    return spark.createDataFrame(rows, schema=schema)

def apply_column_mapping(df, column_map):
    """Select/rename mapped columns; fill any target whose source field is missing with UNKNOWN_FILL_VALUE."""
    selected = []
    for target, source in column_map.items():
        if source in df.columns:
            selected.append(col(source).alias(target))
        else:
            step_control_log(f"Source field '{source}' not in API response - '{target}' set to '{UNKNOWN_FILL_VALUE}'")
            selected.append(lit(UNKNOWN_FILL_VALUE).cast(StringType()).alias(target))
    return df.select(*selected)

# COMMAND ----------

def get_batch_load_wid():
    """Look up the in-progress CDP batch run id (same approach as the other extraction notebooks)."""
    for candidate_app_id in [app_id, 'CORP-DATA-DIGITAL', 'APMS-10137|AppSrvc-EDBCorp-GLBL']:
        try:
            query = (
                "SELECT Batch_Run_Id||'-12345' Batch_Run_Id FROM eds_us_lake_cdp.cdp_batch_log "
                "WHERE Batch_Status = 'IN PROGRESS' AND Batch_Id IN (SELECT batch_id FROM eds_us_lake_cdp.batch_metadata "
                f"WHERE batch_name = '{batch_name}' AND app_id = '{candidate_app_id}')"
            )
            row = spark.sql(query).first()
            if row:
                return row[0], candidate_app_id
        except Exception as e:
            step_control_log(f"Batch lookup failed for app_id {candidate_app_id}: {str(e)[:200]}")
    return 'First time', app_id

def archive_file(bucket_name, key, destination):
    """Copy the landed file to the archive location."""
    try:
        step_control_log("destination path is: " + destination)
        s3_resource.Object(bucket_name, destination).copy_from(CopySource={'Bucket': bucket_name, 'Key': key})
        step_control_log("Archive is success")
    except Exception as e:
        step_control_log("Error occurred while archiving the file:" + str(e))
        raise e
    return True

def write_single_parquet(df, file_name):
    """Write df as one Parquet file named file_name under folder_location, removing Spark side files."""
    s3_path = "s3://" + s3_bucket + "/" + folder_location
    step_control_log("s3 path used for writing is: " + s3_path)
    df.repartition(1).write.mode("overwrite").parquet(s3_path)
    step_control_log("parquet write successful")

    objs = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=folder_location, Delimiter="/")
    new_key = folder_location + file_name
    for obj in objs.get('Contents', []):
        key = obj['Key']
        if key == new_key:
            continue
        if key.endswith('.parquet'):
            step_control_log("renaming parquet file " + key + " to " + new_key)
            s3_client.copy_object(Bucket=s3_bucket, CopySource={"Bucket": s3_bucket, "Key": key}, Key=new_key)
        s3_client.delete_object(Bucket=s3_bucket, Key=key)
        step_control_log("deleted: " + key)

    return s3_path, new_key

# COMMAND ----------

def main():
    entity_cfg = ENTITY_CONFIG[entity_name]

    records = get_entity_data(entity_cfg)
    step_control_log(f"Records obtained for {entity_name}: {len(records)}")
    return_dict.update({
        "source_layer": "API",
        "target_layer": "RAW",
        "source_object_location": base_url + entity_cfg["endpoint"].lstrip("/"),
        "source_object_name": entity_name,
        "source_count": len(records),
    })

    if not records:
        step_control_log("No records obtained from the API")
        return

    df = apply_column_mapping(create_df(records), entity_cfg["columns"]).distinct()

    aud_batch_load_wid, aud_app_id = get_batch_load_wid()
    step_control_log("batch_id is: " + str(aud_batch_load_wid))

    session_time_stamp = datetime.utcnow()
    file_name = entity_name + "_API_Internal.parquet"

    updated_df = df.withColumn("aud_batch_load_wid", lit(aud_batch_load_wid)) \
                   .withColumn("aud_file_nm", lit(file_name)) \
                   .withColumn("aud_load_dts", lit(str(session_time_stamp))) \
                   .withColumn("aud_row_status_ind", lit('0')) \
                   .withColumn("aud_src_sys_id", lit(aud_app_id)) \
                   .withColumn("aud_upd_dts", lit(str(session_time_stamp))) \
                   .cache()
    target_count = updated_df.count()
    step_control_log("Record count in final dataframe: " + str(target_count))

    s3_path, new_key = write_single_parquet(updated_df, file_name)
    updated_df.unpersist()

    archive_file_name = entity_name + "_API_Internal_" + session_time_stamp.strftime('%Y%m%d%H%M%S') + ".parquet"
    archive_s3_key = archive_location + archive_file_name if archive_location.endswith("/") else archive_location + '/' + archive_file_name
    if archive_file(s3_bucket, new_key, archive_s3_key):
        step_control_log("file archived!")

    return_dict.update({
        "target_object_location": s3_path,
        "target_object_name": file_name,
        "target_count": target_count,
    })

    run_layer_processing()

def run_layer_processing():
    """Load the landed file into the lake/hub/mart layers via the BrainStorm layer notebook."""
    if not trigger_layer_processing:
        step_control_log("Layer processing not triggered (trigger_layer_processing=false)")
        return
    if use_mock_api:
        step_control_log("Mock mode - layer processing skipped so dummy records never reach the lake/hub/mart")
        return

    step_control_log("Triggering layer processing notebook: " + layer_processing_notebook)
    result = dbutils.notebook.run(layer_processing_notebook, 3600, {
        "s3_bucket": s3_bucket,
        "folder_location": folder_location,
        "entity_name": entity_name,
        "batch_name": batch_name,
        "App_Id": app_id,
    })
    child = json.loads(result) if result else {}
    step_control_log("Layer processing result: " + str({k: v for k, v in child.items() if k != "message"}))
    if child.get("error_msg", "No Error") != "No Error":
        raise ValueError("Layer processing failed: " + child["error_msg"])

# COMMAND ----------

try:
    main()

except Exception as e:
    #Any Error In The User's Code Will Execute This Block And Updating The Default error_msg Value In The Dictionary
    print(e)
    step_control_log("Exception came, the error is :" + str(e))
    return_dict.update({"error_msg": str(e)})

finally:
    #The Notebook Exit Command Will Exit Once The User's Code Is Executed And It Returns The User-Updated Dictionary In String Format
    return_dict.update({"message": message})
    dbutils.notebook.exit(json.dumps(return_dict))
