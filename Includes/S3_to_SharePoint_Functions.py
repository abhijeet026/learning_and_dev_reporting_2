# Databricks notebook source
# DBTITLE 1,S3 to SharePoint Functions
# MAGIC %md
# MAGIC # S3 to SharePoint Functions
# MAGIC
# MAGIC Reusable function library extracted from CDP-CORP-DATA-DIGITAL-LEARNING-S3-TO-SP. Contains all SharePoint Graph API authentication, file archiving, upload, and S3-to-SharePoint transfer logic.

# COMMAND ----------

# DBTITLE 1,Install dependencies
# MAGIC %pip install pandas xlsxwriter --quiet

# COMMAND ----------

# DBTITLE 1,Imports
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

# DBTITLE 1,Utility functions
# ============================================================
# UTILITY FUNCTIONS
# ============================================================

def escape_single_quotes(text):
    """Escape single quotes in a text by doubling them."""
    return re.sub("'", "''", text)

def remove_double_quotes(text):
    """Remove double quotes from a text."""
    return re.sub('"', '', text)

def step_control_log(log: str) -> None:
    """
    Log a message with a timestamp and append it to a global message variable.
    
    Parameters:
    log (str): The log message to be recorded.
    
    Returns:
    None
    """
    global message
    
    escaped_log = escape_single_quotes(log)
    processed_log = remove_double_quotes(escaped_log)
    tstamp = datetime.now(timezone.utc).isoformat(sep=" ", timespec='milliseconds')
    output_log = f"{tstamp} - {processed_log}"
    print(output_log)
    message += output_log + '\n'

def get_credentials(p_secret_name, p_region_name):
    """Retrieve credentials from AWS Secrets Manager.
    
    Parameters:
    p_secret_name (str): The AWS Secrets Manager secret ARN or name.
    p_region_name (str): The AWS region.
    
    Returns:
    dict: Parsed credentials from the secret.
    """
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

# DBTITLE 1,SharePoint Graph API functions
# ============================================================
# SHAREPOINT GRAPH API FUNCTIONS
# ============================================================

def authenticate(secrets_dict: dict) -> str:
    """Authenticate to SharePoint via Microsoft Graph API using client credentials.
    
    Parameters:
    secrets_dict (dict): Contains tenant_id, client_id, client_secret.
    
    Returns:
    str: OAuth2 access token.
    """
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

def archive_existing_files(token: str, secrets_dict: dict, source_folder: str, archive_folder: str) -> None:
    """
    Move existing files from the source SharePoint folder to the Archive subfolder.
    Files are renamed with a timestamp suffix to avoid collisions.
    """
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/json'
    }

    list_url = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives/{secrets_dict["drive_id"]}/root:/{source_folder}:/children'
    try:
        response = requests.get(list_url, headers=headers)
        response.raise_for_status()
        items = response.json().get('value', [])
    except requests.exceptions.HTTPError as e:
        step_control_log(f"Warning: Could not list files in {source_folder}. It may be empty or not exist yet. Error: {e}")
        return

    if not items:
        step_control_log("No existing files found to archive.")
        return

    timestamp = datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')

    for item in items:
        if 'folder' in item:
            continue

        item_id = item['id']
        item_name = item['name']
        name_parts = item_name.rsplit('.', 1)
        if len(name_parts) == 2:
            archived_name = f"{name_parts[0]}_{timestamp}.{name_parts[1]}"
        else:
            archived_name = f"{item_name}_{timestamp}"

        move_url = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives/{secrets_dict["drive_id"]}/items/{item_id}'
        move_body = {
            'parentReference': {
                'path': f'/drives/{secrets_dict["drive_id"]}/root:/{archive_folder}'
            },
            'name': archived_name
        }

        try:
            move_response = requests.patch(move_url, headers=headers, json=move_body)
            move_response.raise_for_status()
            step_control_log(f"Archived: {item_name} -> {archive_folder}/{archived_name}")
        except requests.exceptions.HTTPError as e:
            step_control_log(f"Failed to archive {item_name}: {e}")
            raise e

def get_file_metadata_by_name(token: str, secrets_dict: dict, folder_path: str, target_file_name: str):
    """
    Get SharePoint file metadata by file name inside a folder.
    Returns the item metadata if found, otherwise None.
    """
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/json'
    }

    list_url = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives/{secrets_dict["drive_id"]}/root:/{folder_path}:/children'

    try:
        response = requests.get(list_url, headers=headers)
        response.raise_for_status()
        items = response.json().get('value', [])

        for item in items:
            if 'folder' not in item and item.get('name') == target_file_name:
                return item
        return None
    except requests.exceptions.HTTPError as e:
        raise e

def append_to_existing_excel(token: str, secrets_dict: dict, input_data_df: pd.DataFrame, target_file_name: str, folder_path: str = None) -> bool:
    """
    Append data to an existing Excel file in SharePoint.
    If the file does not exist, create it.
    """
    upload_folder = folder_path if folder_path else target_sp_folder
    existing_file = get_file_metadata_by_name(token, secrets_dict, upload_folder, target_file_name)

    if existing_file:
        step_control_log(f"Existing file found in {upload_folder}: {target_file_name}. Appending new rows.")
        existing_content = get_item_content(token, secrets_dict, existing_file['id'])
        existing_df = pd.read_excel(io.BytesIO(existing_content))
        combined_df = pd.concat([existing_df, input_data_df], ignore_index=True)
        step_control_log(f"Existing rows: {len(existing_df)}, new rows: {len(input_data_df)}, combined rows: {len(combined_df)}")
        return upload_file(token, secrets_dict, combined_df, target_file_name, folder_path=upload_folder)
    else:
        step_control_log(f"No existing file found in {upload_folder}: {target_file_name}. Creating new file.")
        return upload_file(token, secrets_dict, input_data_df, target_file_name, folder_path=upload_folder)

def upload_file(token: str, secrets_dict: dict, input_data_df: pd.DataFrame, target_file_name: str, folder_path: str = None) -> bool:
    """
    Write a file to a SharePoint library from a pandas DataFrame.
    Formats the output as an Excel Table with auto-fitted column widths.
    
    Parameters:
    folder_path (str): SharePoint folder path where the file will be uploaded.
                       Defaults to target_sp_folder if not provided.
    """
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/octet-stream'
        }

    upload_folder = folder_path if folder_path else target_sp_folder
    URL = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives/{secrets_dict["drive_id"]}/items/root:/{upload_folder}/{target_file_name}:/content'

    try:
        buffer = io.BytesIO()
        with pd.ExcelWriter(buffer, engine='xlsxwriter') as writer:
            input_data_df.to_excel(writer, sheet_name='Sheet1', index=False)

            workbook = writer.book
            worksheet = writer.sheets['Sheet1']

            (max_row, max_col) = input_data_df.shape

            if max_row > 0:
                worksheet.add_table(0, 0, max_row, max_col - 1, {
                    'columns': [{'header': col} for col in input_data_df.columns],
                    'style': 'Table Style Medium 9'
                })

            for col_idx, col in enumerate(input_data_df.columns):
                max_len = max(
                    input_data_df[col].astype(str).map(len).max() if len(input_data_df) > 0 else 0,
                    len(str(col))
                )
                worksheet.set_column(col_idx, col_idx, max_len + 2)

        buffer.seek(0)
        
        response = requests.put(URL, headers=headers, data=buffer.getvalue())
        response.raise_for_status()
        return True
    except requests.exceptions.HTTPError as e:
        raise e

def get_sp_learning_drives(token: str, site_id: str) -> dict:
    """Get SharePoint drives for a learning site."""
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/octet-stream'
        }
    
    URL = f'https://graph.microsoft.com/v1.0/sites/{site_id}/drives'

    try:
        response = requests.get(URL, headers=headers)
        response.raise_for_status()
        response_dict = json.loads(response.text)
        return response_dict
    except requests.exceptions.HTTPError as e:
        raise e

def get_sp_drives(token: str, secrets_dict: dict) -> dict:
    """Get SharePoint drives for a site."""
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/octet-stream'
        }
    
    URL = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives'

    try:
        response = requests.get(URL, headers=headers)
        response.raise_for_status()
        response_dict = json.loads(response.text)
        return response_dict
    except requests.exceptions.HTTPError as e:
        raise e

def get_sp_metadata(token: str, secrets_dict: dict, folder_path: str) -> dict:
    """Get SharePoint folder metadata (children items)."""
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/octet-stream'
        }
    
    URL = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives/{secrets_dict["drive_id"]}/root:/{folder_path}:/children'

    try:
        response = requests.get(URL, headers=headers)
        response.raise_for_status()
        response_dict = json.loads(response.text)
        return response_dict
    except requests.exceptions.HTTPError as e:
        raise e

def get_item_metadata(token: str, secrets_dict: dict, item_id: str):
    """Get metadata for a specific SharePoint item."""
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/octet-stream'
        }
        
    URL = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives/{secrets_dict["drive_id"]}/items/{item_id}/children'

    try:
        response = requests.get(URL, headers=headers)
        response.raise_for_status()
        return response.content
    except requests.exceptions.HTTPError as e:
        raise e

def get_item_content(token: str, secrets_dict: dict, item_id: str):
    """Download the content of a specific SharePoint item."""
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/octet-stream'
        }
        
    URL = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives/{secrets_dict["drive_id"]}/items/{item_id}/content'

    try:
        response = requests.get(URL, headers=headers)
        response.raise_for_status()
        return response.content
    except requests.exceptions.HTTPError as e:
        raise e

# COMMAND ----------

# DBTITLE 1,generate_excel_file
# ============================================================
# DATA SOURCE FUNCTION
# ============================================================

def generate_excel_file():
    """Load data from S3 (Delta path) or Unity Catalog table.
    
    Uses global variables: source_s3_path, catalog_name, schema, table_name.
    If source_s3_path is set, reads Delta from S3. Otherwise queries
    catalog.schema.table via Spark SQL.
    
    Returns:
    DataFrame: Spark DataFrame containing the source data.
    """
    if source_s3_path:
        step_control_log(f"Loading data from {source_s3_path}")
        df = spark.read.format("delta").load(source_s3_path)
        return df
    else:
        step_control_log(f"Loading data from {catalog_name}.{schema}.{table_name}")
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

# DBTITLE 1,run_s3_to_sharepoint (entry point)
# ============================================================
# MAIN ENTRY POINT
# ============================================================

def run_s3_to_sharepoint():
    """Main entry point — transfers data from S3/Delta to SharePoint as Excel.

    Reads widget parameters, retrieves SharePoint credentials from AWS Secrets
    Manager, loads source data, and uploads to the target SharePoint folder.
    Supports 'replace' (archive + upload) and 'append' (add to existing) modes.

    Required widgets: source_s3_bucket, source_s3_path, target_sp_folder,
    aws_region, secret_name, catalog_name, schema, table_name, file_name,
    target_sp_upload_folder, upload_mode
    """
    global message, target_sp_folder, source_s3_path, catalog_name, schema, table_name

    # Read widget parameters
    source_s3_bucket = dbutils.widgets.get("source_s3_bucket")
    source_s3_path = dbutils.widgets.get("source_s3_path")
    target_sp_folder = dbutils.widgets.get("target_sp_folder")
    aws_region = dbutils.widgets.get("aws_region")
    secret_name = dbutils.widgets.get("secret_name")
    catalog_name = dbutils.widgets.get("catalog_name")
    schema = dbutils.widgets.get("schema")
    table_name = dbutils.widgets.get("table_name")
    file_name = dbutils.widgets.get("file_name")
    target_sp_upload_folder = dbutils.widgets.get("target_sp_upload_folder")
    upload_mode = dbutils.widgets.get("upload_mode")  # 'replace' (archive + upload) or 'append' (upload only)

    # Initialize tracking variables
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
    message = ''

    try:
        step_control_log("Starting file transfer custom notebook: S3 to SharePoint")

        # 1. Retrieve SharePoint credentials from AWS Secrets Manager
        secrets_dict = get_credentials(secret_name, aws_region)

        # 2. Load source data
        source_file_df = generate_excel_file()

        # 3. Authenticate to SharePoint
        token = authenticate(secrets_dict)
        step_control_log("Successfully connected to SharePoint location")

        # 4. Archive existing files (only in 'replace' mode)
        if upload_mode == 'replace':
            archive_folder = target_sp_folder + '/Archive'
            step_control_log(f"Archiving existing files from {target_sp_upload_folder} to {archive_folder}")
            archive_existing_files(token, secrets_dict, target_sp_upload_folder, archive_folder)
            step_control_log("Archival step completed")
        else:
            step_control_log(f"Upload mode is 'append' — skipping archival, file will be added to {target_sp_upload_folder}")

        # 5. Write Excel file to target location
        pandas_df = source_file_df.toPandas()

        if upload_mode == 'append':
            file_name = f"{str(file_name)}.xlsx"
            append_to_existing_excel(token, secrets_dict, pandas_df, file_name, folder_path=target_sp_upload_folder)
            step_control_log("Appended data to SharePoint Excel file")
        else:
            current_date = datetime.now()
            fiscal_year_start = datetime(current_date.year if current_date.month >= 4 else current_date.year - 1, 4, 1)
            last_month = current_date.month - 1
            last_month_year = current_date.year
            last_day_of_last_month = pd.Timestamp(last_month_year, last_month, 1) + pd.offsets.MonthEnd(0)
            fiscal_year_end = datetime(last_day_of_last_month.year, last_day_of_last_month.month, last_day_of_last_month.day)

            mes_inicial = fiscal_year_start.strftime('%b').capitalize()
            mes_final = fiscal_year_end.strftime('%b').capitalize()

            file_name = str(file_name) + str(last_month_year) + "_" + str(mes_inicial) + "_" + str(mes_final) + "_app.xlsx"
            upload_file(token, secrets_dict, pandas_df, file_name, folder_path=target_sp_upload_folder)
            step_control_log("Uploaded file to SharePoint location")

    except Exception as e:
        raise Exception(e)