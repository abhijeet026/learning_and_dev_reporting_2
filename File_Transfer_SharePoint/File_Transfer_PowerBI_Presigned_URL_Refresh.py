# Databricks notebook source
############################################# SharePoint to S3 | File transger module for CDP Framework########################################
# Purpose          :  This module facilitates the recursive transfer of files from a SharePoint location to an S3 bucket.
# Input Parameters :  app_id, entity_id, batch_run_id, ingestion_type, sns_arn
# Output Value     :  
# Pre-requisites   :  SharePoint credentials
# Last changed on  :  25 August 2025
# Last changed by  :  Karen Perez
# Reason for change:  Implement delete and update functionality in S3 files
# Change details   :  1. Created the module to enable file transfer from SharePoint to S3
#                     2. Added functions to connect to SharePoint, list files, download files, and upload to S3
# Update 2026-09-17: Rotate S3 presigned download URLs on every run without reprocessing existing PDFs.
#                    Added URL generation/expiration timestamps for Power BI and disabled the hardcoded debug preview.
###############################################################################################################################################

# COMMAND ----------

# DBTITLE 1,Install PDF Dependencies
# MAGIC %pip install PyPDF2 -q

# COMMAND ----------

# DBTITLE 1,Import Libraries
import io
from pyspark.sql.functions import udf, array
from pyspark.sql.types import *
from datetime import datetime, timezone, timedelta

# COMMAND ----------

# MAGIC %run ../Includes/common_utils

# COMMAND ----------

# DBTITLE 1,Graph API Functions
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


def get_source_location_items(token: str, secrets_dict: dict, folder_path: str) -> dict:
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/octet-stream'
        }
    
    URL = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives/{secrets_dict["drive_id"]}/root:/{folder_path}:/children'

    try:
        response = requests.get(URL, headers = headers)
        response.raise_for_status()
        response_dict = json.loads(response.text)
        return response_dict
    except Exception as e:
        raise Exception(f"Failed to retrieve source location items with error: {e}")


def get_subfolder_items(token: str, secrets_dict: dict, item_id: str):
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/octet-stream'
        }
        
    URL = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives/{secrets_dict["drive_id"]}/items/{item_id}/children'

    try:
        response = requests.get(URL, headers = headers)
        response.raise_for_status()
        return response.content
    except Exception as e:
        raise Exception(f"Failed to retrieve item metadata with error: {e}")


def get_item_content(token: str, secrets_dict: dict, item_id: str, file_name: str):
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/octet-stream'
        }
        
    URL = f'https://graph.microsoft.com/v1.0/sites/{secrets_dict["site_id"]}/drives/{secrets_dict["drive_id"]}/items/{item_id}/content'

    try:
        response = requests.get(URL, headers = headers)
        response.raise_for_status()
        return response.content
    except Exception as e:
        raise Exception(f"Failed to retrieve content for file: {file_name} with error: {e}")

# COMMAND ----------

# DBTITLE 1,Recursive Search Function
def manage_folder(token, sharepoint_secrets, folder_id, valid_docs):
    try: 
        files_to_process = []
        subfolder_items = get_subfolder_items(token, sharepoint_secrets, folder_id)
        subfolder_items = json.loads(subfolder_items)["value"]
        
        for item in subfolder_items:
            item_name = item["name"].lower()
            if "folder" in item:
                if item["size"] > 0 and item_name != "archive":
                    doc_ids = manage_folder(token, sharepoint_secrets, item["id"], valid_docs)
                    files_to_process.extend(doc_ids)
            else:
                if item_name.endswith(valid_docs) and "draft" not in item_name:
                    file_path = item["parentReference"]["path"].split(":")[1]
                    file_url = item['webUrl'].split('&')[0]
                    created_date = item['fileSystemInfo']['createdDateTime']
                    last_modified = item['fileSystemInfo']['lastModifiedDateTime']
                    files_to_process.append([item["id"], item["name"], file_url, file_path, created_date, last_modified])

        return files_to_process
    except Exception as e:
        raise Exception(f"Failed to manage subfolder while executing recursive search with error: {e}")

# COMMAND ----------

# DBTITLE 1,AWS S3 Client Functions
def get_target_files(target_s3_path, target_s3_bucket):
    records = []
    s3_client = boto3.client('s3')

    try: 
        paginator = s3_client.get_paginator('list_objects_v2')
        prefix_with_slash = target_s3_path.rstrip("/") + "/"
        pages = paginator.paginate(Bucket=target_s3_bucket, Prefix=prefix_with_slash)

        for page in pages:
            for obj in page.get('Contents', []):
                key = obj['Key']
                file_name = key.split("/")[-1]
                last_modified = obj['LastModified'].strftime("%Y-%m-%dT%H:%M:%SZ")
                # Only include files directly in target folder (not subdirectories or hidden/system files)
                relative_key = key[len(prefix_with_slash):]
                if file_name and not file_name.startswith('.') and "/" not in relative_key:
                    metadata = s3_client.head_object(Bucket=target_s3_bucket, Key=key)
                    file_id = metadata['Metadata'].get('file_id')
                    records.append((file_id, file_name, last_modified))
        return records
    except Exception as e:
        raise Exception(f"Failed to retrieve target files from S3 bucket: {target_s3_bucket} with error: {e}")

def upload_file(file, file_name, file_tags, target_s3_bucket, target_s3_path):
    file_path = f"{target_s3_path}/{file_name}"
    file_like_object = io.BytesIO(file)
    file_tags.update({"file_source": "sharepoint"})

    s3_client = boto3.client("s3")

    try:
        response = s3_client.upload_fileobj(
            Fileobj=file_like_object,
            Bucket=target_s3_bucket,
            Key=file_path,
            ExtraArgs={"Metadata": file_tags},
        )
    except Exception as e:
        raise Exception(f"Failed to upload file to S3 bucket: {target_s3_bucket} with error: {e}")

def delete_objects(files_to_delete, target_s3_bucket, target_s3_path):
    s3_client = boto3.client("s3")

    try:
        objects_to_delete = {"Objects": [{"Key": f"{target_s3_path}/{file_name}"} for file_name in files_to_delete]}
        response = s3_client.delete_objects(
            Bucket=target_s3_bucket, 
            Delete=objects_to_delete
        )
    except Exception as e:
        raise Exception(f"Failed to delete files from S3 bucket: {target_s3_bucket} with error: {e}")

def generate_s3_download_url(s3_bucket, s3_key, expiration=14400):
    """Generate a temporary presigned S3 download URL using SigV4.

    The default requested lifetime is 4 hours (14,400 seconds). If Databricks is
    using temporary AWS role credentials, the URL can expire earlier when the
    underlying role session expires.

    The URL includes Content-Disposition so Power BI users download the PDF
    instead of navigating to an S3 object URI.
    """
    from botocore.config import Config

    s3_client = boto3.client(
        "s3",
        config=Config(signature_version="s3v4"),
        region_name="us-east-1"
    )

    try:
        file_name = s3_key.split("/")[-1]
        return s3_client.generate_presigned_url(
            "get_object",
            Params={
                "Bucket": s3_bucket,
                "Key": s3_key,
                "ResponseContentDisposition": f'attachment; filename="{file_name}"'
            },
            ExpiresIn=expiration
        )
    except Exception as e:
        raise Exception(
            f"Failed to generate presigned URL for s3://{s3_bucket}/{s3_key}: {e}"
        )


def get_presigned_url_expiration_seconds(default_seconds=14400):
    """Read an optional Databricks job parameter without breaking existing jobs.

    Existing configurations do not need to add url_expiration_seconds. If the
    widget is absent, the pipeline uses the 4-hour default.
    """
    try:
        raw_value = dbutils.widgets.get("url_expiration_seconds")
        expiration = int(raw_value)
        if expiration <= 0:
            raise ValueError("url_expiration_seconds must be greater than zero")
        return expiration
    except Exception:
        return default_seconds


def ensure_presigned_url_tracking_columns(tracking_output_path):
    """Add URL audit columns to an existing Delta table, if needed."""
    try:
        tracking_df = spark.read.format("delta").load(tracking_output_path)
    except Exception:
        # The table may not exist yet on the first run. The append schema below
        # will create these columns when the first PDFs are processed.
        return

    existing_columns = {c.lower() for c in tracking_df.columns}
    columns_to_add = []

    if "url_generated_at" not in existing_columns:
        columns_to_add.append("url_generated_at STRING")
    if "url_expires_at" not in existing_columns:
        columns_to_add.append("url_expires_at STRING")

    if columns_to_add:
        spark.sql(
            f"ALTER TABLE delta.`{tracking_output_path}` "
            f"ADD COLUMNS ({', '.join(columns_to_add)})"
        )
        step_control_log(
            f"Added presigned URL tracking columns: {', '.join(columns_to_add)}"
        )


def refresh_presigned_urls(
    tracking_output_path,
    s3_bucket,
    expiration_seconds=14400
):
    """Regenerate presigned URLs for every tracked PDF without reprocessing it.

    Only s3_key is read from Delta. Existing PDFs are not downloaded from
    SharePoint, re-uploaded to S3, or parsed again with PyPDF2.
    """
    from delta.tables import DeltaTable

    ensure_presigned_url_tracking_columns(tracking_output_path)

    try:
        tracking_df = (
            spark.read
                .format("delta")
                .load(tracking_output_path)
                .select("file_name", "s3_key")
                .filter("s3_key IS NOT NULL AND s3_key <> ''")
                .dropDuplicates(["s3_key"])
        )
    except Exception as e:
        step_control_log(
            f"PDF tracking table is not available for URL refresh: {str(e)}"
        )
        return 0

    records = tracking_df.collect()
    if not records:
        step_control_log("No tracked PDF S3 keys found. Presigned URL refresh skipped.")
        return 0

    generated_at = datetime.now(timezone.utc)
    expires_at = generated_at + timedelta(seconds=expiration_seconds)
    generated_at_iso = generated_at.isoformat()
    expires_at_iso = expires_at.isoformat()

    refreshed_records = []
    failed_keys = []

    for row in records:
        try:
            refreshed_url = generate_s3_download_url(
                s3_bucket,
                row["s3_key"],
                expiration=expiration_seconds
            )
            refreshed_records.append((
                row["s3_key"],
                refreshed_url,
                generated_at_iso,
                expires_at_iso
            ))
        except Exception as e:
            failed_keys.append(row["s3_key"])
            step_control_log(
                f"Failed to refresh presigned URL for {row['s3_key']}: {str(e)}"
            )

    if not refreshed_records:
        raise Exception(
            "Presigned URL refresh failed for every tracked PDF. "
            "Existing URLs were left unchanged."
        )

    refresh_schema = StructType([
        StructField("s3_key", StringType(), False),
        StructField("new_s3_download_url", StringType(), True),
        StructField("url_generated_at", StringType(), True),
        StructField("url_expires_at", StringType(), True)
    ])

    refresh_df = spark.createDataFrame(refreshed_records, refresh_schema)
    delta_table = DeltaTable.forPath(spark, tracking_output_path)

    (
        delta_table.alias("target")
        .merge(
            refresh_df.alias("source"),
            "target.s3_key = source.s3_key"
        )
        .whenMatchedUpdate(set={
            "s3_download_url": "source.new_s3_download_url",
            "url_generated_at": "source.url_generated_at",
            "url_expires_at": "source.url_expires_at"
        })
        .execute()
    )

    step_control_log(
        f"Refreshed presigned URLs for {len(refreshed_records)} PDF files. "
        f"Requested expiration: {expiration_seconds} seconds."
    )

    if failed_keys:
        step_control_log(
            f"Presigned URL refresh failed for {len(failed_keys)} PDF files; "
            "their previous URLs were left unchanged."
        )

    return len(refreshed_records)

# COMMAND ----------

# DBTITLE 1,Upload function per partition
def process_partition(partition, sharepoint_token, sharepoint_secrets, target_s3_bucket, target_s3_path, business_unit):
    try: 
        for row in partition:
            file_details = row.asDict()
            file_id = file_details["file_id_sp"]
            file_name = file_details["file_name"]
            file_path = file_details["file_path"]
            file_url = file_details["file_url"]
            upload_date = file_details["created_date_sp"]
            last_modified = file_details["last_modified_sp"]
            file_tags = {
                "file_id": file_id, 
                "file_url": file_url, 
                "file_path": file_path, 
                "upload_date_utc": upload_date, 
                "last_modified_utc": last_modified, 
                "business_unit": business_unit
                }
            file_content = get_item_content(sharepoint_token, sharepoint_secrets, file_id, file_name)
            upload_file(file_content, file_name, file_tags, target_s3_bucket, target_s3_path)
    except Exception as e:
        raise Exception(f"Failed to upload files while processing partition with error: {e}")

# COMMAND ----------

# DBTITLE 1,SharePoint to S3 File Transfer Main Function
# # Method to Orchestrate the transfer of files from SharePoint to S3
# # def sharepoint_to_s3_transfer(app_id, entity_id, recursive_search_flag, sns_topic_arn):

# app_id = dbutils.widgets.get("app_id")
# entity_id = dbutils.widgets.get("entity_id")
# recursive_search_flag = dbutils.widgets.get("recursive_search_flag") == "True"
# sns_topic_arn = dbutils.widgets.get("sns_topic_arn")
# step_control_log(f"Executing sharepoint_to_s3_transfer for entity_id: {entity_id} and app_id: {app_id}")

# # Initializing parameters that will be returned to wrapper
# source_count = 0
# target_count = 0

# # Reading metadata from the Master Table
# # query = f"""
# #          SELECT * 
# #          FROM {master_table} 
# #          WHERE app_id = '{app_id}' AND entity_id = '{entity_id}';
# #          """
# # step_control_log("Master Query : " + query)
# # transfer_df = spark.sql(query)
# # record_count = transfer_df.count()

# # # Reading metadata from the Application Table
# # application_query = f"""
# #          SELECT Business_Unit
# #          FROM {application_metadata_table} 
# #          WHERE lower(App_Id) = lower('{app_id}');
# #          """
# # step_control_log("Application Query : " + application_query)
# # app_metadata_df = spark.sql(application_query)

# try:
#     # Checking if there are any records for the app_id and entity_id
#     # if record_count == 1:
#     #     # Converting The Metadata to dict
#     #     transfer_details = [row.asDict() for row in transfer_df.collect()]
#     # Initialazing parameters for file transfer
#     step_control_log("Initializing parameters for file transfer:")
#     business_unit = dbutils.widgets.get("business_unit")
#     # secret_name = transfer_details[0]["secret_name"]
#     # aws_region = transfer_details[0]["aws_region"]
#     source_folder = dbutils.widgets.get("source_folder")
#     # transfer_details[0]["source_folder_name"]
#     # target_location = ''
#     # (transfer_details[0]["s3_raw_file_location"].rstrip("/").split("/"))
    
#     # target_s3_bucket = target_location[0]
#     # target_s3_path = "/".join(target_location[1:])
#     # source_file_type = transfer_details[0]["source_file_type"].replace(" ", "")
#     # Support selecting multiple file types at once (e.g. .xlsx and .pdf together)
#     valid_docs_raw = dbutils.widgets.get("valid_docs")
#     valid_docs = tuple(d.strip() for d in valid_docs_raw.split(",") if d.strip())
#     recursive_flag = recursive_search_flag
#     # step_control_log(f"source_folder: {source_folder}\n\t\t\t\ttarget_s3_bucket: {target_s3_bucket}\n\t\t\t\ttarget_s3_path: {target_s3_path}\n\t\t\t\tconsidered_file_types: {valid_docs}\n\t\t\t\trecursive_search_flag: {recursive_flag}")

#     # Retrieve credentials to establish connection to SharePoint
#     sharepoint_secrets = {'tenant_id': '57fdf63b-7e22-45a3-83dc-d37003163aae',
#     'client_id': 'a3781d81-7dee-4aff-a7b3-f74001c81707',
#     'client_secret': '<READ_FROM_SECRETS_MANAGER>',
#     'site_id': 'mytakeda.sharepoint.com,b0c9d390-dfaa-46a0-8404-bfc929569925,22433bfa-8cff-4df9-9e0d-e763b23d412b',
#     'drive_id': 'b!kNPJsKrfoEaEBL_JKVaZJfo7QyL_jPlNng3nY7I9QSvOrTfEFm8TQZFWSqHdj_BC'}
#     # get_credentials(secret_name, aws_region)
#     sharepoint_token = authenticate(sharepoint_secrets)
#     step_control_log("Connection to SharePoint established successfully")

#     # List objects inside SharePoint source location - first level folder
#     source_objects = get_source_location_items(sharepoint_token, sharepoint_secrets, source_folder)["value"]

#     # Create list of file IDs and file metadata for valid documents
#     step_control_log("Creating list of valid files to be processed")
#     source_valid_files = []

#     for item in source_objects:
#         item_name = item["name"].lower()
#         if "folder" in item and recursive_flag:
#             if item_name != "archive":
#                 doc_ids = manage_folder(sharepoint_token, sharepoint_secrets, item["id"], valid_docs)
#                 source_valid_files.extend(doc_ids)
#         else:
#             if item_name.endswith(valid_docs) and "draft" not in item_name:
#                 file_path = item["parentReference"]["path"].split(":")[1]
#                 file_url = item["webUrl"].split("&")[0]
#                 created_date = item["fileSystemInfo"]["createdDateTime"]
#                 last_modified = item["fileSystemInfo"]["lastModifiedDateTime"]
#                 source_valid_files.append([item["id"], item["name"], file_url, file_path, created_date, last_modified])

#     # Create DataFrame of valid files found in SharePoint source location
#     source_files_schema = StructType([
#             StructField("file_id_sp", StringType(), True),
#             StructField("file_name", StringType(), True),
#             StructField("file_url", StringType(), True),
#             StructField("file_path", StringType(), True),
#             StructField("created_date_sp", StringType(), True),
#             StructField("last_modified_sp", StringType(), True)
#         ])
#     source_files_df = spark.createDataFrame(source_valid_files, source_files_schema)
#     source_files_count = source_files_df.count()

#     # Split found files by type so PDF extraction and Excel/CSV combine can both run in the same pass
#     pdf_files = [f for f in source_valid_files if f[1].lower().endswith(".pdf")]
#     non_pdf_files = [f for f in source_valid_files if not f[1].lower().endswith(".pdf")]
#     step_control_log(f"Number of valid files found in SharePoint source folder: {source_files_count} (PDF: {len(pdf_files)}, Other: {len(non_pdf_files)})")

#     if source_files_count == 0:
#         step_control_log(f"No valid files found in SharePoint source folder: {source_folder}")

#     # PDF extraction mode - download PDFs, extract content, and append to Delta
#     if len(pdf_files) > 0:
#         from PyPDF2 import PdfReader
#         tracking_output_path = dbutils.widgets.get("tracking_output_path")
#         pdf_s3_bucket = dbutils.widgets.get("target_s3_bucket")
#         pdf_s3_path = dbutils.widgets.get("target_s3_path").rstrip("/")
#         presigned_url_expiration_seconds = get_presigned_url_expiration_seconds()
#         step_control_log(
#             f"Presigned S3 URL requested lifetime: {presigned_url_expiration_seconds} seconds"
#         )

#         # Check existing Delta table to identify already-processed files
#         try:
#             existing_df = spark.read.format("delta").load(tracking_output_path)
#             existing_file_names = set(existing_df.select("file_name").rdd.flatMap(lambda x: x).collect())
#             step_control_log(f"Existing PDF Delta table found with {len(existing_file_names)} previously processed files")
#         except Exception:
#             existing_file_names = set()
#             step_control_log("No existing PDF Delta table found - will process all PDF files")

#         # Filter to only new files not already in Delta
#         new_pdf_files = [f for f in pdf_files if f[1] not in existing_file_names]

#         if len(new_pdf_files) == 0:
#             step_control_log("No new PDF files to process - all PDF files already exist in Delta. Skipping.")
#         else:
#             step_control_log(f"New PDF files to extract: {len(new_pdf_files)}")
#             pdf_records = []
#             for file_info in new_pdf_files:
#                 file_id, file_name, file_url, file_path, created_date, last_modified = file_info
#                 try:
#                     # Download PDF content from SharePoint
#                     file_content = get_item_content(sharepoint_token, sharepoint_secrets, file_id, file_name)

#                     # Upload raw PDF to S3 bucket
#                     pdf_s3_key = f"{pdf_s3_path}/{file_name}"
#                     pdf_tags = {
#                         "file_id": file_id,
#                         "file_url": file_url,
#                         "file_path": file_path,
#                         "upload_date_utc": created_date,
#                         "last_modified_utc": last_modified,
#                         "business_unit": business_unit
#                     }
#                     upload_file(file_content, file_name, pdf_tags, pdf_s3_bucket, pdf_s3_path)
#                     step_control_log(f"Uploaded PDF to S3: s3://{pdf_s3_bucket}/{pdf_s3_key}")

#                     # Generate an initial temporary download URL. All tracked URLs are
#                     # refreshed again at the end of this PDF section.
#                     url_generated_at = datetime.now(timezone.utc)
#                     s3_download_url = generate_s3_download_url(
#                         pdf_s3_bucket,
#                         pdf_s3_key,
#                         expiration=presigned_url_expiration_seconds
#                     )
#                     url_expires_at = url_generated_at + timedelta(
#                         seconds=presigned_url_expiration_seconds
#                     )

#                     # Extract text from all pages
#                     pdf_reader = PdfReader(io.BytesIO(file_content))
#                     full_text = ""
#                     for page in pdf_reader.pages:
#                         page_text = page.extract_text()
#                         if page_text:
#                             full_text += page_text + "\n"

#                     page_count = len(pdf_reader.pages)
#                     pdf_records.append((
#                         file_name,
#                         file_path,
#                         file_url,
#                         pdf_s3_key,
#                         s3_download_url,
#                         url_generated_at.isoformat(),
#                         url_expires_at.isoformat(),
#                         created_date,
#                         last_modified,
#                         page_count,
#                         full_text.strip()
#                     ))
#                     step_control_log(f"Extracted content from: {file_name} ({page_count} pages)")
#                 except Exception as e:
#                     step_control_log(f"Failed to process PDF {file_name}: {str(e)}")
#                     pdf_records.append((
#                         file_name, file_path, file_url, "", "", "", "",
#                         created_date, last_modified, 0, f"ERROR: {str(e)}"
#                     ))

#             # Create DataFrame and append new records to Delta
#             pdf_schema = StructType([
#                 StructField("file_name", StringType(), True),
#                 StructField("file_path", StringType(), True),
#                 StructField("file_url", StringType(), True),
#                 StructField("s3_key", StringType(), True),
#                 StructField("s3_download_url", StringType(), True),
#                 StructField("url_generated_at", StringType(), True),
#                 StructField("url_expires_at", StringType(), True),
#                 StructField("created_date", StringType(), True),
#                 StructField("last_modified", StringType(), True),
#                 StructField("page_count", IntegerType(), True),
#                 StructField("extracted_text", StringType(), True)
#             ])
#             pdf_df = spark.createDataFrame(pdf_records, pdf_schema)
#             pdf_df.write.format("delta") \
#                 .mode("append") \
#                 .option("mergeSchema", "true") \
#                 .save(tracking_output_path)
#             step_control_log(f"New PDF content appended to Delta at: {tracking_output_path}")
#             step_control_log(f"New PDF files processed: {len(new_pdf_files)} | Previously existing: {len(existing_file_names)}")
#             source_count += len(new_pdf_files)
#             target_count += len(new_pdf_files)

#         # Refresh the temporary URLs for ALL tracked PDFs on every run. This does
#         # not download/reprocess existing PDFs; it only signs their existing S3 keys.
#         refresh_presigned_urls(
#             tracking_output_path=tracking_output_path,
#             s3_bucket=pdf_s3_bucket,
#             expiration_seconds=presigned_url_expiration_seconds
#         )

#     # Standard Excel/CSV file transfer + combine mode
#     if len(non_pdf_files) > 0:
#         non_pdf_files_df = spark.createDataFrame(non_pdf_files, source_files_schema)
#         # List files that have already been uploaded to S3
#         target_s3_bucket = dbutils.widgets.get("target_s3_bucket")
#         target_s3_path = dbutils.widgets.get("target_s3_path")
#         target_files = get_target_files(target_s3_path, target_s3_bucket)
#         # Create DataFrame of already uploaded files to S3 to only process new or updated files
#         target_files_schema = StructType([
#             StructField("file_id_s3", StringType(), True),
#             StructField("file_name", StringType(), True),
#             StructField("last_modified_s3", StringType(), True),
#         ])
#         target_files_df = spark.createDataFrame(target_files, target_files_schema)
#         target_files_count = target_files_df.count()
#         step_control_log(f"Number of files found in S3 target location: {target_files_df.count()}")
#         files_to_process = non_pdf_files_df.join(target_files_df, ["file_name"], how="full")
#         file_action_df = files_to_process.withColumn("file_action", 
#                                                         when(col("file_id_s3").isNull(), "UPLOAD")
#                                                         .when(col("file_id_sp").isNull(), "DELETE")
#                                                         .when(col("last_modified_sp") > col("last_modified_s3"), "UPDATE")
#                                                         .when(col("file_id_s3") != col("file_id_sp"), "UPDATE")
#                                                         .otherwise(None))
        
#         files_to_upload = file_action_df.filter(col("file_action") == "UPLOAD")
#         files_to_delete = file_action_df.filter(col("file_action") == "DELETE")
#         files_to_update = file_action_df.filter(col("file_action") == "UPDATE")
#         files_to_upload_all = files_to_upload.unionByName(files_to_update)
#         files_to_upload_count = files_to_upload.count()
#         files_to_delete_count = files_to_delete.count()
#         files_to_update_count = files_to_update.count()
#         files_to_upload_all_count = files_to_upload_all.count()
#         step_control_log(f"Summary for files found in source SharePoint location:\n\t\t\t\tNumber of new files to be transferred to S3: {files_to_upload_count}\n\t\t\t\tNumber of files to be updated in S3: {files_to_update_count}\n\t\t\t\tNumber of files to be deleted from S3: {files_to_delete_count}")
        
#         print(f"bucket={target_s3_bucket}")
#         print(f"key={target_s3_path}")
#         # Process files as per determined actions
#         if files_to_upload_all_count > 0:
#             source_count += files_to_upload_all_count
#             files_to_upload_all.rdd.foreachPartition(lambda partition: process_partition(partition, sharepoint_token, sharepoint_secrets, target_s3_bucket, target_s3_path, business_unit))
#             if files_to_upload_count > 0:
#                 step_control_log(f"{files_to_upload_count} new files have been transferred to S3 successfully")
#             if files_to_update_count > 0:
#                 step_control_log(f"{files_to_update_count} files have been updated in S3 successfully")
#             target_count += files_to_upload_all_count
        
#         # Delete files that have been removed in SharePoint
#         # if files_to_delete_count > 0:
#         #     objects_to_delete = files_to_delete.select("file_name").rdd.map(lambda row: row[0]).collect()
#         #     step_control_log(f"{files_to_delete_count} files have been removed from SharePoint. Proceeding to delete them from S3 target location:\n\t\t\t\t{objects_to_delete}")
#         #     delete_objects(objects_to_delete, target_s3_bucket, target_s3_path)
#         #     step_control_log(f"{files_to_delete_count} files have been deleted from S3 successfully")
#         # Read all uploaded Excel/CSV files from the S3 target folder and combine into one DataFrame
#         import pandas as pd
#         import re

#         output_path = dbutils.widgets.get("output_path")
#         header_row = int(dbutils.widgets.get("excel_header_row") or "0")
#         skip_rows = int(dbutils.widgets.get("excel_skip_rows") or "0")
#         sheet_name_widget = dbutils.widgets.get("excel_sheet_name").strip()

#         s3_client = boto3.client("s3")

#         # List every file currently in the S3 target folder (not just newly uploaded ones)
#         # Exclude .pdf here since PDFs are handled separately above
#         excel_docs = tuple(d for d in valid_docs if d != ".pdf")
#         paginator = s3_client.get_paginator("list_objects_v2")
#         pages = paginator.paginate(Bucket=target_s3_bucket, Prefix=target_s3_path)
#         all_keys = [obj["Key"] for page in pages for obj in page.get("Contents", []) if obj["Key"].lower().endswith(excel_docs)]
#         step_control_log(f"Found {len(all_keys)} {excel_docs} files in S3 target folder to combine into one DataFrame")

#         read_excel_kwargs = {
#             "engine": "openpyxl",
#             "skiprows": skip_rows if skip_rows > 0 else None,
#             "header": header_row
#         }
#         if sheet_name_widget:
#             read_excel_kwargs["sheet_name"] = sheet_name_widget

#         combined_pdf_list = []
#         for key in all_keys:
#             try:
#                 obj = s3_client.get_object(Bucket=target_s3_bucket, Key=key)
#                 excel_data = io.BytesIO(obj["Body"].read())
#                 file_pdf = pd.read_excel(excel_data, **read_excel_kwargs)
#                 file_pdf.columns = [re.sub(r'[ ,;{}()\n\t=]', '_', str(col)).lower() for col in file_pdf.columns]
#                 file_pdf["source_file_name"] = key.split("/")[-1]
#                 combined_pdf_list.append(file_pdf)
#                 step_control_log(f"Read file: {key} ({len(file_pdf)} rows)")
#             except Exception as e:
#                 step_control_log(f"Failed to read file {key}: {str(e)}")

#         if combined_pdf_list:
#             combined_pdf = pd.concat(combined_pdf_list, ignore_index=True)
#             # Normalize every column to string to avoid mixed-type schema inference
#             # errors when files have inconsistent column types (e.g. numeric vs text)
#             combined_pdf = combined_pdf.where(pd.notnull(combined_pdf), None)
#             for col_name in combined_pdf.columns:
#                 combined_pdf[col_name] = combined_pdf[col_name].apply(lambda x: None if x is None else str(x))

#             # Explicitly build an all-string schema matching the actual combined columns
#             combined_schema = StructType([StructField(c, StringType(), True) for c in combined_pdf.columns])
#             df = spark.createDataFrame(combined_pdf, schema=combined_schema)
#             df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(output_path)
#             step_control_log(f"Combined {len(all_keys)} files ({len(combined_pdf)} total rows) into a single Delta table at: {output_path}")
#         else:
#             step_control_log("No files could be read into the combined DataFrame.")

#     # return source_count, target_count, None
# except Exception as e:
#     step_control_log(str(e))
#     msg = (f"Hi Team,\n\n The file transfer from SharePoint to S3 has failed for app_id = '{app_id}' and entity_id = '{entity_id}' due to the error: '{str(e)}'" + "\n\nRegards,\nCDP Team")
#     raise e
#     # sub = f"File Transfer Utility Failure [{entity_id}]"
#     # send_sns(sns_topic_arn, sub, msg, SNS_CLIENT)
#     # return source_count, target_count, str(e)

# COMMAND ----------

# Production note: the previous hardcoded PDF tracking preview was disabled.
# If a manual preview is needed during development, use the configured widget path:
# pdf_tracking_path = dbutils.widgets.get("tracking_output_path")
# pdf_tracking_df = spark.read.format("delta").load(pdf_tracking_path)
# display(pdf_tracking_df)

# COMMAND ----------

# DBTITLE 1,DEBUG - Preview first 10 PDFs (DISABLED)
# # DEBUG: Process first 10 PDFs and preview the tracking table
# from PyPDF2 import PdfReader

# # Read parameters
# business_unit = dbutils.widgets.get("business_unit")
# source_folder = dbutils.widgets.get("source_folder")
# valid_docs_raw = dbutils.widgets.get("valid_docs")
# valid_docs = tuple(d.strip() for d in valid_docs_raw.split(",") if d.strip())
# recursive_flag = dbutils.widgets.get("recursive_search_flag") == "True"
# tracking_output_path = dbutils.widgets.get("tracking_output_path")
# pdf_s3_bucket = dbutils.widgets.get("target_s3_bucket")
# pdf_s3_path = dbutils.widgets.get("target_s3_path").rstrip("/")

# # Authenticate & list SharePoint files
# sharepoint_secrets = {'tenant_id': '57fdf63b-7e22-45a3-83dc-d37003163aae',
#     'client_id': 'a3781d81-7dee-4aff-a7b3-f74001c81707',
#     'client_secret': '<READ_FROM_SECRETS_MANAGER>',
#     'site_id': 'mytakeda.sharepoint.com,b0c9d390-dfaa-46a0-8404-bfc929569925,22433bfa-8cff-4df9-9e0d-e763b23d412b',
#     'drive_id': 'b!kNPJsKrfoEaEBL_JKVaZJfo7QyL_jPlNng3nY7I9QSvOrTfEFm8TQZFWSqHdj_BC'}
# sharepoint_token = authenticate(sharepoint_secrets)
# print("SharePoint authenticated")

# source_objects = get_source_location_items(sharepoint_token, sharepoint_secrets, source_folder)["value"]
# source_valid_files = []
# for item in source_objects:
#     item_name = item["name"].lower()
#     if "folder" in item and recursive_flag:
#         if item_name != "archive":
#             doc_ids = manage_folder(sharepoint_token, sharepoint_secrets, item["id"], valid_docs)
#             source_valid_files.extend(doc_ids)
#     else:
#         if item_name.endswith(valid_docs) and "draft" not in item_name:
#             file_path = item["parentReference"]["path"].split(":")[1]
#             file_url = item["webUrl"].split("&")[0]
#             created_date = item["fileSystemInfo"]["createdDateTime"]
#             last_modified = item["fileSystemInfo"]["lastModifiedDateTime"]
#             source_valid_files.append([item["id"], item["name"], file_url, file_path, created_date, last_modified])

# pdf_files = [f for f in source_valid_files if f[1].lower().endswith(".pdf")]
# print(f"Total PDF files found: {len(pdf_files)}")

# # Limit to first 10 for debug
# debug_files = pdf_files[:10]
# print(f"Processing first {len(debug_files)} PDFs for preview...")

# pdf_records = []
# for file_info in debug_files:
#     file_id, file_name, file_url, file_path, created_date, last_modified = file_info
#     try:
#         file_content = get_item_content(sharepoint_token, sharepoint_secrets, file_id, file_name)

#         # Upload to S3
#         pdf_s3_key = f"{pdf_s3_path}/{file_name}"
#         pdf_tags = {
#             "file_id": file_id, "file_url": file_url, "file_path": file_path,
#             "upload_date_utc": created_date, "last_modified_utc": last_modified,
#             "business_unit": business_unit
#         }
#         upload_file(file_content, file_name, pdf_tags, pdf_s3_bucket, pdf_s3_path)

#         # Generate presigned download URL
#         s3_download_url = generate_s3_download_url(pdf_s3_bucket, pdf_s3_key)

#         # Extract text
#         pdf_reader = PdfReader(io.BytesIO(file_content))
#         full_text = ""
#         for page in pdf_reader.pages:
#             page_text = page.extract_text()
#             if page_text:
#                 full_text += page_text + "\n"
#         page_count = len(pdf_reader.pages)

#         pdf_records.append((file_name, file_path, file_url, pdf_s3_key, s3_download_url, created_date, last_modified, page_count, full_text.strip()))
#         print(f"  OK: {file_name} ({page_count} pages)")
#     except Exception as e:
#         print(f"  FAIL: {file_name} -> {e}")
#         pdf_records.append((file_name, file_path, file_url, "", "", created_date, last_modified, 0, f"ERROR: {str(e)}"))

# # Build DataFrame and display (no Delta write)
# pdf_schema = StructType([
#     StructField("file_name", StringType(), True),
#     StructField("file_path", StringType(), True),
#     StructField("file_url", StringType(), True),
#     StructField("s3_key", StringType(), True),
#     StructField("s3_download_url", StringType(), True),
#     StructField("created_date", StringType(), True),
#     StructField("last_modified", StringType(), True),
#     StructField("page_count", IntegerType(), True),
#     StructField("extracted_text", StringType(), True)
# ])
# debug_df = spark.createDataFrame(pdf_records, pdf_schema)
# print(f"\nDEBUG preview - {debug_df.count()} records (NOT written to Delta):")
# display(debug_df.select("file_name", "s3_key", "s3_download_url", "page_count", "created_date", "last_modified"))

# COMMAND ----------

# # COMMAND ----------
# # DBTITLE 1,Debug Summary

# import builtins

# print("\n" + "=" * 110)
# print("DEBUG SUMMARY")
# print("=" * 110)

# print(
#     f"PDF                       : "
#     f"{file_name}"
# )

# print(
#     f"Stored Delta URL          : "
#     f"{'✅ WORKING' if old_url_result['working'] else '❌ NOT WORKING'}"
# )

# print(
#     f"Fresh generated URL       : "
#     f"{'✅ WORKING' if new_url_result['working'] else '❌ NOT WORKING'}"
# )

# print(
#     f"Requested expiration      : "
#     f"{URL_EXPIRATION_SECONDS / 3600:.2f} hours"
# )


# # ============================================================
# # CALCULATE EFFECTIVE EXPIRATION
# # ============================================================

# if credential_expiry:

#     actual_max_expiry = builtins.min(
#         requested_expiry,
#         credential_expiry
#     )

#     effective_seconds = (
#         actual_max_expiry - generated_at
#     ).total_seconds()

#     print(
#         f"Requested URL expiry      : "
#         f"{requested_expiry}"
#     )

#     print(
#         f"AWS credential expiry     : "
#         f"{credential_expiry}"
#     )

#     print(
#         f"Earliest theoretical limit: "
#         f"{actual_max_expiry}"
#     )

#     print(
#         f"Effective theoretical TTL : "
#         f"{effective_seconds / 3600:.2f} hours"
#     )


# # ============================================================
# # DIAGNOSIS
# # ============================================================

# print("\n" + "-" * 110)
# print("DIAGNOSIS")
# print("-" * 110)


# if (
#     not old_url_result["working"]
#     and new_url_result["working"]
# ):

#     print("✅ ROOT CAUSE CONFIRMED")
#     print("")
#     print(
#         "The PDF exists in S3 and Databricks has "
#         "permission to access it."
#     )

#     print(
#         "The URL currently stored in Delta is simply "
#         "expired."
#     )

#     print(
#         "A newly generated presigned URL works correctly."
#     )

#     print("")
#     print(
#         "SOLUTION:"
#     )

#     print(
#         "Regenerate s3_download_url for existing records "
#         "during each scheduled Databricks execution."
#     )


# elif (
#     old_url_result["working"]
#     and new_url_result["working"]
# ):

#     print(
#         "✅ Both stored and freshly generated URLs "
#         "currently work."
#     )


# elif not new_url_result["working"]:

#     print(
#         "❌ Fresh URL also failed."
#     )

#     print(
#         "The issue is not simply URL expiration."
#     )

#     print(
#         "Review S3 permissions, KMS, bucket policy "
#         "and IAM credentials."
#     )


# print("=" * 110)

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Refresh ALL S3 Presigned URLs in Delta
from delta.tables import DeltaTable
from pyspark.sql.types import StructType, StructField, StringType
from botocore.config import Config
import boto3
from datetime import datetime, timezone


# ============================================================
# PARAMETERS
# ============================================================

TRACKING_PATH = dbutils.widgets.get("tracking_output_path")
S3_BUCKET = dbutils.widgets.get("target_s3_bucket")

# Try to read widget; default to 4 hours if it doesn't exist
try:
    URL_EXPIRATION_SECONDS = int(
        dbutils.widgets.get("url_expiration_seconds")
    )
except Exception:
    URL_EXPIRATION_SECONDS = 14400  # 4 hours


print("=" * 100)
print("REFRESH ALL PRESIGNED URLS")
print("=" * 100)

print(f"Tracking table : {TRACKING_PATH}")
print(f"S3 bucket      : {S3_BUCKET}")
print(
    f"URL TTL        : {URL_EXPIRATION_SECONDS} seconds "
    f"({URL_EXPIRATION_SECONDS / 3600:.2f} hours)"
)


# ============================================================
# 1. READ CURRENT DELTA TABLE
# ============================================================

tracking_df = (
    spark.read
         .format("delta")
         .load(TRACKING_PATH)
)

print(f"\nTotal records in tracking table: {tracking_df.count()}")


# Only records that have a valid S3 key
pdf_records_df = (
    tracking_df
        .filter("s3_key IS NOT NULL AND s3_key <> ''")
        .select(
            "s3_key",
            "file_name"
        )
        .dropDuplicates(["s3_key"])
)

pdf_records = pdf_records_df.collect()

print(
    f"PDFs requiring URL refresh: {len(pdf_records)}"
)


if len(pdf_records) == 0:
    raise Exception(
        "No records with valid s3_key were found."
    )


# ============================================================
# 2. CREATE S3 CLIENT
# ============================================================

s3_client = boto3.client(
    "s3",
    region_name="us-east-1",
    config=Config(
        signature_version="s3v4"
    )
)


# ============================================================
# 3. GENERATE NEW URLs FOR EVERY PDF
# ============================================================

refresh_started_at = datetime.now(timezone.utc)

url_updates = []
failures = []


for index, row in enumerate(pdf_records, start=1):

    s3_key = row["s3_key"]

    file_name = (
        row["file_name"]
        if row["file_name"]
        else s3_key.split("/")[-1]
    )

    try:

        new_url = s3_client.generate_presigned_url(
            "get_object",
            Params={
                "Bucket": S3_BUCKET,
                "Key": s3_key,
                "ResponseContentDisposition":
                    f'attachment; filename="{file_name}"'
            },
            ExpiresIn=URL_EXPIRATION_SECONDS
        )

        url_updates.append(
            (
                s3_key,
                new_url
            )
        )

    except Exception as e:

        failures.append(
            (
                s3_key,
                str(e)
            )
        )


    # Progress indicator
    if index % 250 == 0:
        print(
            f"Generated {index}/{len(pdf_records)} URLs..."
        )


print("")
print(
    f"Successfully generated: {len(url_updates)}"
)

print(
    f"Failed:                 {len(failures)}"
)


# ============================================================
# 4. ABORT IF ANY URL FAILED
# ============================================================

# I prefer NOT partially updating the Delta table.
# If one URL fails, inspect the problem first.

if failures:

    print("\nFAILED RECORDS:")

    for s3_key, error in failures[:20]:
        print(f"{s3_key}")
        print(f"  -> {error}")

    raise Exception(
        f"{len(failures)} URLs failed to generate. "
        "Delta was NOT updated."
    )


# ============================================================
# 5. BUILD UPDATE DATAFRAME
# ============================================================

update_schema = StructType([
    StructField(
        "s3_key",
        StringType(),
        False
    ),
    StructField(
        "new_s3_download_url",
        StringType(),
        False
    )
])


updates_df = spark.createDataFrame(
    url_updates,
    schema=update_schema
)


print(
    f"\nUpdate DataFrame created: "
    f"{updates_df.count()} records"
)


# ============================================================
# 6. MERGE INTO DELTA
# ============================================================

delta_table = DeltaTable.forPath(
    spark,
    TRACKING_PATH
)


(
    delta_table.alias("target")

        .merge(
            updates_df.alias("source"),

            """
            target.s3_key = source.s3_key
            """
        )

        .whenMatchedUpdate(
            set={
                "s3_download_url":
                    "source.new_s3_download_url"
            }
        )

        .execute()
)


refresh_finished_at = datetime.now(timezone.utc)

elapsed_seconds = (
    refresh_finished_at -
    refresh_started_at
).total_seconds()


print("\n" + "=" * 100)
print("REFRESH COMPLETED")
print("=" * 100)

print(
    f"URLs refreshed : {len(url_updates)}"
)

print(
    f"Started        : {refresh_started_at}"
)

print(
    f"Finished       : {refresh_finished_at}"
)

print(
    f"Elapsed        : {elapsed_seconds:.2f} seconds"
)

print(
    f"URLs valid for : "
    f"{URL_EXPIRATION_SECONDS / 3600:.2f} hours"
)

print("=" * 100)

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Validate Refreshed URLs
import requests
from pyspark.sql.functions import rand


validation_df = (
    spark.read
         .format("delta")
         .load(TRACKING_PATH)
         .filter(
             "s3_download_url IS NOT NULL "
             "AND s3_download_url <> ''"
         )
         .orderBy(rand())
         .limit(10)
)

validation_rows = validation_df.collect()


print("=" * 100)
print("VALIDATING 10 RANDOM URLS")
print("=" * 100)


working = 0
failed = 0


for row in validation_rows:

    file_name = row["file_name"]
    url = row["s3_download_url"]

    try:

        # Only request first byte.
        # We do NOT download the entire PDF.
        response = requests.get(
            url,
            headers={
                "Range": "bytes=0-0"
            },
            stream=True,
            timeout=30
        )

        status = response.status_code

        response.close()


        if status in [200, 206]:

            print(
                f"✅ {status} | {file_name}"
            )

            working += 1

        else:

            print(
                f"❌ {status} | {file_name}"
            )

            failed += 1


    except Exception as e:

        print(
            f"❌ ERROR | {file_name}"
        )

        print(
            f"   {str(e)}"
        )

        failed += 1


print("\n" + "=" * 100)

print(
    f"Working : {working}"
)

print(
    f"Failed  : {failed}"
)

print("=" * 100)