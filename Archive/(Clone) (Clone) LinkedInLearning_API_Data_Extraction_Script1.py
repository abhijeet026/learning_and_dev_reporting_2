# Databricks notebook source
import requests
import json
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import lower, lit, col, from_unixtime, from_utc_timestamp, trim, when, regexp_replace, date_format
import boto3
import math
from datetime import datetime, timedelta
import concurrent.futures
import time
import threading
from threading import current_thread
from concurrent.futures import ThreadPoolExecutor
from pyspark.sql.functions import split, col, expr
# from urllib3.util import Retry
from requests.adapters import HTTPAdapter, Retry
import json
from pyspark.sql.functions import regexp_extract, col
import pyspark.sql.functions as F

# COMMAND ----------

# TODO: filter json response to only include records with lastUpdatedAt >= startedAt
# final_data = [record for record in final_data if 'lastUpdatedAt' in record and datetime.strptime(record['lastUpdatedAt'], '%Y-%m-%d') >= startedAt and datetime.strptime(record['lastUpdatedAt'], '%Y-%m-%d') <= datetime.utcnow()]
# final_data = [record for record in final_data if 'lastEngagedAt' in record and datetime.strptime(record['lastEngagedAt'], '%Y-%m-%d') >= startedAt and datetime.strptime(record['lastEngagedAt'], '%Y-%m-%d') <= datetime.utcnow()]

# COMMAND ----------

#Maintains The Each Step Of The Main Pipeline Execution Used For Logging (Optional)
message=''
def step_control_log(log):
  global message
  message+= "\n" +log.replace("'","")
print("hello")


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

params = {
    's3_bucket': 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1',
    'archive_location': 'corp_us_raw/DDTLearningAnalyticsHub/archive/LinkedInLearning/',
    'folder_location': 'corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_Assets/',
    'entity_name': 'LinkedInLearning',
    'linkedinlearning_secrets_arn': 'arn:aws:secretsmanager:us-east-1:263789222982:secret:CORP_DATA_DIGITAL_LINKEDIN_LEARNING_SECRETMANAGER-pHw2tl',
    'translation_hub_secrets_arn': 'arn:aws:secretsmanager:us-east-1:263789222982:secret:CORP-DATA-DIGITAL-TAKEDA-TRANSLATOR-HUB-SECRETMANAGER-EqirdK',
    'endpoint_name': 'assets',
    'batch_name': 'CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION',
    'App_Id': 'CORP-DATA-DIGITAL'
}

# COMMAND ----------

# params = {
#     's3_bucket': 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1',
#     'archive_location': 'corp_us_raw/DDTLearningAnalyticsHub/archive/LinkedInLearning/',
#     'folder_location': 'corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/',
#     'entity_name': 'LinkedInLearning',
#     'linkedinlearning_secrets_arn': 'arn:aws:secretsmanager:us-east-1:263789222982:secret:CORP_DATA_DIGITAL_LINKEDIN_LEARNING_SECRETMANAGER-pHw2tl',
#     'translation_hub_secrets_arn': 'arn:aws:secretsmanager:us-east-1:263789222982:secret:CORP-DATA-DIGITAL-TAKEDA-TRANSLATOR-HUB-SECRETMANAGER-EqirdK',
#     'endpoint_name': 'ActivityReports',
#     'batch_name': 'CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ACTIVITYREPORTS-API-INGESTION',
#     'App_Id': 'CORP-DATA-DIGITAL'
# }

# COMMAND ----------

s3_bucket = params['s3_bucket']
folder_location = params['folder_location']
archive_location = params['archive_location']
entity_name = params['entity_name']
batch_name = params['batch_name']
app_id = params['App_Id']
endpoint_name = params['endpoint_name'] 
linkedinlearning_secrets_arn = params['linkedinlearning_secrets_arn']
linkedinlearning_secrets_arn  = linkedinlearning_secrets_arn.replace("'", "")
translation_hub_secrets_arn = params['translation_hub_secrets_arn']
translation_hub_secrets_arn  = translation_hub_secrets_arn.replace("'", "")

# COMMAND ----------

spark.conf.set("spark.sql.parquet.mergeSchema", "true")
spark.conf.set("spark.sql.parquet.enableVectorizedReader","false")
spark.conf.set("spark.databricks.delta.rowLevelConcurrencyPreview" , "true")
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

# COMMAND ----------

"""notebook parameters"""
try:
    has_error = False
    error_txt = ""

    # s3_bucket = dbutils.widgets.get('s3_bucket')
    # folder_location = dbutils.widgets.get('folder_location')
    # archive_location = dbutils.widgets.get('archive_location')
    # entity_name = dbutils.widgets.get('entity_name')
    # batch_name = dbutils.widgets.get('batch_name')
    # app_id = dbutils.widgets.get('App_Id')
    # endpoint_name = dbutils.widgets.get('endpoint_name') 
    # linkedinlearning_secrets_arn = dbutils.widgets.get('linkedinlearning_secrets_arn')
    # linkedinlearning_secrets_arn  = linkedinlearning_secrets_arn.replace("'", "")
    # translation_hub_secrets_arn = dbutils.widgets.get('translation_hub_secrets_arn')
    # translation_hub_secrets_arn  = translation_hub_secrets_arn.replace("'", "")
    
    
    step_control_log("s3_bucket is :"+s3_bucket)
    step_control_log("folder_location is: "+folder_location)
    step_control_log("archive_location is: "+archive_location)
    step_control_log("entity_name is: "+entity_name)
    step_control_log("batch_name is: "+batch_name)
    step_control_log("app_id is: "+app_id)
    step_control_log("endpoint_name is: "+endpoint_name)
    step_control_log('linkedinlearning_secrets_arn is:' + linkedinlearning_secrets_arn)
    step_control_log('translation_hub_secrets_arn is:' + translation_hub_secrets_arn)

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
    
    step_control_log("Secrets obtained from LinkedIn secret manager")
    close_client(client)
except Exception as e:
    step_control_log("Error while reading the values from secret manager:" + str(e))
    raise e 

# COMMAND ----------

try:
    get_secret_value_response = client.get_secret_value(SecretId=translation_hub_secrets_arn)
    secval=json.loads(get_secret_value_response['SecretString'])

    translation_api_base_url = secval['base_url']
    subscription_key = secval['subscription_key']
    subscription_region = secval['subscription_region']
    
    step_control_log("Secrets obtained from Translation Hub secret manager")

except Exception as e:
    step_control_log("Error while reading the values from secret manager:" + str(e))
    raise e 

# COMMAND ----------

# client_id / client_secret are read from AWS Secrets Manager (secval) above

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

        cols = list(data[0].keys())
        # print(cols)
        # cols = data.columns
        step_control_log("List of columns obtained from the data")
        audit_cols = ["aud_batch_load_wid", "aud_file_nm", "aud_load_dts", "aud_row_status_ind", "aud_src_sys_id", "aud_upd_dts"]
        final_cols = cols + audit_cols
        step_control_log("Final column set prepared by adding the audit columns")
        # CREATE SCHEMA IF NOT EXISTS customer_sc;
        schema = StructType([StructField(col, StringType(), nullable=True) for col in final_cols])
        step_control_log("Schema created from the final columns")
        df = spark.createDataFrame(data, schema=schema)

        return df
    
    except Exception as e:
        step_control_log("There is some error in creating the Dataframe from the final data.")
        step_control_log(str(e))

# COMMAND ----------

def find_missing_dates():
    from pyspark.sql.functions import col, lit, year
    from pyspark.sql.types import StructType, StructField, TimestampType
    import pandas as pd
    
    selectQuery = ("Select MAX(CAST(TRIM(lastEngagedAt) AS TIMESTAMP)) AS max_aud_load_date, "
                   "MIN(CAST(TRIM(lastEngagedAt) AS TIMESTAMP)) AS min_aud_load_date "
                   "from corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports")
    selectQuery2 = "Select * from corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports"

    try:
        # Execute the SQL query
        res = spark.sql(selectQuery)
        # Extract the max_date_completed value
        max_aud_load_date = res.collect()[0]['max_aud_load_date']
        min_aud_load_date = res.collect()[0]['min_aud_load_date']
        
        df = spark.sql(selectQuery2)
        
        # Generate a DataFrame with all dates in the range {min_aud_load_date}
        date_range = [(date,) for date in pd.date_range(min_aud_load_date, max_aud_load_date, freq='D')]
        schema = StructType([StructField("LastEngagedAt", TimestampType(), True)])
        all_dates = spark.createDataFrame(date_range, schema)
        
        # Find missing dates
        missing_dates = all_dates.join(df, on="LastEngagedAt", how="left_anti")
        
        return missing_dates.count(), [row['LastEngagedAt'].strftime("%Y-%m-%d %H:%M:%S") for row in missing_dates.collect()]
    
    except Exception as e:
        raise e

# Example usage
# find_missing_dates()

# COMMAND ----------

from datetime import datetime, timedelta

def get_date_ranges():
    startDate = datetime.strptime("2024-03-01 00:00:00", "%Y-%m-%d %H:%M:%S")
    endDate = datetime.now().replace(second=0, microsecond=0)
    # endDate = datetime.strptime("2024-02-01 00:00:00", "%Y-%m-%d %H:%M:%S")
    endDate = datetime.strptime("2024-04-01", "%Y-%m-%d")
    date_ranges = []

    while startDate <= endDate:
        date_ranges.append(startDate.strftime("%Y-%m-%d %H:%M:%S"))
        # adding 1 day time interval
        startDate += timedelta(days=1)

    print("endDate", endDate.strftime("%Y-%m-%d %H:%M:%S"))
    # print("date_ranges", date_ranges)
    # step_control_log("StartedAt timestamp ranges: " + ", ".join(date_ranges))
    return(date_ranges)

get_date_ranges()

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
            retries = Retry(total=50,
                backoff_factor=0.1,
                status_forcelist=[ 500, 502, 503, 504 ])
            cls._session.mount('http://', HTTPAdapter(max_retries=retries))
            cls._session.mount('https://', HTTPAdapter(max_retries=retries))
        return cls._session


def get_api_response(api_url, access_token):
    retries = 10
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
                time.sleep(50)
            else:
                print(f"Error in API call, status code: {res.status_code}")
                time.sleep(20)
            retries -= 1
        except requests.ConnectionException as e:
            print(f"Connection exception: {str(e)}")
            retries -= 1
            if retries == 0:
                raise
    raise Exception("Max retries exceeded.")

# COMMAND ----------

def save_to_s3(final_data, bucket_name,file_key):
    # Initialize the S3 session and resource
    session = boto3.session.Session()
    s3 = session.resource('s3')
    get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
    s3object = s3.Object(bucket_name, file_key)

    # Read the existing data from the S3 object

    s3_response = s3object.get()
    existing_data = json.loads(s3_response['Body'].read().decode('utf-8'))


    # Append the new data to the existing data
    existing_data.extend(final_data)
    
    # Write the combined data back to the S3 object
    s3object.put(Body=(bytes(json.dumps(existing_data).encode('UTF-8'))))
    close_client(client)
    step_control_log("Raw data saved to S3")

# COMMAND ----------

def order_json_by_date(json_data, date_key):
    try:
        ordered_data = sorted(json_data, key=lambda x: datetime.strptime(x[date_key], '%Y-%m-%d %H:%M:%S'), reverse=True)
        return ordered_data
    except Exception as e:
        print(f"Error ordering JSON data: {str(e)}")
        return json_data

# COMMAND ----------

from pyspark.sql.functions import explode_outer
def format_activity_data(final_data):
    # Extract learner details
    content_details = final_data.selectExpr("contentDetails.*", "*").withColumnRenamed("name", "contentName")
    learner_details = content_details.select(
        col("learnerDetails.entity.profileUrn").alias("profileUrn"),
        "learnerDetails.*","*")

    learner_details2 = learner_details.groupBy("profileUrn").agg(
        concat_ws(", ", flatten(collect_list(col("enterpriseGroups")))).alias("enterpriseGroups")
    )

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
    return_df = getTranslated(Course_df)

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
    startedAt = datetime.strptime(startedAt, '%Y-%m-%d %H:%M:%S')
    # Remove the seconds and microseconds
    startedAt = startedAt.replace(hour=0, minute=0, second=0, microsecond=0)
    # Convert to timestamp in milliseconds
    startedAt = int(startedAt.timestamp() * 1000)

    initial_url = base_url + "learningActivityReports?aggregationCriteria.primary=INDIVIDUAL&aggregationCriteria.secondary=CONTENT&q=criteria&contentSource=ALL_SOURCES&start=0&assetType=" + str(assetType) + "&startedAt=" + str(startedAt) +"&timeOffset.unit=WEEK&timeOffset.duration=2&count=1000"
    step_control_log("Initial url: "+initial_url)
    step_control_log("access_token: "+access_token)
    
    res = get_api_response(initial_url, access_token)
    print(res)
    # order_json_by_date(final_data,"latestDataAt")
    # appending the data in a list
    bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
    file_key = 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_raw.json'
    save_to_s3(res.get('elements', []), bucket_name,file_key)
    # getting the total record count from the initial url
    total_count = res.get('paging', {}).get('total', 0)
    step_control_log("Total record count from above url: "+ str(total_count))

    # getting the page count, as we will be fetching 1000 records in a single request
    page_count = math.ceil(int(total_count)/1000)
    step_control_log("Total page count obtained from record count: " + str(page_count))
    # Save raw data to S3
    session = boto3.session.Session()
    s3 = session.resource('s3')
    get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
    # looping over the pages to get all the data (pagination)
    for page_no in range(1, page_count):
        start_param = str(page_no*1000)
        api_url =  base_url +"learningActivityReports?aggregationCriteria.primary=INDIVIDUAL&aggregationCriteria.secondary=CONTENT&q=criteria&contentSource=ALL_SOURCES&count=1000&start=" + str(start_param) + "&assetType="  + str(assetType) + "&startedAt=" + str(startedAt) +"&timeOffset.unit=WEEK&timeOffset.duration=2"
        # print("second url")
        res = get_api_response(api_url, access_token)
        print(res)
        save_to_s3(res.get('elements', []), bucket_name,file_key)
    # display(api_responses)
        step_control_log("Raw data saved to S3")
        

# COMMAND ----------

def get_pagination(access_token, assetType, startedAt):
    # preparing teh initial url
    from datetime import datetime
    combined_api_responses= []
    page_ranges =[]
    # startedAt = date_ranges[0]
    startedAt = datetime.strptime(startedAt, '%Y-%m-%d %H:%M:%S')
    # Remove the seconds and microseconds
    startedAt = startedAt.replace(hour=0, minute=0, second=0, microsecond=0)
    # Convert to timestamp in milliseconds
    startedAt = int(startedAt.timestamp() * 1000)
    
    initial_url = base_url + "learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=0&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)"
    # &assetFilteringCriteria.lastModifiedAfter="+str(startedAt)

    print("Initial url: "+initial_url)
    print("Initial url: ", initial_url)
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
    
    formatted_data = final_data.selectExpr(
    "urn",
    "split(urn, ':')[-1] as contentId",
    f"'{assetType}' as assetType",
    "details.lastUpdatedAt as lastUpdatedAt",
    "details.publishedAt as publishedAt",
    "details.retiredAt as retiredAt",
    "details.timeToComplete.unit as timeToCompleteUnit",
    "details.timeToComplete.duration as timeToCompleteDuration",
    "details.classifications as classifications"
    ).withColumn(
        "contentId", F.expr("regexp_replace(contentId, '\\)$', '')")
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
    ).withColumn(
        "timeToComplete", F.expr("""
            case
                when lower(timeToCompleteUnit) = 'second' then timeToCompleteDuration
                when lower(timeToCompleteUnit) = 'minute' then timeToCompleteDuration * 60
                when lower(timeToCompleteUnit) = 'hour' then timeToCompleteDuration * 3600
                else null
            end
        """)
    ).drop("timeToCompleteUnit", "timeToCompleteDuration", "classifications")

    step_control_log("Data successfully read from S3.")
    display(formatted_data)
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
    step_control_log("Dataframe created from the data obtained from the API response.")

    translated_udf = F.udf(lambda x: translate_text(x) if x is not None else None, StringType())

    subject_df_Null = df.withColumn("subject", translated_udf(F.col("subject"))) \
                        .withColumn("topic", translated_udf(F.col("topic"))) \
                        .withColumn("path", translated_udf(F.col("path")))
    display(subject_df_Null)

    date_columns = ["lastUpdatedAt", "publishedAt", "retiredAt"]
    # converting the epoch timestamp column values in PST timezone
    for col_name in date_columns:
        subject_df_Null = subject_df_Null.withColumn(col_name, convert_to_pst(F.col(col_name)))
        # converting the column datatype back to string
        subject_df_Null = subject_df_Null.withColumn(col_name, F.date_format(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        step_control_log(f"Column {col_name} converted to PST and formatted.")
    return subject_df_Null

# COMMAND ----------

def fetch_learning_assets_data(startedAt,page_no, assetType, access_token):
    """function to get the API response from learningAssets endpoint"""
    ## TODO: Verify the paging method and implement it
    # api_responses = []
    startedAt = datetime.strptime(startedAt, '%Y-%m-%d %H:%M:%S')
    startedAt = int(startedAt.timestamp() * 1000)
    # preparing the initial url
    initial_url = base_url + "learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=0&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)"
    # &assetFilteringCriteria.lastModifiedAfter="+str(startedAt)
    
    print("Initial url: "+initial_url)
    print("access_token: "+access_token)
    res = get_api_response(initial_url, access_token)
    res['assetType'] = assetType
    bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
    file_key= 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_raw.json'
    
    save_to_s3(res.get('elements', []), bucket_name,file_key)
  
    total_count = res.get('paging', {}).get('total', 0)
    print("Total record count from above url: "+ str(total_count))
    
    # getting the page count, as we will be fetching 100 records in a single request
    page_count = math.ceil(int(total_count)/100)
    print("Total page count obtained from record count: " + str(page_count))

    # looping over the pages to get all the data (pagination)
    for page_no in range(1, page_count):
        start_param = str(page_no*100)
        api_url =  base_url +"learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=" + start_param + "&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)"
        # &assetFilteringCriteria.lastModifiedAfter="+str(startedAt)
        
        print("Fetching data from url: " + api_url)
        res = get_api_response(api_url, access_token)
        res['assetType'] = assetType
        save_to_s3(res.get('elements', []), bucket_name,file_key)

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

# def format_learning_full_assets_reports_data():
#     try:
#         session = boto3.session.Session()
#         client = session.client(service_name='secretsmanager', region_name='us-east-1')
#         get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
#         s3 = session.resource('s3')
#         s3object = s3.Object('tpc-aws-ted-dev-edpp-raw-corp-us-east-1', 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_formatted_raw.json')
#         s3_response = s3object.get()
#         final_data = json.loads(s3_response['Body'].read().decode('utf-8'))
#         final_data =order_json_by_date(final_data)
#         step_control_log("Data successfully read from S3.")
#         # preparing the dataframe from the obtained data
#         df = create_df(final_data)
        
#         step_control_log("Dataframe created from the data obtained from the API response.")
#     except Exception as e:
#         step_control_log(f"Error occurred during the data processing: {str(e)}")
#         raise e
    
#     translated_udf = F.udf(lambda x: translate_text(x) if x is not None else None, StringType())
# # Register the UDF
# # translated_udf = udf(translate_text, StringType())

#     subject_df_Null = df.withColumn("subject", translated_udf(F.col("subject"))) \
#                             .withColumn("topic", translated_udf(F.col("topic"))) \
#                             .withColumn("path", translated_udf(F.col("path")))
#     subject_df_Null.display()
#     date_columns = ["lastUpdatedAt", "publishedAt", "retiredAt"]
#     # converting the epoch timestamp column values in PST timezone
#     for col_name in date_columns:
#         subject_df_Null = subject_df_Null.withColumn(col_name, convert_to_pst(col(col_name)))
#         # converting the column datatype back to string
#         subject_df_Null = subject_df_Null.withColumn(col_name, date_format(col(col_name), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
#         step_control_log(f"Column {col_name} converted to PST and formatted.")
#     return(subject_df_Null)

# COMMAND ----------

# def format_learning_full_activity_reports_data(bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1', file_key= 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_formatted_raw.json' ):
#     try:
#         # print("Inside format_learning_full_activity_reports_data")
#         # session = boto3.session.Session()
#         # client = session.client(service_name='secretsmanager', region_name='us-east-1')
#         # get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
#         # s3 = session.resource('s3')
#         # s3object = s3.Object(bucket_name,file_key)
#         # s3_response = s3object.get()
#         # final_data = json.loads(s3_response['Body'].read().decode('utf-8'))
#         # final_data =
#         # print(final_data)
#         print("Data successfully read from S3.")
#         # preparing the dataframe from the obtained data
#         df = create_df(final_data)
#         # df.display()
#         print("Dataframe created from the data obtained from the API response.")
#     except Exception as e:
#         print(f"Error occurred during the data processing: {str(e)}")
#         raise e

    
#     # display(df)
 
#     return(df)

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
                
                step_control_log('Error in translating the Course name:'+ str(text))
                raise ValueError('Error in translating the Course name. Translation result is empty for input text: '+ str(text)) 

            step_control_log('Error in translating the Course name:'+ str(text))
            raise ValueError('Error in translating the Course name:'+ str(text)) 

    except requests.exceptions.RequestException as req_err:
        step_control_log('Error in making the translation request: ' + str(req_err))
        raise req_err

    except (ValueError, KeyError) as value_err:
        step_control_log('Error in translating the Course name: ' + str(text))
        raise value_err

    except Exception as e:
        step_control_log('An unexpected error occurred in translating the Course name: ' + str(e))
        raise e

# COMMAND ----------

def getTranslated(Course_df):
    """function to get the translated course names df from the source course df"""

    # Register the translation UDF
    translated_udf = udf(translate_text, StringType())

    # getting the stored course name and its translation from the reference table
    CourseName_NLP = spark.sql("SELECT distinct Course_name,Course_Name_English FROM corp_us_hub.Ref_Hub_Corp_DD_Learning_CourseName_NLP_Glbl")
    step_control_log("Data obtained from the reference table")
    Course_df = Course_df.join(CourseName_NLP, Course_df.Course_title_src ==  CourseName_NLP.Course_name,"left")
    step_control_log("Course df data joined with the reference table")
    Course_df = Course_df.drop(Course_df.Course_name)
    step_control_log("Course name column removed from Course_df")

    Course_df_Null = Course_df.filter(col("Course_Name_English").isNull())
    Course_df_NotNull = Course_df.filter(col("Course_Name_English").isNotNull())
    step_control_log("Filtered the Course df data based on null present in Course_Name_english column")

    Course_df_Null = Course_df_Null.drop(Course_df_Null.Course_Name_English).withColumn("Course_title_src", regexp_replace(col("Course_title_src"), "\\.", "@qwerty@"))
    step_control_log("Required text replacement done for course_df_null df")

    Course_df_Null = Course_df_Null.repartition(5)
    Course_df_Null = Course_df_Null.withColumn("Course_Name_English", translated_udf(col("Course_title_src")))
    step_control_log("Required translation done for course names.")
    Course_df_Null = Course_df_Null.repartition(1).withColumn("Course_Name_English", regexp_replace(col("Course_Name_English"), "@qwerty@", ".")).withColumn("Course_Name_English", regexp_replace(col("Course_Name_English"), " @ qwerty @", ".")).withColumn("Course_title_src", regexp_replace(col("Course_title_src"), "@qwerty@", "."))

    if not Course_df_Null.rdd.isEmpty():
        new_df = Course_df_Null.replace('nan', 'null')
        new_df = new_df.withColumnRenamed("Course_title_src","Course_name").distinct()
        # writing the new translated course names and translated text in reference table
        new_df.write.format("delta").mode("append").option("mergeSchema","true").saveAsTable("corp_us_hub.Ref_Hub_Corp_DD_Learning_CourseName_NLP_Glbl")
        step_control_log("Translation done!")
        step_control_log(str(datetime.utcnow()) + ' - Writing Translated data in reference table done')

    Course_df = Course_df_Null.unionAll(Course_df_NotNull)
    Course_df = Course_df.replace('nan', 'null').distinct()

    return Course_df

# COMMAND ----------

def archive_file(bucket_name, key, destination):
    """function to archive the file in archive folder
    :param bucket_name: bucket to be used
    :param key: directory path of file
    :param destination: path where the file is to copied
    """

    copy_source = {'Bucket': bucket_name, 'Key': key}
    try:
        # copy the zip from source location to the destination path where it is to be archived
        step_control_log("destination path is: "+destination)
        obj = s3_resource.Object(bucket_name, destination).copy_from(CopySource=copy_source)
        step_control_log("Archive is success")
    except Exception as e:
        step_control_log("Error occurred while archiving the file:" + str(e))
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

from pyspark.sql.types import TimestampType

def fix_date(final_data, date_col):
    for data in final_data:
        if isinstance(data[date_col], int):
            data[date_col] = convert_to_pst(data[date_col])
        elif isinstance(data[date_col], TimestampType):
            pass
        else:
            final_data.remove(data)

# COMMAND ----------

from pyspark.sql.functions import concat_ws, flatten, collect_list, col, lit


# COMMAND ----------

try:
    # generate an access token
    access_token = generate_access_token()
    print("Access token generated")
    print(access_token)

    # get required date ranges 
    date_ranges = get_date_ranges()
    
    startedAt = date_ranges[0]
    print(startedAt)
    # defining the different asset types for which data needs to be fetched
    assetTypes = ["COURSE","LEARNING_PATH"]
    final_data = []

    if endpoint_name.lower() == "activityreports":
        for assetType in assetTypes:
            print("Asset type for current execution: " + str(assetType))
            for startedAt in date_ranges:
                fetch_learning_activity_reports_data(startedAt, assetType, access_token)

        s3path = 's3://tpc-aws-ted-dev-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_raw.json'
        final_data = spark.read.json(s3path)
        final_data = format_activity_data(final_data)
        print("Finished processing activity reports data")

    elif endpoint_name.lower() == "assets":
        for assetType in assetTypes:
            print("Asset type for current execution: ", str(assetType))
            step_control_log('Started at')
            page_ranges = get_pagination(access_token, assetType, startedAt)
            for page_range in page_ranges:
                for page_no in range(page_range[0], page_range[1]+1):
                    fetch_learning_assets_data(startedAt, page_no, assetType, access_token)

            s3path = 's3://tpc-aws-ted-dev-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_raw.json'
            final_data = spark.read.json(s3path)
            final_data = format_assets_data(final_data)
            print("Finished processing assets data")

    spark.catalog.clearCache()

    try: 
        selectQuery = "SELECT Batch_Run_Id||'-12345' Batch_Run_Id FROM eds_us_lake_cdp.cdp_batch_log WHERE Batch_Status = 'IN PROGRESS' and Batch_Id in (select  batch_id from eds_us_lake_cdp.batch_metadata where batch_name = '{}' and app_id = '{}')".format(batch_name, 'CORP-DATA-DIGITAL')
        app_id ='CORP-DATA-DIGITAL'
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

    file_name = entity_name + "_" + endpoint_name +  "_API_Internal" + ".parquet"
    print("target file name is:" + file_name)
    s3_path = "s3://" + s3_bucket + "/" + folder_location
    print("s3 path used for writing is:" + s3_path)

    updated_df = df.withColumn("aud_batch_load_wid", lit(aud_batch_load_wid)) \
                   .withColumn("aud_file_nm", lit(file_name)) \
                   .withColumn("aud_load_dts", lit(str(session_time_stamp))) \
                   .withColumn("aud_row_status_ind", lit('0')) \
                   .withColumn("aud_src_sys_id", lit(app_id)) \
                   .withColumn("aud_upd_dts", lit(str(session_time_stamp)))

    updated_df.repartition(2).write.mode("append").option("mergeSchema", "true").parquet(s3_path)
    print("parquet write successful")

except Exception as e:
    print("exception came in")
    print(f"Error occurred during the data processing: {str(e)}")
    raise e

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports (
# MAGIC   profileUrn STRING,
# MAGIC   contentUrn STRING,
# MAGIC   email STRING,
# MAGIC   name STRING,
# MAGIC   uniqueUserId STRING,
# MAGIC   contentProviderName STRING,
# MAGIC   contentName STRING,
# MAGIC   latestDataAt LONG,
# MAGIC   contentId STRING,
# MAGIC   lastEngagedAt STRING,
# MAGIC   firstEngagedAt STRING,
# MAGIC   assetType STRING,
# MAGIC   progressPercentage LONG,
# MAGIC   numberOfAssessmentsCompleted LONG,
# MAGIC   dateCompleted STRING,
# MAGIC   secondsViewed LONG,
# MAGIC   contentNameEnglish STRING,
# MAGIC   aud_batch_load_wid STRING,
# MAGIC   aud_file_nm STRING,
# MAGIC   aud_load_dts STRING,
# MAGIC   aud_row_status_ind STRING,
# MAGIC   aud_src_sys_id STRING,
# MAGIC   aud_upd_dts STRING)
# MAGIC USING PARQUET
# MAGIC LOCATION 's3://tpc-aws-ted-dev-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/'

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports_bkp20250218 (
# MAGIC   profileUrn STRING,
# MAGIC   contentUrn STRING,
# MAGIC   email STRING,
# MAGIC   name STRING,
# MAGIC   uniqueUserId STRING,
# MAGIC   contentProviderName STRING,
# MAGIC   contentName STRING,
# MAGIC   latestDataAt LONG,
# MAGIC   contentId STRING,
# MAGIC   lastEngagedAt STRING,
# MAGIC   firstEngagedAt STRING,
# MAGIC   assetType STRING,
# MAGIC   progressPercentage LONG,
# MAGIC   numberOfAssessmentsCompleted LONG,
# MAGIC   dateCompleted STRING,
# MAGIC   secondsViewed LONG,
# MAGIC   contentNameEnglish STRING,
# MAGIC   aud_batch_load_wid STRING,
# MAGIC   aud_file_nm STRING,
# MAGIC   aud_load_dts STRING,
# MAGIC   aud_row_status_ind STRING,
# MAGIC   aud_src_sys_id STRING,
# MAGIC   aud_upd_dts STRING)
# MAGIC USING PARQUET
# MAGIC LOCATION 's3://tpc-aws-ted-dev-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_Activity_bkp20250218'

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, LongType
from pyspark.sql.functions import col, to_date

s3_path = 's3://tpc-aws-ted-dev-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/'

schema = StructType([
    StructField("profileUrn", StringType(), True),
    StructField("contentUrn", StringType(), True),
    StructField("email", StringType(), True),
    StructField("name", StringType(), True),
    StructField("uniqueUserId", StringType(), True),
    StructField("contentProviderName", StringType(), True),
    StructField("contentName", StringType(), True),
    StructField("latestDataAt", LongType(), True),
    StructField("contentId", StringType(), True),
    StructField("lastEngagedAt", StringType(), True),
    StructField("firstEngagedAt", StringType(), True),
    StructField("assetType", StringType(), True),
    StructField("progressPercentage", LongType(), True),
    StructField("numberOfAssessmentsCompleted", LongType(), True),
    StructField("dateCompleted", StringType(), True),
    StructField("secondsViewed", LongType(), True),
    StructField("contentNameEnglish", StringType(), True),
    StructField("aud_batch_load_wid", StringType(), True),
    StructField("aud_file_nm", StringType(), True),
    StructField("aud_load_dts", StringType(), True),
    StructField("aud_row_status_ind", StringType(), True),
    StructField("aud_src_sys_id", StringType(), True),
    StructField("aud_upd_dts", StringType(), True)
])

df = spark.read.schema(schema).option("rescuedDataColumn", "_rescued_data").parquet(s3_path)
filtered_df = df.filter(
    to_date(col("lastEngagedAt").cast("timestamp")).between('2024-04-01', '2024-05-01')
).dropDuplicates(['profileUrn', 'contentUrn']).orderBy(col('lastEngagedAt').desc())
display(filtered_df.groupBy(['assetType']).count())

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports 
# MAGIC SELECT profileUrn,
# MAGIC   contentUrn,
# MAGIC   email,
# MAGIC   name,
# MAGIC   uniqueUserId,
# MAGIC   contentProviderName,
# MAGIC   contentName,
# MAGIC   latestDataAt,
# MAGIC   contentId,
# MAGIC   lastEngagedAt,
# MAGIC   firstEngagedAt,
# MAGIC   assetType,
# MAGIC   progressPercentage,
# MAGIC   numberOfAssessmentsCompleted,
# MAGIC   dateCompleted,
# MAGIC   secondsViewed,
# MAGIC   contentNameEnglish,
# MAGIC   aud_batch_load_wid,
# MAGIC   aud_file_nm,
# MAGIC   aud_load_dts,
# MAGIC   aud_row_status_ind,
# MAGIC   aud_src_sys_id,
# MAGIC   aud_upd_dts
# MAGIC FROM corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports_bkp20250218;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT name, email, contentName, contentUrn, contentId, assetType,
# MAGIC            firstEngagedAt, lastEngagedAt, dateCompleted, progressPercentage
# MAGIC FROM
# MAGIC     corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports
# MAGIC WHERE
# MAGIC     lastEngagedAt LIKE '2024-04%'
# MAGIC AND assetType != 'VIDEO'

# COMMAND ----------

df.write.mode("overwrite").parquet("s3://tpc-aws-ted-dev-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_Activity_bkp20250218")

# COMMAND ----------

df.display()

# COMMAND ----------

updated_df.drop("contentDetails","learnerDetails","enterpriseGroups","activities","entity","activity","locale").repartition(2).write.mode("append").option("mergeSchema", "true").parquet(s3_path)

# COMMAND ----------

# MAGIC %sql
# MAGIC REFRESH corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SELECT min(cast(firstEngagedAt as timestamp)), max(cast(aud_upd_dts as timestamp))
# MAGIC SELECT *
# MAGIC FROM
# MAGIC     corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports
# MAGIC     WHERE firstEngagedAt LIKE '1969-12%'
# MAGIC AND assetType != 'VIDEO'

# COMMAND ----------

!pip install import-ipynb



# COMMAND ----------

import import_ipynb

# COMMAND ----------

import 

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM
# MAGIC     corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports
# MAGIC     WHERE email = 'naotsugu.oyama@takeda.com'

# COMMAND ----------

try:
    main()

except Exception as e:
    #Any Error In The User's Code 
    # Will Execute This Block And Updating The Default error_msg Value In The Dictionary
    print(e)
    step_control_log("Exception came, the error is :"+str(e))
    return_dict.update({"error_msg":str(e)})
    raise e

finally:
    #The Notebook Exit Command Will Exit Once The User's Code Is Executed And It Returns The User-Updated Dictionary In String Format
    return_dict.update({"message":message})
    dbutils.notebook.exit(json.dumps(return_dict))
    print("finally executed")

# COMMAND ----------

# Execute SQL command using Spark
df = spark.sql("""
    SELECT *
FROM
    corp_us_raw.Corp_DD_Learning_LinkedInLearning_Asssets
    WHERE lastEngagedAt LIKE '2024-04%'
AND assetType != 'VIDEO'
""")
 
# Convert Spark DataFrame to Pandas DataFrame
pd_df = df.toPandas()
 
# Get the length of the Pandas DataFrame
length = len(pd_df)
print(length)
pd_df['lastEngagedAt'] = pd.to_datetime(pd_df['lastEngagedAt'])
 
# Find the min and max dates
min_date = pd_df['lastEngagedAt'].min()
max_date = pd_df['lastEngagedAt'].max()
 
print("Minimum Date:", min_date)
print("Maximum Date:", max_date)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM
# MAGIC     corp_us_raw.Corp_DD_Learning_LinkedInLearning_Assets
# MAGIC     WHERE lastUpdatedAt LIKE '2024-04%'
# MAGIC AND assetType != 'VIDEO'

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table corp_us_raw.Corp_DD_Learning_LinkedInLearning_Assets;
# MAGIC CREATE TABLE corp_us_raw.Corp_DD_Learning_LinkedInLearning_Assets (
# MAGIC   Urn STRING,
# MAGIC   contentId STRING,
# MAGIC   assetType STRING,
# MAGIC   skills STRING,
# MAGIC   lastUpdatedAt STRING,
# MAGIC   publishedAt STRING,
# MAGIC   retiredAt STRING,
# MAGIC   timeToComplete STRING,
# MAGIC   path string,
# MAGIC   topic string,
# MAGIC   subject string,
# MAGIC   aud_batch_load_wid STRING,
# MAGIC   aud_file_nm STRING,
# MAGIC   aud_load_dts STRING,
# MAGIC   aud_row_status_ind STRING,
# MAGIC   aud_src_sys_id STRING,
# MAGIC   aud_upd_dts STRING)
# MAGIC USING PARQUET
# MAGIC LOCATION 's3://tpc-aws-ted-prd-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_Assets';
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into corp_us_hub.Ref_hub_Corp_DD_Learning_LinkedInLearning_Assets_Glbl 
# MAGIC select Content_Urn, Content_ID, Content_Type, Course_Label, Last_Updated_At, Published_At, Retired_At, Duration_Hrs, 
# MAGIC "" as Source_System_Learning_Path, "" as Source_System_Topic, "" as Source_System_Subject, 
# MAGIC Unqe_Hsh_Key, Data_Hsh_Key, Ntrl_Hsh_Key, Aud_Ld_Dts, Aud_Ld_Usr_Id, Aud_Ld_Btch_Id, Aud_Ld_Job_Id, Aud_File_Nm, Aud_Src_Sys_Id 
# MAGIC from corp_us_hub.Ref_hub_Corp_DD_Learning_LinkedInLearning_Assets_Glbl_bkp20250215; 
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO corp_us_hub.Ref_hub_Corp_DD_Learning_LinkedInLearning_Assets_Glbl
# MAGIC SELECT
# MAGIC     Content_Urn,
# MAGIC     CAST(Content_ID AS INTEGER) as Content_ID,
# MAGIC     Content_Type,
# MAGIC     Course_Label,
# MAGIC     Last_Updated_At,
# MAGIC     Published_At,
# MAGIC     Retired_At,  
# MAGIC     Duration_Hrs,
# MAGIC     Source_System_Learning_Path,
# MAGIC     Source_System_Topic,
# MAGIC     Source_System_Subject,
# MAGIC     Unqe_Hsh_Key,
# MAGIC     Data_Hsh_Key,
# MAGIC     Ntrl_Hsh_Key,
# MAGIC     Aud_Ld_Dts,
# MAGIC     Aud_Ld_Usr_Id,
# MAGIC     Aud_Ld_Btch_Id,
# MAGIC     Aud_Ld_Job_Id,
# MAGIC     Aud_File_Nm,
# MAGIC     Aud_Src_Sys_Id
# MAGIC FROM (
# MAGIC     SELECT
# MAGIC         a.Content_Urn,
# MAGIC         CAST(a.Content_ID AS INTEGER) as Content_ID,
# MAGIC         a.Content_Type,
# MAGIC         a.Course_Label,
# MAGIC         a.Last_Updated_At,
# MAGIC         a.Published_At,
# MAGIC         a.Retired_At,  
# MAGIC         a.Duration_Hrs,
# MAGIC         a.Source_System_Learning_Path,
# MAGIC         a.Source_System_Topic,
# MAGIC         a.Source_System_Subject,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"), current_timestamp())) as Unqe_Hsh_Key,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"), NVL(a.Course_Label, "9999999"), NVL(a.Last_Updated_At, TO_DATE("9999-12-31")), NVL(a.Published_At, TO_DATE("9999-12-31")), NVL(a.Retired_At, TO_DATE("9999-12-31")), NVL(a.Duration_Hrs, "9999999"), NVL(a.Source_System_Learning_Path, "9999999"), NVL(a.Source_System_Topic, "9999999"), NVL(a.Source_System_Subject, "9999999"))) as Data_Hsh_Key,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"))) as Ntrl_Hsh_Key,
# MAGIC         a.Job_Start_Date_Time as Aud_Ld_Dts,
# MAGIC         "Tidal_SVC" as Aud_Ld_Usr_Id,
# MAGIC         a.batch_run_id as Aud_Ld_Btch_Id,
# MAGIC         a.job_run_id as Aud_Ld_Job_Id,
# MAGIC         a.Aud_File_Nm,
# MAGIC         "LinkedInLearning" as Aud_Src_Sys_Id,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"))) ORDER BY (SELECT NULL)) as rn
# MAGIC     FROM (SELECT
# MAGIC           TRIM(ldla.Urn) as Content_Urn,
# MAGIC           TRIM(ldla.contentId) as Content_ID,
# MAGIC           TRIM(ldla.assetType) as Content_Type,
# MAGIC           TRIM(ldla.skills) as Course_Label,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.lastUpdatedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Last_Updated_At,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.publishedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Published_At,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.retiredAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Retired_At,
# MAGIC           CAST(TRIM(ldla.timeToComplete) as decimal(10,2)) / 3600 as Duration_Hrs,
# MAGIC           ldla.path as Source_System_Learning_Path,
# MAGIC           ldla.topic as Source_System_Topic,
# MAGIC           ldla.subject as Source_System_Subject,
# MAGIC           ldla.aud_file_nm as Aud_File_Nm,
# MAGIC           job_log.Batch_Run_Id,
# MAGIC           job_log.Job_Run_Id,
# MAGIC           job_log.Job_Start_Date_Time
# MAGIC           FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets ldla
# MAGIC           LEFT JOIN eds_us_lake_cdp.cdp_job_log job_log
# MAGIC           ON job_log.Status = "IN PROGRESS"
# MAGIC           AND job_log.Batch_Run_Id = SUBSTRING_INDEX(ldla.aud_batch_load_wid, "-" || SUBSTRING_INDEX(ldla.aud_batch_load_wid, "-", -1), 1)
# MAGIC           AND job_log.Job_Id = (SELECT job_id FROM eds_us_lake_cdp.job_metadata WHERE job_name = "050-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION-LAKE-TO-HUB")
# MAGIC           WHERE CAST(UNIX_TIMESTAMP(ldla.aud_load_dts, "yyyy-MM-dd HH:mm:ss") as timestamp) = (SELECT MAX(CAST(UNIX_TIMESTAMP(aud_load_dts, "yyyy-MM-dd HH:mm:ss") as timestamp)) FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets)) a
# MAGIC           )
# MAGIC           WHERE rn = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC         a.Content_Urn,
# MAGIC         a.Content_ID,
# MAGIC         a.Content_Type,
# MAGIC         a.Course_Label,
# MAGIC         a.Last_Updated_At,
# MAGIC         a.Published_At,
# MAGIC         a.Retired_At,  
# MAGIC         a.Duration_Hrs,
# MAGIC         a.Source_System_Learning_Path,
# MAGIC         a.Source_System_Topic,
# MAGIC         a.Source_System_Subject,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"), current_timestamp())) as Unqe_Hsh_Key,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"), NVL(a.Course_Label, "9999999"), NVL(a.Last_Updated_At, TO_DATE("9999-12-31")), NVL(a.Published_At, TO_DATE("9999-12-31")), NVL(a.Retired_At, TO_DATE("9999-12-31")), NVL(a.Duration_Hrs, "9999999"), NVL(a.Source_System_Learning_Path, "9999999"), NVL(a.Source_System_Topic, "9999999"), NVL(a.Source_System_Subject, "9999999"))) as Data_Hsh_Key,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"))) as Ntrl_Hsh_Key,
# MAGIC         a.Job_Start_Date_Time as Aud_Ld_Dts,
# MAGIC         "Tidal_SVC" as Aud_Ld_Usr_Id,
# MAGIC         a.batch_run_id as Aud_Ld_Btch_Id,
# MAGIC         a.job_run_id as Aud_Ld_Job_Id,
# MAGIC         a.Aud_File_Nm,
# MAGIC         "LinkedInLearning" as Aud_Src_Sys_Id,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"))) ORDER BY (SELECT NULL)) as rn
# MAGIC     FROM (SELECT
# MAGIC           TRIM(ldla.Urn) as Content_Urn,
# MAGIC           CAST(TRIM(ldla.contentId) as integer) as Content_ID,
# MAGIC           TRIM(ldla.assetType) as Content_Type,
# MAGIC           TRIM(ldla.skills) as Course_Label,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.lastUpdatedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Last_Updated_At,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.publishedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Published_At,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.retiredAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Retired_At,
# MAGIC           CAST(TRIM(ldla.timeToComplete) as decimal(10,2)) / 3600 as Duration_Hrs,
# MAGIC           ldla.path as Source_System_Learning_Path,
# MAGIC           ldla.topic as Source_System_Topic,
# MAGIC           ldla.subject as Source_System_Subject,
# MAGIC           ldla.aud_file_nm as Aud_File_Nm,
# MAGIC           job_log.Batch_Run_Id,
# MAGIC           job_log.Job_Run_Id,
# MAGIC           job_log.Job_Start_Date_Time
# MAGIC           FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets ldla
# MAGIC           LEFT JOIN eds_us_lake_cdp.cdp_job_log job_log
# MAGIC           ON job_log.Status = "IN PROGRESS"
# MAGIC           AND job_log.Batch_Run_Id = SUBSTRING_INDEX(ldla.aud_batch_load_wid, "-" || SUBSTRING_INDEX(ldla.aud_batch_load_wid, "-", -1), 1)
# MAGIC           AND job_log.Job_Id = (SELECT job_id FROM eds_us_lake_cdp.job_metadata WHERE job_name = "050-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION-LAKE-TO-HUB")
# MAGIC           WHERE CAST(UNIX_TIMESTAMP(ldla.aud_load_dts, "yyyy-MM-dd HH:mm:ss") as timestamp) = (SELECT MAX(CAST(UNIX_TIMESTAMP(aud_load_dts, "yyyy-MM-dd HH:mm:ss") as timestamp)) FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets)) a
# MAGIC           

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC           TRIM(ldla.Urn) as Content_Urn,
# MAGIC           ldla.contentId as Content_ID,
# MAGIC           TRIM(ldla.assetType) as Content_Type,
# MAGIC           TRIM(ldla.skills) as Course_Label,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.lastUpdatedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Last_Updated_At,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.publishedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Published_At,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.retiredAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Retired_At,
# MAGIC           CAST(TRIM(ldla.timeToComplete) as decimal(10,2)) / 3600 as Duration_Hrs,
# MAGIC           ldla.path as Source_System_Learning_Path,
# MAGIC           ldla.topic as Source_System_Topic,
# MAGIC           ldla.subject as Source_System_Subject,
# MAGIC           ldla.aud_file_nm as Aud_File_Nm,
# MAGIC           job_log.Batch_Run_Id,
# MAGIC           job_log.Job_Run_Id,
# MAGIC           job_log.Job_Start_Date_Time
# MAGIC           FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets ldla
# MAGIC           LEFT JOIN eds_us_lake_cdp.cdp_job_log job_log
# MAGIC           ON job_log.Status = "IN PROGRESS"
# MAGIC           AND job_log.Batch_Run_Id = SUBSTRING_INDEX(ldla.aud_batch_load_wid, "-" || SUBSTRING_INDEX(ldla.aud_batch_load_wid, "-", -1), 1)
# MAGIC           AND job_log.Job_Id = (SELECT job_id FROM eds_us_lake_cdp.job_metadata WHERE job_name = "050-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION-LAKE-TO-HUB")
# MAGIC           WHERE CAST(UNIX_TIMESTAMP(ldla.aud_load_dts, "yyyy-MM-dd HH:mm:ss") as timestamp) = (SELECT MAX(CAST(UNIX_TIMESTAMP(aud_load_dts, "yyyy-MM-dd HH:mm:ss") as timestamp))  FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets) 

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC TRIM(ldla.Urn) as Content_Urn,
# MAGIC ldla.contentId as Content_ID,
# MAGIC TRIM(ldla.assetType) as Content_Type,
# MAGIC TRIM(ldla.skills) as Course_Label,
# MAGIC CAST(UNIX_TIMESTAMP(TRIM(ldla.lastUpdatedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Last_Updated_At,
# MAGIC CAST(UNIX_TIMESTAMP(TRIM(ldla.publishedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Published_At,
# MAGIC CAST(UNIX_TIMESTAMP(TRIM(ldla.retiredAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Retired_At,
# MAGIC CAST(TRIM(ldla.timeToComplete) as decimal(10,2)) / 3600 as Duration_Hrs,
# MAGIC ldla.path as Source_System_Learning_Path,
# MAGIC ldla.topic as Source_System_Topic,
# MAGIC ldla.subject as Source_System_Subject,
# MAGIC ldla.aud_file_nm as Aud_File_Nm
# MAGIC FROM corp_us_raw.Corp_DD_Learning_LinkedInLearning_Assets as ldla

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC UPDATE eds_us_lake_cdp.cdp_entity_mstr
# MAGIC SET sql_for_run='''INSERT INTO corp_us_hub.Ref_hub_Corp_DD_Learning_LinkedInLearning_Assets_Glbl
# MAGIC SELECT
# MAGIC     Content_Urn,
# MAGIC     Content_ID,
# MAGIC     Content_Type,
# MAGIC     Course_Label,
# MAGIC     Last_Updated_At,
# MAGIC     Published_At,
# MAGIC     Retired_At,  
# MAGIC     Duration_Hrs,
# MAGIC     Source_System_Learning_Path,
# MAGIC     Source_System_Topic,
# MAGIC     Source_System_Subject,
# MAGIC     Unqe_Hsh_Key,
# MAGIC     Data_Hsh_Key,
# MAGIC     Ntrl_Hsh_Key,
# MAGIC     Aud_Ld_Dts,
# MAGIC     Aud_Ld_Usr_Id,
# MAGIC     Aud_Ld_Btch_Id,
# MAGIC     Aud_Ld_Job_Id,
# MAGIC     Aud_File_Nm,
# MAGIC     Aud_Src_Sys_Id
# MAGIC FROM (
# MAGIC     SELECT
# MAGIC         a.Content_Urn,
# MAGIC         a.Content_ID,
# MAGIC         a.Content_Type,
# MAGIC         a.Course_Label,
# MAGIC         a.Last_Updated_At,
# MAGIC         a.Published_At,
# MAGIC         a.Retired_At,  
# MAGIC         a.Duration_Hrs,
# MAGIC         a.Source_System_Learning_Path,
# MAGIC         a.Source_System_Topic,
# MAGIC         a.Source_System_Subject,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"), current_timestamp())) as Unqe_Hsh_Key,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"), NVL(a.Course_Label, "9999999"), NVL(a.Last_Updated_At, TO_DATE("9999-12-31")), NVL(a.Published_At, TO_DATE("9999-12-31")), NVL(a.Retired_At, TO_DATE("9999-12-31")), NVL(a.Duration_Hrs, "9999999"), NVL(a.Source_System_Learning_Path, "9999999"), NVL(a.Source_System_Topic, "9999999"), NVL(a.Source_System_Subject, "9999999"))) as Data_Hsh_Key,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"))) as Ntrl_Hsh_Key,
# MAGIC         a.Job_Start_Date_Time as Aud_Ld_Dts,
# MAGIC         "Tidal_SVC" as Aud_Ld_Usr_Id,
# MAGIC         a.batch_run_id as Aud_Ld_Btch_Id,
# MAGIC         a.job_run_id as Aud_Ld_Job_Id,
# MAGIC         a.Aud_File_Nm,
# MAGIC         "LinkedInLearning" as Aud_Src_Sys_Id,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"))) ORDER BY (SELECT NULL)) as rn
# MAGIC     FROM (SELECT
# MAGIC           TRIM(ldla.Urn) as Content_Urn,
# MAGIC           TRIM(ldla.contentId) as Content_ID,
# MAGIC           TRIM(ldla.assetType) as Content_Type,
# MAGIC           TRIM(ldla.skills) as Course_Label,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.lastUpdatedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Last_Updated_At,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.publishedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Published_At,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.retiredAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Retired_At,
# MAGIC           CAST(TRIM(ldla.timeToComplete) as decimal(10,2)) / 3600 as Duration_Hrs,
# MAGIC           ldla.path as Source_System_Learning_Path,
# MAGIC           ldla.topic as Source_System_Topic,
# MAGIC           ldla.subject as Source_System_Subject,
# MAGIC           ldla.aud_file_nm as Aud_File_Nm,
# MAGIC           job_log.Batch_Run_Id,
# MAGIC           job_log.Job_Run_Id,
# MAGIC           job_log.Job_Start_Date_Time
# MAGIC           FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets ldla
# MAGIC           LEFT JOIN eds_us_lake_cdp.cdp_job_log job_log
# MAGIC           ON job_log.Status = "IN PROGRESS"
# MAGIC           AND job_log.Batch_Run_Id = SUBSTRING_INDEX(ldla.aud_batch_load_wid, "-" || SUBSTRING_INDEX(ldla.aud_batch_load_wid, "-", -1), 1)
# MAGIC           AND job_log.Job_Id = (SELECT job_id FROM eds_us_lake_cdp.job_metadata WHERE job_name = "050-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION-LAKE-TO-HUB")
# MAGIC           WHERE CAST(UNIX_TIMESTAMP(ldla.aud_load_dts, "yyyy-MM-dd HH:mm:ss") as timestamp) = (SELECT MAX(CAST(UNIX_TIMESTAMP(aud_load_dts, "yyyy-MM-dd HH:mm:ss") as timestamp)) FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets)) a
# MAGIC           )
# MAGIC           WHERE rn = 1''',
# MAGIC updated_date_time=current_timestamp()
# MAGIC WHERE app_id='CORP-DATA-DIGITAL' AND entity_id='LINKEDINLEARNING_ASSETS_LAKE_TO_HUB';

# COMMAND ----------

# MAGIC %sql
# MAGIC show columns from corp_us_raw.Corp_DD_Learning_LinkedInLearning_Assets

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets
# MAGIC SELECT Urn,
# MAGIC         regexp_extract(Urn, r'urn:li:lynd.*?(\d+)', 1) as contentId,
# MAGIC        assetType as Content_Type,
# MAGIC        skills as Course_Label,
# MAGIC        lastUpdatedAt as Last_Updated_At,
# MAGIC        publishedAt as Published_At,
# MAGIC        retiredAt as Retired_At,
# MAGIC        timeToComplete as Duration_Hrs,
# MAGIC        path as Source_System_Learning_Path,
# MAGIC        topic as Source_System_Topic,
# MAGIC        subject as Source_System_Subject,
# MAGIC        aud_batch_load_wid,
# MAGIC        aud_file_nm as Aud_File_Nm,
# MAGIC        aud_load_dts as Aud_Ld_Dts,
# MAGIC        'A' as Aud_Row_Status_Ind,
# MAGIC        aud_src_sys_id as Aud_Src_Sys_Id,
# MAGIC        current_timestamp() as Aud_Upd_Dts
# MAGIC        
# MAGIC FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets
# MAGIC WHERE contentId IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE corp_us_hub.Ref_hub_Corp_DD_Learning_LinkedInLearning_Assets_Glbl
# MAGIC SET Content_ID = regexp_extract(Content_Urn, r'urn:li:lynd.*?(\d+)', 1)
# MAGIC WHERE Content_ID IS NULL

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO corp_us_hub.Ref_hub_Corp_DD_Learning_LinkedInLearning_Assets_Glbl
# MAGIC SELECT
# MAGIC     Content_Urn,
# MAGIC     CASE WHEN Content_ID IS NULL THEN regexp_extract(Content_Urn, r'urn:li:lynd.*?(\d+)', 1) ELSE Content_ID END as Content_ID,
# MAGIC     Content_Type,
# MAGIC     Course_Label,
# MAGIC     Last_Updated_At,
# MAGIC     Published_At,
# MAGIC     Retired_At,  
# MAGIC     Duration_Hrs,
# MAGIC     Source_System_Learning_Path,
# MAGIC     Source_System_Topic,
# MAGIC     Source_System_Subject,
# MAGIC     Unqe_Hsh_Key,
# MAGIC     Data_Hsh_Key,
# MAGIC     Ntrl_Hsh_Key,
# MAGIC     Aud_Ld_Dts,
# MAGIC     Aud_Ld_Usr_Id,
# MAGIC     Aud_Ld_Btch_Id,
# MAGIC     Aud_Ld_Job_Id,
# MAGIC     Aud_File_Nm,
# MAGIC     Aud_Src_Sys_Id
# MAGIC FROM (
# MAGIC     SELECT
# MAGIC         a.Content_Urn,
# MAGIC         a.Content_ID,
# MAGIC         a.Content_Type,
# MAGIC         a.Course_Label,
# MAGIC         a.Last_Updated_At,
# MAGIC         a.Published_At,
# MAGIC         a.Retired_At,  
# MAGIC         a.Duration_Hrs,
# MAGIC         a.Source_System_Learning_Path,
# MAGIC         a.Source_System_Topic,
# MAGIC         a.Source_System_Subject,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"), current_timestamp())) as Unqe_Hsh_Key,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"), NVL(a.Course_Label, "9999999"), NVL(a.Last_Updated_At, TO_DATE("9999-12-31")), NVL(a.Published_At, TO_DATE("9999-12-31")), NVL(a.Retired_At, TO_DATE("9999-12-31")), NVL(a.Duration_Hrs, "9999999"), NVL(a.Source_System_Learning_Path, "9999999"), NVL(a.Source_System_Topic, "9999999"), NVL(a.Source_System_Subject, "9999999"))) as Data_Hsh_Key,
# MAGIC         MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"))) as Ntrl_Hsh_Key,
# MAGIC         a.Job_Start_Date_Time as Aud_Ld_Dts,
# MAGIC         "Tidal_SVC" as Aud_Ld_Usr_Id,
# MAGIC         a.batch_run_id as Aud_Ld_Btch_Id,
# MAGIC         a.job_run_id as Aud_Ld_Job_Id,
# MAGIC         a.Aud_File_Nm,
# MAGIC         "LinkedInLearning" as Aud_Src_Sys_Id,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY MD5(CONCAT_WS("||", NVL(a.Content_Urn, "9999999"), NVL(a.Content_ID, "9999999"), NVL(a.Content_Type, "9999999"))) ORDER BY (SELECT NULL)) as rn
# MAGIC     FROM (SELECT
# MAGIC           TRIM(ldla.Urn) as Content_Urn,
# MAGIC           TRIM(ldla.contentId) as Content_ID,
# MAGIC           TRIM(ldla.assetType) as Content_Type,
# MAGIC           TRIM(ldla.skills) as Course_Label,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.lastUpdatedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Last_Updated_At,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.publishedAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Published_At,
# MAGIC           CAST(UNIX_TIMESTAMP(TRIM(ldla.retiredAt), "yyyy-MM-dd\'T\'HH:mm:ss\'Z\'") as timestamp) as Retired_At,
# MAGIC           CAST(TRIM(ldla.timeToComplete) as decimal(10,2)) / 3600 as Duration_Hrs,
# MAGIC           ldla.path as Source_System_Learning_Path,
# MAGIC           ldla.topic as Source_System_Topic,
# MAGIC           ldla.subject as Source_System_Subject,
# MAGIC           ldla.aud_file_nm as Aud_File_Nm,
# MAGIC           job_log.Batch_Run_Id,
# MAGIC           job_log.Job_Run_Id,
# MAGIC           job_log.Job_Start_Date_Time
# MAGIC           FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets ldla
# MAGIC           LEFT JOIN eds_us_lake_cdp.cdp_job_log job_log
# MAGIC           ON job_log.Status = "IN PROGRESS"
# MAGIC           AND job_log.Batch_Run_Id = SUBSTRING_INDEX(ldla.aud_batch_load_wid, "-" || SUBSTRING_INDEX(ldla.aud_batch_load_wid, "-", -1), 1)
# MAGIC           AND job_log.Job_Id = (SELECT job_id FROM eds_us_lake_cdp.job_metadata WHERE job_name = "050-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION-LAKE-TO-HUB")
# MAGIC           WHERE CAST(UNIX_TIMESTAMP(ldla.aud_load_dts, "yyyy-MM-dd HH:mm:ss") as timestamp) = (SELECT MAX(CAST(UNIX_TIMESTAMP(aud_load_dts, "yyyy-MM-dd HH:mm:ss") as timestamp)) FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_Assets)) a
# MAGIC           )
# MAGIC           WHERE rn = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from corp_us_hub.Ref_hub_Corp_DD_Learning_LinkedInLearning_Assets_Glbl