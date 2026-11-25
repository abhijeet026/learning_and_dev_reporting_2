# Databricks notebook source
import requests
import json
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import lower, lit, col, from_unixtime, from_utc_timestamp, trim, when, regexp_replace, date_format
import boto3
import math
from datetime import datetime, timedelta
import concurrent.futures
import threading
import time

# from urllib3.util import Retry
from requests.adapters import HTTPAdapter, Retry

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

# MAGIC %sql
# MAGIC -- SELECT * FROM eds_us_lake_cdp.job_metadata where job_name like '%LINKEDIN%'

# COMMAND ----------

params = {
    's3_bucket': 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1',
    'archive_location': 'corp_us_raw/DDTLearningAnalyticsHub/archive/LinkedInLearning/',
    'folder_location': 'corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/',
    'entity_name': 'LinkedInLearning',
    'linkedinlearning_secrets_arn': 'arn:aws:secretsmanager:us-east-1:263789222982:secret:CORP_DATA_DIGITAL_LINKEDIN_LEARNING_SECRETMANAGER-pHw2tl',
    'translation_hub_secrets_arn': 'arn:aws:secretsmanager:us-east-1:263789222982:secret:CORP-DATA-DIGITAL-TAKEDA-TRANSLATOR-HUB-SECRETMANAGER-EqirdK',
    'endpoint_name': 'ActivityReports',
    'batch_name': 'CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ACTIVITYREPORTS-API-INGESTION',
    'App_Id': 'CORP-DATA-DIGITAL'
}

# COMMAND ----------

# params = {
#     's3_bucket': 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1',
#     'archive_location': 'corp_us_raw/DDTLearningAnalyticsHub/archive/LinkedInLearning/',
#     'folder_location': 'corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_Assets/',
#     'entity_name': 'LinkedInLearning',
#     'linkedinlearning_secrets_arn': 'arn:aws:secretsmanager:us-east-1:263789222982:secret:CORP_DATA_DIGITAL_LINKEDIN_LEARNING_SECRETMANAGER-pHw2tl',
#     'translation_hub_secrets_arn': 'arn:aws:secretsmanager:us-east-1:263789222982:secret:CORP-DATA-DIGITAL-TAKEDA-TRANSLATOR-HUB-SECRETMANAGER-EqirdK',
#     'endpoint_name': 'Assets',
#     'batch_name': 'CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION',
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
    # session.close()
except Exception as e:
    step_control_log("Error while reading the values from secret manager:" + str(e))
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
        return access_token
    
    elif str(res.status_code) in ("400", "401"):
        print("Unauthorized Access. Client authentication failed. Please check the client credentials!")
        raise ValueError("Unauthorized Access. Client authentication failed. Please check the client credentials!")
    elif str(res.status_code) in ("423"):
        print("Throttling exception")
        raise ValueError("Throttling exception")

    else:
        raise ValueError("There is some error in generating the access token!")

# COMMAND ----------

def create_df(data):
    """function to create dataframe from the provided data
    :param data: dataset from which df needs to be created
    """
    try:

        cols = list(data[len(data)-1].keys())
        
        print(cols)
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

# def get_date_ranges():
#     """function to get the date ranges to get the Linkedin data, since for LinkedIn API there is a maximum limit of 2 weeks for fetching the data"""
    
#     # select query to get max aud load date from lake table, this date will be used as start date to load the data
#     selectQuery = "Select MAX(CAST(TRIM(aud_load_dts) AS TIMESTAMP)) AS max_aud_load_date from corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports"

#     try:
#         # Execute the SQL query
#         res = spark.sql(selectQuery)
#         # Extract the max_date_completed value
#         max_aud_load_date = res.collect()[0].max_aud_load_date

#         current_date = datetime.now()

#         if max_aud_load_date:
#             step_control_log('Record found in lake table')

#             max_date  = max_aud_load_date.date()
#             step_control_log("Max date from lake table: " +  str(max_date))

#             # getting the fiscal year based on the current date, if the current month is April then pull the entire previous fiscal year data.
#             fiscal_year = current_date.year if max_date.month >= 4 else current_date.year - 1
#             step_control_log("Fiscal year for start date: " + str(fiscal_year))

#             # As data needs to be fetched for the current fiscal year so start date would be 1st of April
#             startDate = datetime(fiscal_year, 4, 1)        
            
#             # Convert the max_date_completed to a datetime object
#             # step_control_log('Max Audit load date obtained from lake table: '+str(max_aud_load_date))
#             # startDate = max_aud_load_date - timedelta(days=1)
            
#         else:
#             step_control_log('No record found in lake table')
#             # take the start date as 1st April 2021 if there are no records in lake table
#             startDate = datetime(2021, 4, 1)

#         step_control_log('Start date for loading LinkedIn data: ' + str(startDate))

#     except Exception as e:
#         step_control_log("There is some error in getting start date for loading the LinkedIn Learning data.")
#         raise e

#     endDate = current_date
#     step_control_log("End date for loading LinkedIn Data: "+ str(endDate))

#     date_ranges = []


#     # will get all the timestamp from the start date till end date in a list with 2 weeks time interval.
#     while startDate < endDate:
#         # converitng the datetime in milliseconds
#         start_timestamp = int(startDate.timestamp() * 1000)
#         # end_timestamp = int((startDate + timedelta(weeks=2)).timestamp() * 1000)
#         # appending the value in list
#         date_ranges.append(str(start_timestamp))
#         # adding 2 weeks time interval
#         startDate += timedelta(weeks=2)
    
#     step_control_log("StartedAt timestamp ranges: " + ", ".join(date_ranges))
#     return date_ranges

# COMMAND ----------

# def get_date_ranges():
#     """function to get the date ranges to get the Linkedin data, since for LinkedIn API there is a maximum limit of 2 weeks for fetching the data"""
    
#     # select query to get max aud load date from lake table, this date will be used as start date to load the data
#     selectQuery = "Select MAX(CAST(TRIM(aud_load_dts) AS TIMESTAMP)) AS max_aud_load_date from corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports"

#     try:
#         # Execute the SQL query
#         res = spark.sql(selectQuery)
#         # Extract the max_date_completed value
#         max_aud_load_date = res.collect()[0].max_aud_load_date

#         current_date = datetime.now().replace(second=0, microsecond=0)

#         if max_aud_load_date:
#             # step_control_log('Record found in lake table')

#             max_date  = max_aud_load_date.date()
#             # step_control_log("Max date from lake table: " +  str(max_date))

#             # getting the fiscal year based on the current date, if the current month is April then pull the entire previous fiscal year data.
#             fiscal_year = current_date.year if max_date.month >= 4 else current_date.year - 1
#             # step_control_log("Fiscal year for start date: " + str(fiscal_year))

#             # As data needs to be fetched for the current fiscal year so start date would be 1st of April
#             # startDate = datetime(fiscal_year, 4, 1)    
#             # print("max_date", max_date)    
#             endDate = max_date
#             # print("endDate",endDate)
#             # Convert the max_date_completed to a datetime object
#             # step_control_log('Max Audit load date obtained from lake table: '+str(max_aud_load_date))
#             # startDate = max_aud_load_date - timedelta(days=1)
            
#         else:
#             # step_control_log('No record found in lake table')
#             # take the start date as 1st April 2021 if there are no records in lake table
#             startDate = datetime(2021, 4, 1)

#         # step_control_log('Start date for loading LinkedIn data: ' + str(startDate))

#     except Exception as e:
#         # step_control_log("There is some error in getting start date for loading the LinkedIn Learning data.")
#         raise e

#     # endDate = current_date
#     endDate = current_date
#     # endDate = datetime(max_aud_load_date, 4, 1) 
#     startDate = current_date -timedelta(days=335)
#     # print("startDate",startDate)
#     # step_control_log("End date for loading LinkedIn Data: "+ str(endDate))

#     date_ranges = []

#     print("startDate",startDate)
#     # will get all the timestamp from the start date till end date in a list with 2 weeks time interval.
#     while startDate <= endDate:
#         # converitng the datetime in milliseconds
#         # start_timestamp = int(startDate.timestamp() * 1000)
#         # start_timestamp = int(startDate)
#         # end_timestamp = int((startDate + timedelta(weeks=2)).timestamp() * 1000)
#         # appending the value in list
#         startDate= startDate.strftime('%Y-%m-%d')
#         date_ranges.append(str(startDate))
#         # adding 2 weeks time interval
#         startDate += timedelta(days=1)
    
#     print("endDate", endDate)
#         # print("date_ranges", date_ranges)
#     # step_control_log("StartedAt timestamp ranges: " + ", ".join(date_ranges))
#     return date_ranges

# COMMAND ----------

from datetime import datetime, timedelta

def get_date_ranges():
    startDate = datetime.strptime("2024-01-01", "%Y-%m-%d")
    endDate = datetime.now().replace(second=0, microsecond=0)
    # endDate = datetime.strptime("2024-04-01", "%Y-%m-%d")
    date_ranges = []

    while startDate <= endDate:
        date_ranges.append(startDate.strftime("%Y-%m-%d"))
        # adding 1 day time interval
        startDate += timedelta(days=1)

    print("endDate", endDate.strftime("%Y-%m-%d"))
    # print("date_ranges", date_ranges)
    # step_control_log("StartedAt timestamp ranges: " + ", ".join(date_ranges))
    return(date_ranges)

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
            retries = Retry(total=10,
                backoff_factor=0.2,
                status_forcelist=[ 500, 502, 503, 504, 505])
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
            print(res.status_code)
            if res.status_code == 200:
                
                return json.loads(res.text)
            elif res.status_code == 429:
                print("Error code 429 obtained due to throttling.")
                time.sleep(10)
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
    # Save raw data to S3
    print("saving to json: "+file_key)
    session = boto3.session.Session()
    s3 = session.resource('s3')
    get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
    # Initialize the S3 session and resource
    s3object = s3.Object(bucket_name, file_key)
    
    #  Read the existing data from the S3 object
    s3_response = s3object.get()
    existing_data = json.loads(s3_response['Body'].read().decode('utf-8'))

    # Append the new data to the existing data
    existing_data.extend(final_data)
    
    # Write the combined data back to the S3 object
    s3object.put(Body=(bytes(json.dumps(existing_data).encode('UTF-8'))))
    close_client(client)
    step_control_log("Raw data saved to S3")

# COMMAND ----------

def format_activity_data(final_data):
    
    # print(final_data[0])
    # Assuming final_data is a list and we need the first element
    i=0
    for final in final_data:
        i = i+1
        # final = final_data if isinstance(final_data, list) else final_data

        data = {}
        learner_details = final.get('learnerDetails', {})
        learner_details["enterpriseGroups"] = ", ".join(learner_details.get('enterpriseGroups', []))
        latestDataAt = final.get('latestDataAt')
        content_details = final.get('contentDetails', {})
        # print("contentDetails",content_details)
        data.update(get_learner_data(learner_details))
        data.update(get_content_data(content_details))
        data['contentId'] = data['contentUrn'].split(":")[-1] if data.get('contentUrn') else ''
        data['contentId'] = data['contentId'].rstrip(')')
        data['latestDataAt'] = latestDataAt

        activities = final.get('activities', [])

        activity_dict = {'assetType': '', "secondsViewed": '', 'firstEngagedAt': '', 'lastEngagedAt': '', 'dateCompleted': '', 'progressPercentage': 0,  'numberOfAssessmentsCompleted': 0}

        for activity in activities:
            activity_dict = get_activity_data(activity, activity_dict)
        data.update(activity_dict)
        formatted_data.append(data)

        # print("formatted_data",formatted_data)
        # Save formatted data to S3
        bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
        file_key = 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_formatted_raw.json'
        save_to_s3(formatted_data, bucket_name, file_key)
        step_control_log("Formatted data saved to S3")
        i = i+1
        print("Number of records processed",i)

# COMMAND ----------

def fetch_learning_activity_reports_data(startedAt, assetType, access_token):
    # api_responses = []

    startedAt = datetime.strptime(startedAt, '%Y-%m-%d')
    startedAt = int(startedAt.timestamp() * 1000)

    initial_url = base_url + "learningActivityReports?aggregationCriteria.primary=INDIVIDUAL&aggregationCriteria.secondary=CONTENT&q=criteria&contentSource=ALL_SOURCES&start=0&assetType=" + str(assetType) + "&startedAt=" + str(startedAt) +"&timeOffset.unit=WEEK&timeOffset.duration=2"
    # print("first url")
    step_control_log("Initial url: "+initial_url)
    step_control_log("access_token: "+access_token)
    res = get_api_response(initial_url, access_token)

    # appending the data in a list
    # api_responses.extend(res.get('elements', []))
    bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
    file_key = 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_raw.json'
    save_to_s3(res.get('elements', []), bucket_name,file_key)
    # format_activity_data(res)
    # getting the total record count from the initial url
    total_count = res.get('paging', {}).get('total', 0)
    step_control_log("Total record count from above url: "+ str(total_count))

    # getting the page count, as we will be fetching 1000 records in a single request
    page_count = math.ceil(int(total_count)/1000)
    step_control_log("Total page count obtained from record count: " + str(page_count))
    # looping over the pages to get all the data (pagination)
    for page_no in range(1, page_count):
        start_param = str(page_no*100)
        api_url =  base_url +"learningActivityReports?aggregationCriteria.primary=INDIVIDUAL&aggregationCriteria.secondary=CONTENT&q=criteria&contentSource=ALL_SOURCES&count=100&start=" + str(start_param) + "&assetType="  + str(assetType) + "&startedAt=" + str(startedAt) +"&timeOffset.unit=WEEK&timeOffset.duration=2"
        # print("second url")
        res = get_api_response(api_url, access_token)
        save_to_s3(res.get('elements', []), bucket_name,file_key)
        # api_responses.extend(res.get('elements', []))
        # format_activity_data(res)
    # display(api_responses)
        step_control_log("Raw data saved to S3")
        

# COMMAND ----------

def get_pagination(access_token, assetType):
    # preparing teh initial url
    combined_api_responses= []
    initial_url = base_url + "learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=0&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)"

    print("Initial url: "+initial_url)
    res = get_api_response(initial_url, access_token)

    # appending the data in a list
    combined_api_responses.extend(res.get('elements', []))

    # getting the total record count from the initial url
    total_count = res.get('paging', {}).get('total', 0)
    print("Total record count from above url: "+ str(total_count))

    # getting the page count, as we will be fetching 1000 records in a single request
    page_count = math.ceil(int(total_count)/100)
    print("Total page count obtained from record count: " + str(page_count))

    # looping over the pages to get all the data (pagination)
    for page_no in range(1, page_count):

        page_size = 100
        batches = math.ceil(page_count/page_size)

        page_ranges = [(i * page_size + 1, min((i + 1) * page_size, page_count + 1)) for i in range(batches)]
    return(page_ranges)

# COMMAND ----------

def format_assets_data(final_data, assetType): 
    # Format the data
    formatted_data = []
    for final in final_data:
        data = {'urn': '', 'contentId': '', 'assetType': assetType, 'skills': '', 'lastUpdatedAt': '', 'publishedAt': '', 'retiredAt': '', 'timeToComplete': '',  'path':'', 'topic': '', 'subject': ''}
        data['urn'] = final.get('urn', '')
        data['contentId'] = data['urn'].split(":")[-1] if data.get('urn') else ''
        data['contentId'] = data['contentId'].rstrip(')')
        details = final.get('details', {})
        if details:
            data['lastUpdatedAt'] = details.get('lastUpdatedAt', '')
            data['publishedAt'] = details.get('publishedAt', '')
            data['retiredAt'] = details.get('retiredAt', '')

            classifications = details.get('classifications', [])
            skills = []
            topic = []
            subject = []
            path = []
            for classification in classifications:
                path = classification.get('path', {}).get('value', '')
                associatedClassification = classification.get('associatedClassification', {})
                if associatedClassification.get('type', '').lower() == "skill":
                    skills.append(associatedClassification.get('name', {}).get('value', ''))
                elif associatedClassification.get('type', '').lower() == "topic":
                    topic.append(associatedClassification.get('name', {}).get('value', ''))
                elif associatedClassification.get('type', '').lower() == "subject":
                    subject.append(associatedClassification.get('name', {}).get('value', ''))
                else:
                    pass
                                                
            data['skills'] = ", ".join(skills)
            data['topic'] = ", ".join(topic)
            data['subject'] = ", ".join(subject)
            data['path'] = ", ".join(path)

            timeToComplete_dict = details.get('timeToComplete', {})
            unit = timeToComplete_dict.get('unit', '')

            if unit.lower() == "second":
                data['timeToComplete'] = timeToComplete_dict.get('duration', '')
            elif unit.lower() == "minute":
                data['timeToComplete'] = int(timeToComplete_dict.get('duration', ''))*60
            elif unit.lower() == "hour":
                data['timeToComplete'] = int(timeToComplete_dict.get('duration', ''))*3600

        formatted_data.append(data)
        bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
        file_key= 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_formatted_raw.json'
        save_to_s3(formatted_data, bucket_name,file_key)

# COMMAND ----------

def fetch_learning_assets_data(startedAt,page_no, assetType, access_token):
    """function to get the API response from learningAssets endpoint"""
    ## TODO: Verify the paging method and implement it
    # api_responses = []
    startedAt = datetime.strptime(startedAt, '%Y-%m-%d')
    startedAt = int(startedAt.timestamp() * 1000)
    # preparing the initial url
    initial_url = base_url + "learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=0&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)&assetFilteringCriteria.lastModifiedAfter="+str(startedAt)
    
    print("Initial url: "+initial_url)
    print("access_token: "+access_token)
    res = get_api_response(initial_url, access_token)
    res['assetType'] = assetType
    print("reading response: ")
    bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
    file_key= 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_raw.json'
    
    save_to_s3(res.get('elements', []), bucket_name,file_key)
    # format_assets_data(res, assetType)
    # appending the data in a list
    # api_responses.extend(res.get('elements', []))
    # getting the total record count from the initial url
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
        save_to_s3(res.get('elements', []), bucket_name,file_key)
        # format_assets_data(res, assetType)
        # api_responses.extend(res.get('elements', []))
        # s3object.put(Body=(bytes(json.dumps(api_responses).encode('UTF-8'))))
    print("Raw data saved to S3")
    print("API responses fetched: ", api_responses[0])
    # print("Data formatting completed", formatted_data)

# COMMAND ----------

def get_learner_data(learner_details):
    """"function to get the learner details from learner _details section in API response"""

    return {
        "name": learner_details.get('name', ''),
        "email": learner_details.get('email', ''),
        "uniqueUserId": learner_details.get('uniqueUserId', ''),
        "enterpriseGroups": learner_details.get('enterpriseGroups', '')
    }

# COMMAND ----------

def get_content_data(content_details):
    """function to get the content details from from content_details section in API response"""
    # print("content_details",content_details)
    return {
        "contentName": content_details.get('name', ''),
        "contentProviderName": content_details.get('contentProviderName', ''),
        "contentUrn": content_details.get('contentUrn', '')
    }

# COMMAND ----------

def get_activity_data(activity, activity_dict):
    """fucntion to get the user activity related data from activity section in API response"""

    # getting the type of engagement from the resposne
    engagement_type = activity['engagementType']

    if engagement_type == "SECONDS_VIEWED":
        activity_dict.update({
            "secondsViewed": activity.get('engagementValue', ''),
            "firstEngagedAt": activity.get('firstEngagedAt', ''),
            "lastEngagedAt": activity.get('lastEngagedAt', ''),
            "assetType": activity.get('assetType', ''),
        })

    elif engagement_type == "PROGRESS_PERCENTAGE":
        activity_dict.update({
            "progressPercentage": activity.get('engagementValue', 0),
            "lastEngagedAt": activity.get('lastEngagedAt', '')
        })
    
    elif engagement_type == "COMPLETIONS":
        if activity['assetType'] == "ASSESSMENT":
            activity_dict.update({
                "numberOfAssessmentsCompleted": activity.get('engagementValue', '')
            })

        elif activity['assetType'] in ("COURSE", "LEARNING_PATH", "VIDEO"):
            activity_dict.update({
                "dateCompleted": activity.get('lastEngagedAt', '')
            })
    return activity_dict

# COMMAND ----------

def format_learning_full_assets_reports_data():
    try:
        session = boto3.session.Session()
        client = session.client(service_name='secretsmanager', region_name='us-east-1')
        get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
        s3 = session.resource('s3')
        s3object = s3.Object('tpc-aws-ted-dev-edpp-raw-corp-us-east-1', 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_formatted_raw.json')
        s3_response = s3object.get()
        final_data = json.loads(s3_response['Body'].read().decode('utf-8'))
        step_control_log("Data successfully read from S3.")
        # preparing the dataframe from the obtained data
        df = create_df(final_data)
        step_control_log("Dataframe created from the data obtained from the API response.")
    except Exception as e:
        step_control_log(f"Error occurred during the data processing: {str(e)}")
        raise e

    date_columns = ["lastUpdatedAt", "publishedAt", "retiredAt"]
    # converting the epoch timestamp column values in PST timezone
    for col_name in date_columns:
        df = df.withColumn(col_name, convert_to_pst(col(col_name)))
        # converting the column datatype back to string
        df = df.withColumn(col_name, date_format(col(col_name), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        step_control_log(f"Column {col_name} converted to PST and formatted.")
    return(df)

# COMMAND ----------

def format_learning_full_activity_reports_data(bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1', file_key= 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_formatted_raw.json' ):
    try:
        session = boto3.session.Session()
        client = session.client(service_name='secretsmanager', region_name='us-east-1')
        get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
        s3 = session.resource('s3')
        s3object = s3.Object(bucket_name,file_key)
        s3_response = s3object.get()
        final_data = json.loads(s3_response['Body'].read().decode('utf-8'))
        print(final_data)
        step_control_log("Data successfully read from S3.")
        # preparing the dataframe from the obtained data
        df = create_df(final_data)
        # df.display()
        step_control_log("Dataframe created from the data obtained from the API response.")
    except Exception as e:
        step_control_log(f"Error occurred during the data processing: {str(e)}")
        raise e

    # date_columns = ["lastEngagedAt", "dateCompleted", "firstEngagedAt"]
    # # converting the epoch timestamp column values in PST timezone
    # for col_name in date_columns:
    #     df = df.withColumn(col_name, convert_to_pst(col(col_name)))
    #     # converting the column datatype back to string
    #     df = df.withColumn(col_name, date_format(col(col_name), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    #     step_control_log(f"Column {col_name} converted to PST and formatted.")
    #     step_control_log("Epoch timestamp converted to PST Date time")
        # print(df.display())

    # trimming the extra whitespaces from the course title
    df = df.withColumn("contentName", trim(col("contentName")))
    step_control_log("Trimmed extra whitespaces from Content Name column")

    # Replacing the nulls in Course title with empty string
    filtered_df = df.withColumn("contentName", when(col("contentName").isNull(), "").otherwise(col("contentName")))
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
    display(df)
 
    return(df)

# COMMAND ----------

# import pyarrow.parquet as pq
s3path = 's3://tpc-aws-ted-dev-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/' 
updated_df = spark.read.parquet(s3path)
updated_df.display()

# COMMAND ----------

translated_udf = F.udf(lambda x: translate_text(x) if x is not None else None, StringType())
# Register the UDF
# translated_udf = udf(translate_text, StringType())

subject_df_Null = updated_df.withColumn("subject", translated_udf(F.col("subject"))) \
                            .withColumn("topic", translated_udf(F.col("topic"))) \
                            .withColumn("path", translated_udf(F.col("path")))
subject_df_Null.display()

# COMMAND ----------

import pyspark.sql.functions as F

subject_df_Null = updated_df.withColumn(
    "extracted_text", 
    F.regexp_extract(F.lower(F.col("urn")), r"urn:li:lynda(.+)", 1)
)

subject_df_Null = subject_df_Null.withColumn(
    "assettype",
    F.when(
        F.lower(F.col("extracted_text")).contains("course") & 
        F.lower(F.col("extracted_text")).contains("video") & 
        F.lower(F.col("assettype")).contains("temp"), 
        "VIDEO"
    ).when(
        F.lower(F.col("extracted_text")).contains("course") & 
        ~F.lower(F.col("extracted_text")).contains("video") & 
        F.col("assettype").contains("temp"), 
        "COURSE"
    ).when(
        ~F.lower(F.col("extracted_text")).contains("course") & 
        ~F.lower(F.col("extracted_text")).contains("video") & 
        F.col("assettype").contains("temp"), 
        "LEARNING_PATH"
    ).otherwise(F.col("assettype"))
)

display(subject_df_Null)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType
s3path = 's3://tpc-aws-ted-dev-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/' 
updated_df = spark.read.parquet(s3path)
# updated_df.display()
# Cast the 'lastEngagedAt' column to TimestampType
updated_df = updated_df.withColumn("lastEngagedAt", 
                                   F.col("lastEngagedAt").cast(TimestampType()))
updated_df = updated_df.selectExpr("*", "cast(lastEngagedAt as timestamp) as lastEngagedAt_fixed")
updated_df.display()
# Group by 'assettype' and aggregate
assettype_counts2 = updated_df.groupBy("assettype").agg(
    F.count("*").alias("count"),
    F.max("lastEngagedAt_fixed").alias("max_date"),
    F.min("lastEngagedAt_fixed").alias("min_date")
)

display(assettype_counts2)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType
s3path = 's3://tpc-aws-ted-dev-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_Assets/' 
updated_df = spark.read.parquet(s3path)
# updated_df.display()
# Cast the 'lastUpdatedAt' column to TimestampType
updated_df = updated_df.withColumn("lastUpdatedAt", 
                                   F.col("lastUpdatedAt").cast(TimestampType()))
updated_df = updated_df.selectExpr("*", "cast(lastUpdatedAt as timestamp) as lastUpdatedAt_fixed")
# updated_df.display()
# Group by 'assettype' and aggregate
assettype_counts2 = updated_df.groupBy("assettype").agg(
    F.count("*").alias("count"),
    F.max("lastUpdatedAt_fixed").alias("max_date"),
    F.min("lastUpdatedAt_fixed").alias("min_date")
)

display(assettype_counts2)

# COMMAND ----------

spark.conf.set("spark.sql.parquet.mergeSchema", "true")
spark.conf.set("spark.sql.parquet.enableVectorizedReader","false")
subject_df_Null.repartition(4).write.mode("append").parquet(s3path)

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
                
                print('Error in translating:'+ str(text))
                raise ValueError('Error in translating. Translation result is empty for input text: '+ str(text)) 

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

from time import sleep
from threading import current_thread
from concurrent.futures import ThreadPoolExecutor
# from random import random

# function for initializing the worker thread
def initializer_worker():
    try:
        # raises an exception
        raise Exception("This is a test exception")
    except Exception as e:
        raise e

# # a mock task that sleeps for a random amount of time less than one second
# def task(identifier):
#     sleep(random())
#     # get the unique name
#     return identifier

# COMMAND ----------

# def main():
try:
    # generate an access token
    access_token = generate_access_token()
    print("Access token generated")
    print(access_token)
    
    # get required date ranges 
    date_ranges = get_date_ranges()

    # defining the different asset types for which data needs to be fetched
    assetTypes = ["COURSE", "LEARNING_PATH","VIDEO"]
    final_data = []

    # Define a lock for thread-safe access to final_data
    data_lock = threading.Lock()
                
    output_data = [] 
    if endpoint_name.lower() == "activityreports":
        # create a thread pool
        with ThreadPoolExecutor(max_workers=4) as executor:
        
            futures = []
            ##submit all tasks
            for assetType in assetTypes:
                # combined_api_responses = [] 
                print("Asset type for current execution: " + str(assetType))
                # Submit tasks to fetch and process data from URLs concurrently
                for startedAt in date_ranges:
                    future = executor.submit(fetch_learning_activity_reports_data, startedAt, assetType, access_token)

                print("Finished concurrents: " + str(future))
        df= format_learning_full_activity_reports_data()
    
            
    elif endpoint_name.lower() == "assets":
        # create a thread pool
        for assetType in assetTypes:
            # combined_api_responses = []
            # print("Asset type for current execution: " + str(assetType))
            print("Asset type for current execution: ", str(assetType))
        
            # page_ranges = get_pagination(access_token, assetType)
            # for page_range in page_ranges:
                # for page_no in range(page_range[0], page_range[1]+1):
            # with ThreadPoolExecutor(max_workers=4) as executor:
            #     print("Starting parallel processing")
            #     for page_range in page_ranges:
            #         for startedAt in date_ranges:
            #             for page_no in range(page_range[0], page_range[1]+1):
            #                 # fetch_learning_assets_data(startedAt,page_no, assetType, access_token) 
                
            #                 assets_futures_new = executor.submit(fetch_learning_assets_data, startedAt, assetType, access_token)

        bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
        file_key = 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_raw.json'
        session = boto3.session.Session()
        client = session.client(service_name='secretsmanager', region_name='us-east-1')
        get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
        formatted_data = []
        s3 = session.resource('s3')
        s3object = s3.Object(bucket_name, file_key)
        s3_response = s3object.get()
        final_data = json.loads(s3_response['Body'].read().decode('utf-8'))
        close_client(client)
        with ThreadPoolExecutor(max_workers=4) as executor:
            
            futures = [executor.submit(format_assets_data, final_data, assetType)]
            print("Finished concurrents: ", futures[0].result())
        df= format_learning_full_assets_reports_data()
except Exception as e:
    raise(e)

# COMMAND ----------

bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
file_key = 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_raw.json'
session = boto3.session.Session()
client = session.client(service_name='secretsmanager', region_name='us-east-1')
get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
formatted_data = []
s3 = session.resource('s3')
s3object = s3.Object(bucket_name, file_key)
s3_response = s3object.get()

final_data = json.loads(s3_response['Body'].read().decode('utf-8'))
close_client(client)
with ThreadPoolExecutor(max_workers=4) as executor:
    executor.submit(format_activity_data, final_data)

    print("Finished concurrents for first json: " + str(future))

df= format_learning_full_activity_reports_data()
    

# COMMAND ----------

final_data

# COMMAND ----------

params = {
    's3_bucket': 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1',
    'archive_location': 'corp_us_raw/DDTLearningAnalyticsHub/archive/LinkedInLearning/',
    'folder_location': 'corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/',
    'entity_name': 'LinkedInLearning',
    'linkedinlearning_secrets_arn': 'arn:aws:secretsmanager:us-east-1:263789222982:secret:CORP_DATA_DIGITAL_LINKEDIN_LEARNING_SECRETMANAGER-pHw2tl',
    'translation_hub_secrets_arn': 'arn:aws:secretsmanager:us-east-1:263789222982:secret:CORP-DATA-DIGITAL-TAKEDA-TRANSLATOR-HUB-SECRETMANAGER-EqirdK',
    'endpoint_name': 'ActivityReports',
    'batch_name': 'CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ACTIVITYREPORTS-API-INGESTION',
    'App_Id': 'CORP-DATA-DIGITAL'
}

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

spark.catalog.clearCache()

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


bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
file_key = 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_raw.json'
session = boto3.session.Session()
client = session.client(service_name='secretsmanager', region_name='us-east-1')
get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
formatted_data = []
s3 = session.resource('s3')
s3object = s3.Object(bucket_name, file_key)
s3_response = s3object.get()
final_data = json.loads(s3_response['Body'].read().decode('utf-8'))
# print(final_data[0])
# Assuming final_data is a list and we need the first element
i=0
# assetType = 'temp'
for final in final_data:
    i=i+1
    # print(final)
    data = {'urn': '', 'contentId': '', 'assetType': assetType, 'skills': '', 'lastUpdatedAt': '', 'publishedAt': '', 'retiredAt': '', 'timeToComplete': '',  'path':'', 'topic': '', 'subject': ''}
    data['urn'] = final.get('urn', '')
    data['contentId'] = data['urn'].split(":")[-1] if data.get('urn') else ''
    data['contentId'] = data['contentId'].rstrip(')')
    details = final.get('details', {})
    if details:
        data['lastUpdatedAt'] = details.get('lastUpdatedAt', '')
        data['publishedAt'] = details.get('publishedAt', '')
        data['retiredAt'] = details.get('retiredAt', '')

        classifications = details.get('classifications', [])
        skills = []
        topic = []
        subject = []
        path = []
        for classification in classifications:
            try: 
                path= classification.get('path.name.value', [])
                
            except:
                path= classification.get('path', {})
                pass
            associatedClassification = classification.get('associatedClassification', {})
            if associatedClassification.get('type', '').lower() == "skill":
                skills.append(associatedClassification.get('name', {}).get('value', ''))
            elif associatedClassification.get('type', '').lower() == "topic":
                topic.append(associatedClassification.get('name', {}).get('value', ''))
            elif associatedClassification.get('type', '').lower() == "subject":
                subject.append(associatedClassification.get('name', {}).get('value', ''))
            else:
                pass
                                            
        data['skills'] = ", ".join(skills)
        data['topic'] = ", ".join(topic)
        data['subject'] = ", ".join(subject)
        data['path'] = ", ".join(path)

        timeToComplete_dict = details.get('timeToComplete', {})
        unit = timeToComplete_dict.get('unit', '')

        if unit.lower() == "second":
            data['timeToComplete'] = timeToComplete_dict.get('duration', '')
        elif unit.lower() == "minute":
            data['timeToComplete'] = int(timeToComplete_dict.get('duration', ''))*60
        elif unit.lower() == "hour":
            data['timeToComplete'] = int(timeToComplete_dict.get('duration', ''))*3600

    formatted_data.append(data)
bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
file_key= 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_formatted_raw.json'
save_to_s3(formatted_data, bucket_name,file_key)


# COMMAND ----------

bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
file_key= 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_formatted_raw.json'
session = boto3.session.Session()
client = session.client(service_name='secretsmanager', region_name='us-east-1')
get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
s3 = session.resource('s3')
s3object = s3.Object(bucket_name,file_key)
s3_response = s3object.get()
final_data = json.loads(s3_response['Body'].read().decode('utf-8'))

step_control_log("Data successfully read from S3.")
# preparing the dataframe from the obtained data
df = create_df(final_data)
step_control_log("Dataframe created from the data obtained from the API response.")

# step_control_log(f"Error occurred during the data processing: {str(e)}")


date_columns = ["lastUpdatedAt", "publishedAt", "retiredAt"]
# converting the epoch timestamp column values in PST timezone
for col_name in date_columns:
    df = df.withColumn(
        col_name, 
        date_format(
            from_utc_timestamp(
                (col(col_name) / 1000).cast("timestamp"), 
                "PST"
            ), 
            "yyyy-MM-dd'T'HH:mm:ss'Z'"
        )
    )
    step_control_log(f"Column {col_name} converted to PST and formatted.")


# COMMAND ----------

translated_udf = F.udf(lambda x: translate_text(x) if x is not None else None, StringType())
# Register the UDF
# translated_udf = udf(translate_text, StringType())

subject_df_Null = df.withColumn("subject", translated_udf(F.col("subject"))) \
                            .withColumn("topic", translated_udf(F.col("topic"))) \
                            .withColumn("path", translated_udf(F.col("path")))
subject_df_Null.display()

# COMMAND ----------

import os



current_path = os.getcwd()

print(current_path) 


# COMMAND ----------

# MAGIC %run ../CDP_AUTOMATION/Includes/Get_Env

# COMMAND ----------

import sys
sys.path.append('./.')
# import helpers

# COMMAND ----------



# COMMAND ----------

import os
import sys
# os.listdir('../CDP_AUTOMATION/Includes')
MODULE_FULL_PATH = '../CDP_AUTOMATION/Includes'
# sys.path.append(MODULE_FULL_PATH)
sys.path.append(os.path.abspath(MODULE_FULL_PATH)) 
from  import cdp_framework_setup

# COMMAND ----------

# MAGIC %run "../CDP_AUTOMATION/Includes/cdp_framework_setup"

# COMMAND ----------

exec(open('../CDP_AUTOMATION/Includes/cdp_framework_setup').read())

# COMMAND ----------

os.path.abspath(MODULE_FULL_PATH)

# COMMAND ----------

bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
file_key= 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_formatted_raw.json'

session = boto3.session.Session()
client = session.client(service_name='secretsmanager', region_name='us-east-1')
get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
s3 = session.resource('s3')
s3object = s3.Object(bucket_name,file_key)
s3_response = s3object.get()
final_data = json.loads(s3_response['Body'].read().decode('utf-8'))
print(final_data)
print("Data successfully read from S3.")
# preparing the dataframe from the obtained data
df = create_df(final_data)
# df.display()
print("Dataframe created from the data obtained from the API response.")


# date_columns = ["lastEngagedAt", "dateCompleted", "firstEngagedAt"]
# # converting the epoch timestamp column values in PST timezone
# for col_name in date_columns:
#     df = df.withColumn(col_name, convert_to_pst(col(col_name)))
#     # converting the column datatype back to string
#     df = df.withColumn(col_name, date_format(col(col_name), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
#     print(f"Column {col_name} converted to PST and formatted.")
#     print("Epoch timestamp converted to PST Date time")
# print(df.display())

# trimming the extra whitespaces from the course title
df = df.withColumn("contentName", trim(col("contentName")))
print("Trimmed extra whitespaces from Content Name column")

# Replacing the nulls in Course title with empty string
filtered_df = df.withColumn("contentName", when(col("contentName").isNull(), "").otherwise(col("contentName")))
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
display(df)

# COMMAND ----------

from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType

# Ensure final_data is a list of dictionaries

cols = list(final_data[len(final_data)-1].keys())

print(cols)
step_control_log("List of columns obtained from the data")
audit_cols = ["aud_batch_load_wid", "aud_file_nm", "aud_load_dts", "aud_row_status_ind", "aud_src_sys_id", "aud_upd_dts"]
final_cols = cols + audit_cols
step_control_log("Final column set prepared by adding the audit columns")

# schema = StructType([StructField(col, StringType(), nullable=True) for col in final_cols])
step_control_log("Schema created from the final columns")
for data in final_data: 
    if type(data[dateCompleted]) is int: 
        data[dateCompleted] = convert_to_pst(data[dateCompleted])
    data[name] = str(data[name])
# Convert dictionaries to Rows
final = spark.sparkContext.parallelize(final_data)
for fina
df = spark.createDataFrame(final, schema=schema)
df.display()

# COMMAND ----------

def fix_date(final_data):
    for data in final_data:

        print(data["firstEngagedAt"])
        print(type(data["firstEngagedAt"]))
        if isinstance(data["firstEngagedAt"], int):
            data["firstEngagedAt"] = convert_to_pst(data["firstEngagedAt"])
        elif isinstance(data["firstEngagedAt"], TimestampType):
            pass
        else:
            final_data.remove(data)

fix_date(final_data)

# COMMAND ----------


    fix_date(data,final_data)

# COMMAND ----------

with ThreadPoolExecutor(max_workers = 5) as executor:
    future= [executor.submit(format_activity_data, final,i) for final in final_data]

# COMMAND ----------

bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
file_key= 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_formatted_raw.json'

session = boto3.session.Session()
client = session.client(service_name='secretsmanager', region_name='us-east-1')
get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
s3 = session.resource('s3')
s3object = s3.Object(bucket_name,file_key)
s3_response = s3object.get()
final_data = json.loads(s3_response['Body'].read().decode('utf-8'))
print(final_data)

# COMMAND ----------

from pyspark.sql.functions import from_utc_timestamp, col, lit

def convert_to_pst(epoch_time):
    """Function to convert epoch time to PST timezone"""
    return from_utc_timestamp(lit(int(epoch_time) / 1000), "PST")

# Ensure final_data is a list of dictionaries
final_data = [data for data in final_data if isinstance(data, dict) and "lastUpdatedAt" in data]

for data in final_data:
    if isinstance(data["lastUpdatedAt"], int):
        data["lastUpdatedAt"] = convert_to_pst(data["lastUpdatedAt"])
    else:
        final_data.remove(data)
    data["name"] = str(data["name"])

# COMMAND ----------

types1 = [type(k) for k in final_data[len(final_data)-1].keys()]

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType
)

schema = StructType([
    StructField("name", StringType(), nullable=True),
    StructField("email", StringType(), nullable=True),
    StructField("uniqueUserId", StringType(), nullable=True),
    StructField("enterpriseGroups", StringType(), nullable=True),
    StructField("contentName", StringType(), nullable=True),
    StructField("contentProviderName", StringType(), nullable=True),
    StructField("contentUrn", StringType(), nullable=True),
    StructField("contentId", StringType(), nullable=True),
    StructField("latestDataAt", StringType(), nullable=True),
    StructField("assetType", StringType(), nullable=True),
    StructField("secondsViewed", StringType(), nullable=True),
    StructField("firstEngagedAt", StringType(), nullable=True),
    StructField("lastEngagedAt", StringType(), nullable=True),
    StructField("dateCompleted", TimestampType(), nullable=True),
    StructField("progressPercentage", StringType(), nullable=True),
    StructField("numberOfAssessmentsCompleted", StringType(), nullable=True)
])

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType
)

schema = StructType([
    StructField("urn", StringType(), nullable=True),
    StructField("contentId", StringType(), nullable=True),
    StructField("assetType", StringType(), nullable=True),
    StructField("skills", StringType(), nullable=True),
    StructField("lastUpdatedAt", TimestampType(), nullable=True),
    StructField("publishedAt", TimestampType(), nullable=True),
    StructField("retiredAt", TimestampType(), nullable=True),
    StructField("timeToComplete", StringType(), nullable=True),
    StructField("path", StringType(), nullable=True),
    StructField("topic", StringType(), nullable=True),
    StructField("subject", StringType(), nullable=True),
    StructField("aud_batch_load_wid", StringType(), nullable=True),
    StructField("aud_file_nm", StringType(), nullable=True),
    StructField("aud_load_dts", StringType(), nullable=True),
    StructField("aud_row_status_ind", StringType(), nullable=True),
    StructField("aud_src_sys_id", StringType(), nullable=True),
    StructField("aud_upd_dts", StringType(), nullable=True)
])

# COMMAND ----------

df= format_learning_full_activity_reports_data()

# COMMAND ----------

# df= format_learning_full_assets_reports_data()


spark.catalog.clearCache()
#getting the aud_batch_load_wid audit column using the below query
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
print("Conditional app_id passed: " +app_id)
# aud_batch_load_wid = spark.sql(selectQuery).first()[0]
# print(spark.sql(selectQuery).first()[0])
print("batch_id is:"+aud_batch_load_wid)
session_time_stamp = datetime.utcnow()

# preparing the final file name using the entity name
file_name = entity_name + "_" + endpoint_name +  "_API_Internal" + ".parquet"
print("target file name is:"+file_name)
s3_path = "s3://" + s3_bucket + "/" + folder_location
print("s3 path used fot writing is:"+s3_path)

# session_time_stamp = str(datetime.utcnow())

# updating the dataframe with audit columns
updated_df = subject_df_Null.withColumn("aud_batch_load_wid",lit(aud_batch_load_wid)) \
            .withColumn("aud_file_nm",lit(file_name)) \
            .withColumn("aud_load_dts",lit(str(session_time_stamp))) \
            .withColumn("aud_row_status_ind",lit('0')) \
            .withColumn("aud_src_sys_id",lit(app_id)) \
            .withColumn("aud_upd_dts",lit(str(session_time_stamp)))

# wrirting the updated df to the s3 loacation 
updated_df.repartition(2).write.mode("append").option("mergeSchema", "true").parquet(s3_path)


# COMMAND ----------

bucket_name = 'tpc-aws-ted-dev-edpp-raw-corp-us-east-1'
file_key = 'corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_assets_formatted_raw.json'
session = boto3.session.Session()
client = session.client(service_name='secretsmanager', region_name='us-east-1')
get_secret_value_response = client.get_secret_value(SecretId='arn:aws:secretsmanager:us-east-1:263789222982:secret:dev-tidal-svcacc-TIotU1')
formatted_data = []
s3 = session.resource('s3')
s3object = s3.Object(bucket_name, file_key)
s3_response = s3object.get()
final_data = json.loads(s3_response['Body'].read().decode('utf-8'))

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
from pyspark.sql.functions import when, col, from_utc_timestamp

def convert_to_pst(column):
    """Function to convert epoch time to PST timezone"""
    return from_utc_timestamp((column / 1000).cast("timestamp"), "PST")

def fix_date(final_data):
    final_data = final_data.withColumn(
        "lastUpdatedAt", 
        when(
            col("lastUpdatedAt").cast("string").rlike("^\d+$"), 
            convert_to_pst(col("lastUpdatedAt"))
        )
        .when(
            col("lastUpdatedAt").cast(TimestampType()), 
            col("lastUpdatedAt")
        )
        .otherwise(None)
    )
    final_data = final_data.na.drop(subset=["lastUpdatedAt"])
    return final_data

s3path = 's3://tpc-aws-ted-dev-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_Assets/' 
updated_df = spark.read.parquet(s3path)
# updated_df = fix_date(updated_df)
display(updated_df)

# COMMAND ----------

updated_df.columns

# COMMAND ----------

updated_df.display()

# COMMAND ----------

s3_path = "s3://" + s3_bucket + "/" + folder_location
df = spark.read.format("csv").option("header", "true").load(s3_path)
display(df)

# COMMAND ----------

# MAGIC %sql
# MAGIC show tables from corp_us_mart

# COMMAND ----------

# MAGIC %sql
# MAGIC show columns from corp_us_mart.txn_mrt_corp_dd_learning_linkedinlearning_activityreports_glbl

# COMMAND ----------

# MAGIC %sql
# MAGIC select assetType, 
# MAGIC        -- min(aud_load_dts), 
# MAGIC        -- max(aud_load_dts), 
# MAGIC        -- min(cast(lastEngagedAt as timestamp)), 
# MAGIC        -- max(cast(lastEngagedAt as timestamp)), 
# MAGIC        count(*) as value_count
# MAGIC from corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports
# MAGIC group by assetType , cast (aud_load_dts as timestamp)
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select min(Aud_Ld_Dts), max(Aud_Ld_Dts),min(Last_Updated_At), max(Last_Updated_At), count(*) as value_count 
# MAGIC -- from corp_us_mart.Ref_Mrt_Corp_DD_Learning_LinkedInLearning_As_Glbl
# MAGIC -- select min(Aud_Ld_Dts), max(Aud_Ld_Dts),min(Last_Updated_At), max(Last_Updated_At), count(*) as value_count 
# MAGIC -- from corp_us_mart.Ref_Mrt_Corp_DD_Learning_LinkedInLearning_As_Glbl
# MAGIC
# MAGIC -- select  min(Aud_Ld_Dts), max(Aud_Ld_Dts),min(cast(Last_Updated_At as timestamp)), max(cast(Last_Updated_At as timestamp)),  count(*) as value_count 
# MAGIC -- from corp_us_mart.ref_mrt_corp_dd_learning_linkedinlearning_assets_glbl
# MAGIC
# MAGIC
# MAGIC select  min(Aud_Ld_Dts), max(Aud_Ld_Dts),min(cast(Last_Viewed as timestamp)), max(cast(Last_Viewed as timestamp)),  count(*) as value_count 
# MAGIC from corp_us_mart.txn_mrt_corp_dd_learning_linkedinlearning_activityreports_glbl
# MAGIC group by Content_Type

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from corp_us_mart.txn_mrt_corp_dd_learning_linkedinlearning_activityreports_glbl

# COMMAND ----------

import re

# Assuming updated_df is a Spark DataFrame
content_urns = updated_df.select('contentUrn').rdd.flatMap(lambda x: x).collect()
assets = [re.findall(r"lynda\w+", urn) for urn in content_urns]
assets = [item for sublist in assets for item in sublist]  # Flatten the list
assets
import pyspark.sql.functions as F
# import pyarrow.parquet as pq
s3path = 's3://tpc-aws-ted-dev-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/' 
updated_df = spark.read.parquet(s3path)
updated_df.display()
updated_df = updated_df.withColumn("extracted_text", F.regexp_extract(F.lower(F.col("contentUrn")), r"urn:li:lynda(.+)", 1))

updated_df = updated_df.withColumn(
    "assettype",
    F.when(F.col("extracted_text").contains("course") & F.col("extracted_text").contains("video"), "VIDEO")
    .when(F.col("extracted_text").contains("course"), "COURSE")
    .when(F.col("extracted_text").contains("temp"), "temp")
    .otherwise("LEARNING_PATH")
)

assettype_counts2 = updated_df.groupBy("assettype").agg(
    F.count("*").alias("count"),
    F.max("aud_upd_dts").alias("max_date"),
    F.min("aud_upd_dts").alias("min_date")
)
display(assettype_counts2)

# COMMAND ----------

# MAGIC %sql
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