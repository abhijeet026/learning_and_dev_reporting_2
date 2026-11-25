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

# s3_bucket = params['s3_bucket']
# folder_location = params['folder_location']
# archive_location = params['archive_location']
# entity_name = params['entity_name']
# batch_name = params['batch_name']
# app_id = params['App_Id']
# endpoint_name = params['endpoint_name'] 
# linkedinlearning_secrets_arn = params['linkedinlearning_secrets_arn']
# linkedinlearning_secrets_arn  = linkedinlearning_secrets_arn.replace("'", "")
# translation_hub_secrets_arn = params['translation_hub_secrets_arn']
# translation_hub_secrets_arn  = translation_hub_secrets_arn.replace("'", "")

# COMMAND ----------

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

def generate_access_token():
    """function to generate the access token"""

    # auth url to generate the access token
    url = "https://www.linkedin.com/oauth/v2/accessToken"
    req_body = {'grant_type': 'client_credentials',
                'client_id': client_id,
                'client_secret': client_secret}
    
    res = requests.post(url, data=req_body)
    
    step_control_log("Status code obtained from access token request: "+ str(res.status_code))
    if str(res.status_code) == "200":
        res = json.loads(res.text)
        access_token = res.get("access_token", "")
        return access_token
    
    elif str(res.status_code) in ("400", "401"):
        step_control_log("Unauthorized Access. Client authentication failed. Please check the client credentials!")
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
        step_control_log("List of columns obtained from the data")
        audit_cols = ["aud_batch_load_wid", "aud_file_nm", "aud_load_dts", "aud_row_status_ind", "aud_src_sys_id", "aud_upd_dts"]
        final_cols = cols + audit_cols
        step_control_log("Final column set prepared by adding the audit columns")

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

def get_date_ranges():
    """function to get the date ranges to get the Linkedin data, since for LinkedIn API there is a maximum limit of 2 weeks for fetching the data"""
    
    # select query to get max aud load date from lake table, this date will be used as start date to load the data
    selectQuery = "Select MAX(CAST(TRIM(aud_load_dts) AS TIMESTAMP)) AS max_aud_load_date from corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports"

    try:
        # Execute the SQL query
        res = spark.sql(selectQuery)
        # Extract the max_date_completed value
        max_aud_load_date = res.collect()[0].max_aud_load_date

        current_date = datetime.now()

        if max_aud_load_date:
            # step_control_log('Record found in lake table')

            max_date  = max_aud_load_date.date()
            # step_control_log("Max date from lake table: " +  str(max_date))

            # getting the fiscal year based on the current date, if the current month is April then pull the entire previous fiscal year data.
            fiscal_year = current_date.year if max_date.month >= 4 else current_date.year - 1
            # step_control_log("Fiscal year for start date: " + str(fiscal_year))

            # As data needs to be fetched for the current fiscal year so start date would be 1st of April
            # startDate = datetime(fiscal_year, 4, 1)    
            # print("max_date", max_date)    
            endDate = max_date
            # print("endDate",endDate)
            # Convert the max_date_completed to a datetime object
            # step_control_log('Max Audit load date obtained from lake table: '+str(max_aud_load_date))
            # startDate = max_aud_load_date - timedelta(days=1)
            
        else:
            # step_control_log('No record found in lake table')
            # take the start date as 1st April 2021 if there are no records in lake table
            startDate = datetime(2021, 4, 1)

        # step_control_log('Start date for loading LinkedIn data: ' + str(startDate))

    except Exception as e:
        # step_control_log("There is some error in getting start date for loading the LinkedIn Learning data.")
        raise e

    # endDate = current_date
    # endDate = max_aud_load_date.month + 1
    # endDate = datetime(max_aud_load_date, 4, 1) 
    startDate = max_date - timedelta(days=1)
    # print("startDate",startDate)
    # step_control_log("End date for loading LinkedIn Data: "+ str(endDate))

    date_ranges = []


    # will get all the timestamp from the start date till end date in a list with 2 weeks time interval.
    while startDate < endDate:
        # converitng the datetime in milliseconds
        # start_timestamp = int(startDate.timestamp() * 1000)
        # start_timestamp = int(startDate)
        # end_timestamp = int((startDate + timedelta(weeks=2)).timestamp() * 1000)
        # appending the value in list
        date_ranges.append(str(startDate))
        # adding 2 weeks time interval
        startDate += timedelta(days=1)
        # print("startDate",startDate)
        print("date_ranges", date_ranges)
    # step_control_log("StartedAt timestamp ranges: " + ", ".join(date_ranges))
    return date_ranges

# COMMAND ----------

#get_date_ranges()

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
                step_control_log("Error code 429 obtained due to throttling.")
                time.sleep(20)
            else:
                step_control_log(f"Error in API call, status code: {res.status_code}")
                time.sleep(20)
            retries -= 1
        except requests.ConnectionException as e:
            step_control_log(f"Connection exception: {str(e)}")
            retries -= 1
            if retries == 0:
                raise
    raise Exception("Max retries exceeded.")

# COMMAND ----------

def fetch_learning_activity_reports_data(startedAt, assetType, access_token):
    """function to get the API response from learningActivityReports endpoint"""
    ## TODO: Verify the paging method and implement it
    api_responses = []

    # preparing teh initial url
    initial_url = base_url + "learningActivityReports?aggregationCriteria.primary=INDIVIDUAL&aggregationCriteria.secondary=CONTENT&q=criteria&contentSource=ALL_SOURCES&start=0&assetType=" + str(assetType) + "&startedAt=" + str(startedAt) +"&timeOffset.unit=WEEK&timeOffset.duration=2"

    step_control_log("Initial url: "+initial_url)
    step_control_log("access_token: "+access_token)
    res = get_api_response( initial_url, access_token)
    
    # appending the data in a list
    api_responses.extend(res.get('elements', []))
    # getting the total record count from the initial url
    total_count = res.get('paging', {}).get('total', 0)
    step_control_log("Total record count from above url: "+ str(total_count))
    
    # getting the page count, as we will be fetching 1000 records in a single request
    page_count = math.ceil(int(total_count)/1000)
    step_control_log("Total page count obtained from record count: " + str(page_count))

    # looping over the pages to get all the data (pagination)
    for page_no in range(1, page_count):
        start_param = str(page_no*1000)
        api_url =  base_url +"learningActivityReports?aggregationCriteria.primary=INDIVIDUAL&aggregationCriteria.secondary=CONTENT&q=criteria&contentSource=ALL_SOURCES&count=1000&start=" + start_param + "&assetType=COURSE&startedAt=" + str(startedAt) +"&timeOffset.unit=WEEK&timeOffset.duration=2"

        res = get_api_response(api_url, access_token)

        api_responses.extend(res.get('elements', []))

    return api_responses


# COMMAND ----------

# def fetch_learning_assets_data(page_no, assetType, access_token):
#     """function to get the API response from learningAssets endpoint"""

#     start_param = str(page_no*100)

#     api_url =  base_url +"learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=" + start_param + "&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)"

#     res = get_api_response(api_url, access_token)

#     api_response = res.get('elements', [])

#     return api_response


# COMMAND ----------

def fetch_learning_assets_data(page_no, assetType, access_token):
    """function to get the API response from learningAssets endpoint"""
    ## TODO: Verify the paging method and implement it
    api_responses = []
    
    # preparing the initial url
    initial_url = base_url + "learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=0&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)"

    step_control_log("Initial url: "+initial_url)
    step_control_log("access_token: "+access_token)
    #print("Initial url: ", initial_url)
    res = get_api_response(initial_url, access_token)
    
    # appending the data in a list
    api_responses.extend(res.get('elements', []))
    # getting the total record count from the initial url
    total_count = res.get('paging', {}).get('total', 0)
    step_control_log("Total record count from above url: "+ str(total_count))
    
    # getting the page count, as we will be fetching 1000 records in a single request
    page_count = math.ceil(int(total_count)/1000)
    step_control_log("Total page count obtained from record count: " + str(page_count))

    # looping over the pages to get all the data (pagination)
    for page_no in range(1, page_count):
        start_param = str(page_no*1000)
        api_url =  base_url +"learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=" + start_param + "&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)"

        res = get_api_response(api_url, access_token)

        api_response = res.get('elements', [])

    return api_response

# COMMAND ----------

def format_learning_assets_data(res, assetType):
    """function to format the data obtained from learning assets API endpoint"""

    data = {'urn': '', 'contentId': '', 'assetType': assetType, 'skills': '', 'lastUpdatedAt': '', 'publishedAt': '', 'retiredAt': '', 'timeToComplete': ''}

    data['urn'] = res.get('urn', '')
    data['contentId'] = data['urn'].split(":")[-1] if data.get('urn') else ''
    data['contentId'] = data['contentId'].rstrip(')')
    details = res.get('details', {})

    if details:
        data['lastUpdatedAt'] = details.get('lastUpdatedAt', '')
        data['publishedAt'] = details.get('publishedAt', '')
        data['retiredAt'] = details.get('retiredAt', '')

        classifications = details.get('classifications', [])

        skills = []
        for classification in classifications:
            associatedClassification = classification.get('associatedClassification', {})

            if associatedClassification.get('type', '').lower() == "skill":
                skills.append(associatedClassification.get('name', {}).get('value', ''))
        
        data['skills'] = ", ".join(skills)

        
        timeToComplete_dict = details.get('timeToComplete', {})
        unit = timeToComplete_dict.get('unit', '')

        if unit.lower() == "second":
            data['timeToComplete'] = timeToComplete_dict.get('duration', '')
        elif unit.lower() == "minute":
            data['timeToComplete'] = int(timeToComplete_dict.get('duration', ''))*60
        elif unit.lower() == "hour":
            data['timeToComplete'] = int(timeToComplete_dict.get('duration', ''))*3600

    return data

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

def format_learning_activity_reports_data(res, assetType):
    """function to format the resposne obtain from the learnig activity report API endpoint as per the required format"""

    data = {}
    learner_details = res.get('learnerDetails', {})
    learner_details["enterpriseGroups"] = ", ".join(learner_details.get('enterpriseGroups', []))

    content_details = res.get('contentDetails', {})

    data.update(get_learner_data(learner_details))
    data.update(get_content_data(content_details))
    data['contentId'] = data['contentUrn'].split(":")[-1] if data.get('contentUrn') else ''
    data['contentId'] = data['contentId'].rstrip(')')

    activities = res.get('activities', [])
    
    activity_dict = {'assetType': assetType, "secondsViewed": '', 'firstEngagedAt': '', 'lastEngagedAt': '', 'dateCompleted': '', 'progressPercentage': 0,  'numberOfAssessmentsCompleted': 0}

    for activity in activities:
        activity_dict = get_activity_data(activity, activity_dict)

    data.update(activity_dict)

    return data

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

def main():

    try:
        # generate an access token
        access_token = generate_access_token()
        step_control_log("Access token generated")
        step_control_log(access_token)
        
        # get required date ranges 
        date_ranges = get_date_ranges()

        # defining the different asset types for which data needs to be fetched
        #assetTypes = ["COURSE", "LEARNING_PATH", "VIDEO"]
        assetTypes = ["COURSE", "LEARNING_PATH"]
        final_data = []

        # Define a lock for thread-safe access to final_data
        data_lock = threading.Lock()

        with concurrent.futures.ThreadPoolExecutor() as executor:
            if endpoint_name.lower() == "activityreports":
                
                for assetType in assetTypes:
                    combined_api_responses = []

                    step_control_log("Asset type for current execution: " + str(assetType))
                    # Submit tasks to fetch and process data from URLs concurrently
                    activityreports_futures1 = [executor.submit(fetch_learning_activity_reports_data, startedAt, assetType, access_token) for startedAt in date_ranges]
                    activityreports_results1 = [future.result() for future in concurrent.futures.as_completed(activityreports_futures1)]
                    
                    # Collect and extend results in a thread-safe manner
                    with data_lock:
                        for result in activityreports_results1:
                            combined_api_responses.extend(result)

                    # Submit tasks to format data concurrently
                    activityreports_futures2 = [executor.submit(format_learning_activity_reports_data, data, assetType) for data in combined_api_responses]
                    activityreports_results2 = [future.result() for future in concurrent.futures.as_completed(activityreports_futures2)]
                    
                    # Collect and extend results in a thread-safe manner
                    with data_lock:
                        for result in activityreports_results2:
                            final_data.append(result)

                if not final_data:
                    step_control_log("No records obtained from the API")
                    return
                
                # preparing the dataframe from the obtained data
                df = create_df(final_data)
                step_control_log("Dataframe created from the data obtained from the API response.")
                print(df.display())
                date_columns =  ["firstEngagedAt", "lastEngagedAt", "dateCompleted"]
                # converting the epoch timetamp column values in PST timezone
                for col_name in date_columns:
                    df = df.withColumn(col_name, convert_to_pst(col(col_name)))
                    #converting the column datatype back to string
                    df = df.withColumn(col_name, date_format(col_name, "yyyy-MM-dd'T'HH:mm:ss'Z'"))
                step_control_log("Epoch timestamp converted to PST Date time")
                print(df.display())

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


            elif endpoint_name.lower() == "assets":
                step_control_log('assets')
                for assetType in assetTypes:
                    combined_api_responses = []

                    step_control_log("Asset type for current execution: " + str(assetType))
                    print("assetType", assetType)

                    # preparing teh initial url
                    initial_url = base_url + "learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=0&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)"

                    step_control_log("Initial url: "+initial_url)
                    #print("Initial url: ", initial_url)

                    res = get_api_response(initial_url, access_token)
                    print("res", res)

                    # appending the data in a list
                    combined_api_responses.extend(res.get('elements', []))
                    # getting the total record count from the initial url
                    total_count = res.get('paging', {}).get('total', 0)
                    step_control_log("Total record count from above url: "+ str(total_count))
                    print("Total record count from above url: ", total_count)

                    # getting the page count, as we will be fetching 1000 records in a single request
                    page_count = math.ceil(int(total_count)/100)
                    step_control_log("Total page count obtained from record count: " + str(page_count))
                    print("Total page count obtained from record count: ", page_count)
                    page_size = 100
                    batches = math.ceil(page_count/page_size)

                    # looping over the pages to get all the data (pagination)
                    for page_no in range(1, page_count):
                        start_param = str(page_no*1000)
                        api_url =  base_url +"learningAssets?q=criteria&assetFilteringCriteria.assetTypes[0]=" + str(assetType) + "&assetRetrievalCriteria.includeRetired=true&assetFilteringCriteria.licensedOnly=true&start=" + start_param + "&count=100&fields=urn,details:(classifications,lastUpdatedAt,publishedAt,timeToComplete,retiredAt)"

                        res = get_api_response(api_url, access_token)
                        
                        api_response = res.get('elements', [])
                        print("api_response", api_response)

                    return api_response
                    page_ranges = [(i * page_size + 1, min((i + 1) * page_size, page_count + 1)) for i in range(batches)]

                    for page_range in page_ranges:
                        assets_futures_new = [executor.submit(fetch_learning_assets_data, page_no, assetType, access_token) for page_no in range(page_range[0], page_range[1]+1)]
                        #assets_futures_new = [executor.submit(fetch_learning_assets_data, assetType, access_token) for page_no in range(page_range[0], page_range[1]+1)]
                        assets_results1 = [future.result() for future in concurrent.futures.as_completed(assets_futures_new)]
                    
                        print("page_no", page_no)

                        # Collect and extend results in a thread-safe manner
                        with data_lock:
                            for result in assets_results1:
                                combined_api_responses.extend(result)
                                
                    step_control_log("Lenght of combined response:" + str(len(combined_api_responses)))
                    print("combined_api_responses", combined_api_responses)

                    # Submit tasks to format data concurrently
                    assets_futures2 = [executor.submit(format_learning_assets_data, data, assetType) for data in combined_api_responses]
                    assets_results2 = [future.result() for future in concurrent.futures.as_completed(assets_futures2)]
                        
                    # Collect and extend results in a thread-safe manner
                    with data_lock:
                        for result in assets_results2:
                            final_data.append(result)
                            step_control_log("FinalData log"+ str(final_data))

                    step_control_log("FinalData end"+ str(final_data))
                    print("final_data", final_data)

                    # # Submit tasks to fetch and process data from URLs concurrently
                    # assets_futures1 = [executor.submit(fetch_learning_assets_data, page_no, assetType, access_token) for page_no in range(1, page_count)]
                    # assets_results1 = [future.result() for future in concurrent.futures.as_completed(assets_futures1)]
                    
                    # # Collect and extend results in a thread-safe manner
                    # with data_lock:
                    #     for result in assets_results1:
                    #         combined_api_responses.extend(result)

                    # # Submit tasks to format data concurrently
                    # assets_futures2 = [executor.submit(format_learning_assets_data, data, assetType) for data in combined_api_responses]
                    # assets_results2 = [future.result() for future in concurrent.futures.as_completed(assets_futures2)]
                    
                    # # Collect and extend results in a thread-safe manner
                    # with data_lock:
                    #     for result in assets_results2:
                    #         final_data.append(result)

                if not final_data:
                    print("No records obtained from the API")
                    
                    return
                
                # preparing the dataframe from the obtained data
                df = create_df(final_data)
                step_control_log("Dataframe created from the data obtained from the API response.")
                print("Dataframe created from the data obtained from the API response")

                date_columns =  ["lastUpdatedAt", "publishedAt", "retiredAt"]
                # converting the epoch timetamp column values in PST timezone
                for col_name in date_columns:
                    df = df.withColumn(col_name, convert_to_pst(col(col_name)))
                    #converting the column datatype back to string
                    df = df.withColumn(col_name, date_format(col_name, "yyyy-MM-dd'T'HH:mm:ss'Z'"))
                    step_control_log("DataFrame log"+ df.display())
                step_control_log("Epoch timestamp converted to PST Date time")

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
        step_control_log("Conditional app_id passed: " +app_id)
        # aud_batch_load_wid = spark.sql(selectQuery).first()[0]
        # print(spark.sql(selectQuery).first()[0])
        step_control_log("batch_id is:"+aud_batch_load_wid)
        session_time_stamp = datetime.utcnow()

        # preparing the final file name using the entity name
        file_name = entity_name + "_" + endpoint_name +  "_API_Internal" + ".parquet"
        step_control_log("target file name is:"+file_name)
        s3_path = "s3://" + s3_bucket + "/" + folder_location
        step_control_log("s3 path used fot writing is:"+s3_path)

        # session_time_stamp = str(datetime.datetime.utcnow())
        
        # updating the dataframe with audit columns
        updated_df = df.withColumn("aud_batch_load_wid",lit(aud_batch_load_wid)) \
                    .withColumn("aud_file_nm",lit(file_name)) \
                    .withColumn("aud_load_dts",lit(str(session_time_stamp))) \
                    .withColumn("aud_row_status_ind",lit('0')) \
                    .withColumn("aud_src_sys_id",lit(app_id)) \
                    .withColumn("aud_upd_dts",lit(str(session_time_stamp)))

        # wrirting the updated df to the s3 loacation 
        updated_df.repartition(1).write.mode("overwrite").parquet(s3_path)

        step_control_log("parquet write successful")
        print("parquet write successful")

        objs = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=folder_location, Delimiter="/")

        # separating the list of parquet and non-parquet files obtained from the s3 location
        parquet_files = []
        non_parquet_files = []
        for obj in objs['Contents']:
            if obj['Key'].endswith('.parquet'):
                parquet_files.append(obj['Key'])
            else:
                non_parquet_files.append(obj['Key'])

        new_key = folder_location + file_name
        print("new key to rename is:"+new_key)
        for parquet_file_key in parquet_files:    
            print("renaming this parquet file here: "+parquet_file_key)
            s3_client.copy_object(Bucket=s3_bucket, CopySource={"Bucket": s3_bucket, "Key": parquet_file_key}, Key=new_key)
            print("deleting this parquet file: "+parquet_file_key)
            print("deleting this parquet file: "+parquet_file_key)
            s3_client.delete_object(Bucket=s3_bucket, Key=parquet_file_key) 
            print("file is deleted") 

        for non_parquet_file_key in non_parquet_files:
            s3_client.delete_object(Bucket=s3_bucket, Key=non_parquet_file_key) 
            print("deleting this non parquet file: "+non_parquet_file_key)
            print("deleting this non parquet file: "+non_parquet_file_key)

        # file archival logic
        archive_file_name = entity_name + "_" + endpoint_name + "_API_Internal_" + str(session_time_stamp.strftime('%Y%m%d%H%M%S')) + ".parquet"
        print("archival file name is:"+archive_file_name)
        
        # lst = folder_location.split('/')
        # lst = list(filter(None, lst))
        # archive_s3_key = '/'.join(lst[:-1]) + '/' + 'archive/' + lst[-1] + '/' + archive_file_name
        archive_s3_key = archive_location + archive_file_name if archive_location.endswith("/") else archive_location + '/' + archive_file_name
        print("archive location is:"+archive_s3_key)

        archive =  archive_file(s3_bucket, new_key, archive_s3_key)
        if archive:
            print("file archived!")

    except Exception as e:
        print("exception came in")
        print(f"Error occurred during the data processing: {str(e)}")
        raise e

# COMMAND ----------

try:
    main()

except Exception as e:
    #Any Error In The User's Code Will Execute This Block And Updating The Default error_msg Value In The Dictionary
    print(e)
    step_control_log("Exception came, the error is :"+str(e))
    return_dict.update({"error_msg":str(e)})

finally:
    #The Notebook Exit Command Will Exit Once The User's Code Is Executed And It Returns The User-Updated Dictionary In String Format
    return_dict.update({"message":message})
    dbutils.notebook.exit(json.dumps(return_dict))
    print("finally executed")