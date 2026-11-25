# Databricks notebook source
import requests
import json
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import lower, lit, udf, col, split, concat_ws, regexp_replace, when
import boto3
import math
from datetime import datetime, timedelta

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

"""notebook parameters"""
try:
    has_error = False
    error_txt = ""

    s3_bucket = dbutils.widgets.get('s3_bucket')
    folder_location = dbutils.widgets.get('folder_location')
    archive_location = dbutils.widgets.get('archive_location')
    entity_name = dbutils.widgets.get('entity_name')
    endpoint_name = dbutils.widgets.get('endpoint_name')
    batch_name = dbutils.widgets.get('batch_name')
    app_id = dbutils.widgets.get('App_Id')
    secrets_arn = dbutils.widgets.get('secrets_arn')
    secrets_arn  = secrets_arn.replace("'", "")

    step_control_log("s3_bucket is :"+s3_bucket)
    step_control_log("folder_location is: "+folder_location)
    step_control_log("archive_location is: "+archive_location)
    step_control_log("entity_name is: "+entity_name)
    step_control_log("endpoint_name is: "+endpoint_name)
    step_control_log("app_id is: "+app_id)
    step_control_log('secrets_arn is:' + secrets_arn)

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
    get_secret_value_response = client.get_secret_value(SecretId=secrets_arn)
    secval=json.loads(get_secret_value_response['SecretString'])

    base_url = secval['base_url']
    
    if entity_name.lower() == "pluralsightskills":
        api_key = secval['skills_api_key']
    elif entity_name.lower() == "pluralsighttq":
        api_key = secval['tq_api_key']
    step_control_log("Secrets obtained from secret manager")
   
except Exception as e:
    step_control_log("Error while reading the values from secret manager:" + str(e))
    raise e 

# COMMAND ----------

print('api_key')
print(api_key)

# COMMAND ----------

def create_df(data):
    """function to create dataframe from the provided data
    :param data: dataset from which df needs to be created
    """
    try:
        # getting the data columns from the dataset keys
        cols = list(data[0].keys())
        audit_cols = ["aud_batch_load_wid", "aud_file_nm", "aud_load_dts", "aud_row_status_ind", "aud_src_sys_id", "aud_upd_dts"]
        # preparing the list of final columns by adding the column with the audit columns
        final_cols = cols + audit_cols
        # prearing the required schema from the list of columns
        schema = StructType([StructField(col, StringType(), nullable=True) for col in final_cols])
        df = spark.createDataFrame(data, schema=schema)

        return df
    
    except Exception as e:
        step_control_log("There is some error in creating the Dataframe from the final data.")
        step_control_log(str(e))


# COMMAND ----------

def get_users_data():
    """function to get the user level information from Pluralsight API"""

    final_data = []

    # request body to get the total record count from users endpoint
    req_body = '{"query": "{ users {totalCount pageInfo {endCursor hasNextPage} nodes {psUserId email additionalEmails firstName lastName startedOn createdOn note teamNames isOnAccount removedOn lastLogin planId planUserId productIds}}}"}'
    res = requests.post(base_url, headers = {'Content-Type':'application/json', 'Authorization': 'Bearer {}'.format(api_key)}, data = 	req_body)

    totalCount = json.loads(res.text)['data']['users']['totalCount']
    step_control_log("Total record count for users: " + str(totalCount))

    # getting the page count by dividing the total count by 1000, since we will be fetching 1000 records at a time
    page_count = math.ceil(int(totalCount)/1000)
    step_control_log("Total page count for users: " + str(page_count))

    endCursor = ""
    for i in range(page_count):
        if i == 0:
            # request body to get the first 1000 records without passing the endCursor parameter
            req_body = '{"query": "{ users (first: 1000) { pageInfo {endCursor hasNextPage} nodes {psUserId email additionalEmails firstName lastName startedOn createdOn note teamNames isOnAccount removedOn lastLogin planId planUserId productIds}}}"}'
            
        else:
            # request body to get the next 1000 records by passing the endCursor parameter
            req_body = '{"query": "{ users (first: 1000,  after:  '+ '\\"' +  endCursor + '\\"' + ') { pageInfo {endCursor hasNextPage} nodes {psUserId email additionalEmails firstName lastName startedOn createdOn note teamNames isOnAccount removedOn lastLogin planId planUserId productIds}}}"}'

        res = requests.post(base_url, headers = {'Content-Type':'application/json', 'Authorization': 'Bearer {}'.format(api_key)}, data = 	req_body)

        data = json.loads(res.text)['data']['users']['nodes']
        print(data)
        endCursor = json.loads(res.text)['data']['users']['pageInfo']['endCursor']
        final_data.extend(data)

    return final_data

# COMMAND ----------

def get_content_progress_data():
    """function to get content progress data from Pluralsight API"""


    selectQuery = f"select MAX(CAST(TRIM(Last_Activity_On) AS TIMESTAMP)) max_last_activity from corp_us_lake.corp_dd_learning_{entity_name}_Content_Progress"

    try:
        res = spark.sql(selectQuery)
        max_last_activity = res.collect()[0].max_last_activity

        if max_last_activity:
            step_control_log('Record found in lake table')
            # Convert the max_date_completed to a datetime object
            max_last_activity = max_last_activity.date()
            step_control_log('Max Last Activity Date obtained from lake table: '+str(max_last_activity))
            startDate = max_last_activity - timedelta(days=1)
        else:
            step_control_log('No record found in lake table')
            # take the start date as 1st April 2021 if there are no records in lake table
            startDate = datetime(2021, 4, 1)
            startDate = startDate.date()

        step_control_log('Start date for loading content progress data will be: ' + str(startDate))

    except Exception as e:
        print("An error occurred:", str(e))
        step_control_log("There is some error in getting start date for loading the content progress data.")
        raise e


    # getting the current date and time
    currentDate = datetime.now()
    step_control_log('End Date for fetching the content progress data: ' + str(currentDate))

    # # getting the fiscal year based on the current date, if the current month is April then pull the entire previous fiscal year data.
    # fiscal_year = current_date.year if current_date.month > 4 else current_date.year - 1

    # # As data needs to be fetched for the current fiscal year so start date would be 1st of April
    # start_date = datetime(fiscal_year, 4, 1)

    # start_date = str(start_date.date())
    # step_control_log('Start Date for fetching the content progress data: ' + str(start_date))

    # # end date for fetching the data would be as of current date if the current month is other than April, if it is April then fetch the data till 31st March of current fiscal year
    # end_date = str(datetime(fiscal_year + 1, 3, 31).date()) if current_date.month == 4 else str(current_date.date())
    # step_control_log('End Date for fetching the content progress data: ' + str(end_date))

    date_ranges = []

    while startDate <= currentDate.date():
        endDate = min(startDate + timedelta(days=364), currentDate.date())
        date_ranges.append((str(startDate), str(endDate)))
        startDate = endDate + timedelta(days=1)

    final_data = []
    for date in date_ranges:
        # request body to get the total record count from content progress endpoint
        req_body = '{"query": "{ contentProgress (filter: {startDate: '+ '\\"' + date[0] + '\\"' + ', endDate: ' + '\\"' + date[1] + '\\"' + '}) {totalCount pageInfo {endCursor hasNextPage} nodes {planId psUserId contentType contentId contentPathName contentSlug contentTitle firstActivityOn lastActivityOn duration percentComplete isComplete completedOn idNum}}}"}'

        res = requests.post(base_url, headers = {'Content-Type':'application/json', 'Authorization': 'Bearer {}'.format(api_key)}, data = 	req_body)

        res_data = json.loads(res.text)

        step_control_log('Response code returned from Pluralsight ContentProgress 1st API request:' + str(res.status_code))

        if res_data.get('errors', None):
            step_control_log('Error Response returned from Pluarlsight ContentProgress 1st API request:' + '{}'.format(res_data['errors']))

        totalCount = res_data['data']['contentProgress']['totalCount']
        step_control_log(f"Total record count for Content Progress for date range {date[0]} to {date[1]}:" + str(totalCount))

        # getting the page count by dividing the total count by 1000, since we will be fetching 1000 records at a time
        page_count = math.ceil(int(totalCount)/1000)
        step_control_log(f"Total page count for Content Progress for date range {date[0]} to {date[1]}: " + str(page_count))

        endCursor = ""
        for i in range(page_count):
            if i == 0:
                # request body to get the first 1000 records without passing the endCursor parameter
                req_body = '{"query": "{ contentProgress (first:1000, filter:  {startDate: '+ '\\"' + date[0] + '\\"' + ', endDate: ' + '\\"' + date[1] + '\\"' + '}) { pageInfo {endCursor hasNextPage} nodes {planId psUserId contentType contentId contentPathName contentSlug contentTitle firstActivityOn lastActivityOn duration percentComplete isComplete completedOn idNum}}}"}'
            else:
                # request body to get the next 1000 records by passing the endCursor parameter
                req_body = '{"query": "{ contentProgress (first:1000, filter:  {startDate: '+ '\\"' + date[0] + '\\"' + ', endDate: ' + '\\"' + date[1] + '\\"' + '}, after:  '+ '\\"' +  endCursor + '\\"' + ') { pageInfo {endCursor hasNextPage} nodes {planId psUserId contentType contentId contentPathName contentSlug contentTitle firstActivityOn lastActivityOn duration percentComplete isComplete completedOn idNum}}}"}'

            res = requests.post(base_url, headers = {'Content-Type':'application/json', 'Authorization': 'Bearer {}'.format(api_key)}, data = req_body)
            res_data = json.loads(res.text)

            step_control_log('Response code returned from Pluralsight ContentProgress API request for date range {} to {} (page no.- {}):'.format(date[0], date[0], i) + str(res.status_code))

            if res_data.get('errors', None):
                step_control_log('Error Response returned from Pluarlsight ContentProgress API request for date range {} to {} (page no. -{}):'.format(date[0], date[0], i) + '{}'.format(res_data['errors']))

            data = res_data['data']['contentProgress']['nodes']
            # print(data)
            endCursor = res_data['data']['contentProgress']['pageInfo']['endCursor']
            final_data.extend(data)

    return final_data

# COMMAND ----------

def get_plan_info_data():
    """function to get the plan info for plan ids"""

    # preparing teh required request body to get the required details
    req_body = '{"query": "{planInfo {planId displayName}}"}'
    res = requests.post(base_url, headers = {'Content-Type':'application/json', 'Authorization': 'Bearer {}'.format(api_key)}, data = 	req_body)
    res_data = json.loads(res.text)

    step_control_log('Response code returned from Pluralsight PlanInfo API request:' + str(res.status_code))

    if res_data.get('errors', None):
        step_control_log('Error Response returned from Pluarlsight PlanInfo API request:' + '{}'.format(res_data['errors']))
    data = res_data['data']['planInfo']

    return data

# COMMAND ----------

def get_tags_data():
    """fucntion to get the subjects level data from tags API endpoint"""

    final_data = []
    # request body to get the total record count from the tags endpoint
    req_body = '{"query": "{tags {totalCount pageInfo { endCursor hasNextPage} nodes {contentId idNum level1Tags level2Tags level3Tags allTags certifications}}}"}'
    res = requests.post(base_url, headers = {'Content-Type':'application/json', 'Authorization': 'Bearer {}'.format(api_key)}, data = 	req_body)

    res_data = json.loads(res.text)

    step_control_log('Response code returned from Pluralsight Tags 1st API request:' + str(res.status_code))

    if res_data.get('errors', None):
        step_control_log('Error Response returned from Pluarlsight Tags 1st API request:' + '{}'.format(res_data['errors']))
        
    
    # getting the total record count for tags endpoint
    totalCount = res_data['data']['tags']['totalCount']
    step_control_log("Total record count for Tags: " + str(totalCount))

    # getting the total page count based on the record count, since we will pulling in 1000 records in a single request
    page_count = math.ceil(int(totalCount)/1000)
    step_control_log("Total page count for Tags: " + str(totalCount))

    endCursor = ""
    for i in range(page_count):
        if i == 0:
            # request body to get the first 1000 records without passing the endCursor parameter
            req_body = '{"query": "{tags (first:1000) {totalCount pageInfo { endCursor hasNextPage} nodes {contentId idNum level1Tags level2Tags level3Tags allTags certifications}}}"}'
        else:
            # request body to get the next 1000 records by passing the endCursor parameter
            req_body = '{"query": "{tags (first:1000, after:  '+ '\\"' +  endCursor + '\\"' + ') {totalCount pageInfo { endCursor hasNextPage} nodes {contentId idNum level1Tags level2Tags level3Tags allTags certifications}}}"}'

        res = requests.post(base_url, headers = {'Content-Type':'application/json', 'Authorization': 'Bearer {}'.format(api_key)}, data = req_body)
        res_data = json.loads(res.text)

        step_control_log('Response code returned from Pluralsight Tags API request (page no.- {}):'.format(i) + str(res.status_code))

        if res_data.get('errors', None):
            step_control_log('Error Response returned from Pluarlsight Tags API request (page no. -{}):'.format(i) + '{}'.format(res_data['errors']))

        data = res_data['data']['tags']['nodes']
        endCursor = res_data['data']['tags']['pageInfo']['endCursor']
        final_data.extend(data)

    return final_data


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

def main():
    
    try:
        # if the endpoint name passed from the nnotebook parameters is users, below block will be executed to get the user level data
        if endpoint_name.lower() == "users":
            # getting the user level data from users endpoint
            users_data = get_users_data()
            step_control_log("Users data obatined from users endpoint")

            if not users_data:
                step_control_log("No records obtained from the API")
                return

            # creating the users df from the users data obtained
            # print(users_data)
            users_df = create_df(users_data)

            # selecting and renaming the required columns in users df
            users_df = users_df.select(col('psUserId').alias('Id'),
                                       col('email').alias('Email'),
                                       col('additionalEmails').alias('Additional_Emails'),
                                       col('firstName').alias('First_Name'),
                                       col('lastName').alias('Last_Name'),
                                       col('startedOn').alias('Started_On'),
                                       col('createdOn').alias('Created_On'),
                                       col('note').alias('Note'),
                                       col('teamNames').alias('Team_Names'),
                                       col('isOnAccount').alias('Is_On_Account'),
                                       col('removedOn').alias('Removed_On'),
                                       col('lastLogin').alias('Last_Login'),
                                       col('planId').alias('Plan_Id'),
                                       col('planUserId').alias('Plan_User_Id'),
                                       col('productIds').alias('Product_Ids'))
            step_control_log("Users dataframe created from the data obtained from users endpoint")
            
            df = users_df.distinct()

        # if the endpoint name passed from the nnotebook parameters is content progress, below block will be executed to get the content progress related data
        elif endpoint_name.lower() == "content_progress":
            # getting the content progress data from contentProgress endpoint
            contentProgress_data = get_content_progress_data()
            step_control_log("Content Progress data obtained from content progress endpoint")

            if not contentProgress_data:
                step_control_log("No records obtained from the API")
                return
            
            # creating the df from the data obtained
            contentProgress_df = create_df(contentProgress_data)

            # selecting and renaming the required columns
            contentProgress_df = contentProgress_df.select(col('planId').alias('Plan_Id'),
                                                           col('psUserId').alias('User_Id'),
                                                           col('contentType').alias('Content_Type'),
                                                           col('contentId').alias('Content_Id'),
                                                           col('contentPathName').alias('Content_Path_Name'),
                                                           col('contentSlug').alias('Content_Slug'),
                                                           col('contentTitle').alias('Content_Title'),
                                                           col('firstActivityOn').alias('First_Activity_On'),
                                                           col('lastActivityOn').alias('Last_Activity_On'),
                                                           col('duration').alias('Duration'),
                                                           col('percentComplete').alias('Percent_Complete'),
                                                           col('isComplete').alias('Is_Complete'),
                                                           col('completedOn').alias('Completed_On'),
                                                           col('idNum').alias('Id_Num'))
            step_control_log("Dataframe created for content progress endpoint")
            contentProgress_df = contentProgress_df.distinct()
            
            # getting the plan related data from planInfo endpoint
            planInfo_data = get_plan_info_data()
            step_control_log('Plan related data obtained from Plan Info endpoint')
            planInfo_df = create_df(planInfo_data)
            step_control_log('Dataframe created from the plan info data obtained')

            # joining the contentprogress df with planinfo df to get the required plan names or account names from plan info df based on the plan ids present in the content progress df
            df = contentProgress_df.join(planInfo_df, contentProgress_df["Plan_Id"]==planInfo_df["planId"], how="left")
            df = df.drop(df.planId)
            df = df.withColumnRenamed('displayName', 'Account_Name')
                                                        
        # if the endpoint name passed from the nnotebook parameters is tags, below block will be executed to get the tags related data
        elif endpoint_name.lower() == "tags":
            # getting teh tags data from tags endpoint
            tags_data = get_tags_data()
            step_control_log("Tags data obtained from tags endpoint")

            if not tags_data:
                step_control_log("No records obtained from the API")
                return

            # creating the required df from tags data
            tags_df = create_df(tags_data)

            # adding a new columns Subjects which will have values based on the level3Tags column. If the level3Tags columns has null values, then it will be null in subjects as well, else need to transform it and convert it into pipe (|) delimited values.
            tags_df = tags_df.withColumn("Subjects", when(col("level3Tags").isNull(), None)
                    .otherwise(regexp_replace(concat_ws("|", split(col("level3Tags"), ", ")), r"[\[\]]", "")))
            
            step_control_log("New column Subjects added in the tags dataframe")

            # selecting and renaming the required columns in the df
            tags_df = tags_df.select(col('contentId').alias('Content_Id'),
                                     col('idNum').alias('Id_Num'),
                                     col('Subjects'),
                                     col('level1Tags').alias('Level1_Tags'),
                                     col('level2Tags').alias('Level2_Tags'),
                                     col('level3Tags').alias('Level3_Tags'),
                                     col('allTags').alias('All_Tags'),
                                     col('certifications').alias('Certifications'))
            step_control_log("Final Dataframe created for tags endpoint")
            df = tags_df.distinct()
            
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

        step_control_log("batch_id is:"+aud_batch_load_wid)

        session_time_stamp = datetime.utcnow()


        # preparing the final file name using the entity name
        file_name = entity_name + "_" + endpoint_name.title()
        file_name = file_name + "_API_Internal" + ".parquet"
        step_control_log("target file name is:"+file_name)
        s3_path = "s3://" + s3_bucket + "/" + folder_location
        step_control_log("s3 path used fot writing is:"+s3_path)
        
        # updating the dataframe with audit columns
        updated_df = df.withColumn("aud_batch_load_wid",lit(aud_batch_load_wid)) \
                    .withColumn("aud_file_nm",lit(file_name)) \
                    .withColumn("aud_load_dts",lit(str(session_time_stamp))) \
                    .withColumn("aud_row_status_ind",lit('0')) \
                    .withColumn("aud_src_sys_id",lit(app_id)) \
                    .withColumn("aud_upd_dts",lit(str(session_time_stamp)))

        # wrirting the updated df to the s3 loacation 
        updated_df.repartition(1).write.mode("overwrite").parquet(s3_path)

        print("parquet write successful")
        step_control_log("parquet write successful")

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
        step_control_log("new key to rename is:"+new_key)
        for parquet_file_key in parquet_files:    
            step_control_log("renaming this parquet file here: "+parquet_file_key)
            s3_client.copy_object(Bucket=s3_bucket, CopySource={"Bucket": s3_bucket, "Key": parquet_file_key}, Key=new_key)
            step_control_log("deleting this parquet file: "+parquet_file_key)
            print("deleting this parquet file: "+parquet_file_key)
            s3_client.delete_object(Bucket=s3_bucket, Key=parquet_file_key) 
            step_control_log("file is deleted") 

        for non_parquet_file_key in non_parquet_files:
            s3_client.delete_object(Bucket=s3_bucket, Key=non_parquet_file_key) 
            print("deleting this non parquet file: "+non_parquet_file_key)
            step_control_log("deleting this non parquet file: "+non_parquet_file_key)

        # file archival logic
        archival_file_name = entity_name + "_" + endpoint_name.title()
        archive_file_name = archival_file_name + "_API_Internal_" + str(session_time_stamp.strftime('%Y%m%d%H%M%S')) + ".parquet"
        step_control_log("archival file name is:"+archive_file_name)
        
        # lst = folder_location.split('/')
        # lst = list(filter(None, lst))
        # archive_s3_key = '/'.join(lst[:-1]) + '/' + 'archive/' + lst[-1] + '/' + archive_file_name
        archive_s3_key = archive_location + archive_file_name if archive_location.endswith("/") else archive_location + '/' + archive_file_name
        step_control_log("archive location is:"+archive_s3_key)

        archive =  archive_file(s3_bucket, new_key, archive_s3_key)
        if archive:
            step_control_log("file archived!")

        
    except Exception as e:
        step_control_log("exception came in")
        step_control_log(f"Error occurred during the data processing: {str(e)}")
        raise e


# COMMAND ----------

try:
    main()

except Exception as e:
    #Any Error In The User's Code Will Execute This Block And Updating The Default error_msg Value In The Dictionary
    step_control_log("Exception came, the error is :"+str(e))
    return_dict.update({"error_msg":str(e)})

finally:
    #The Notebook Exit Command Will Exit Once The User's Code Is Executed And It Returns The User-Updated Dictionary In String Format
    return_dict.update({"message":message})
    dbutils.notebook.exit(json.dumps(return_dict))
    print("finally executed")

# COMMAND ----------

