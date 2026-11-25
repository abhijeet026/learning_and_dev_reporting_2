# Databricks notebook source
import requests
import json
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import col, lower, lit
import boto3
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
    batch_name = dbutils.widgets.get('batch_name')
    app_id = dbutils.widgets.get('App_Id')
    secrets_arn = dbutils.widgets.get('secrets_arn')
    secrets_arn  = secrets_arn.replace("'", "")

    step_control_log("s3_bucket is :"+s3_bucket)
    step_control_log("folder_location is: "+folder_location)
    step_control_log("archive_location is: "+archive_location)
    step_control_log("entity_name is: "+entity_name)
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
    auth_key = secval['auth_key']
    primary_subscription_key = secval['primary_subscription_key']
    secondary_subscription_key = secval['secondary_subscription_key']
    step_control_log("Secrets obtained from secret manager")

except Exception as e:
    step_control_log("Error while reading the values from secret manager:" + str(e))
    raise e 

# COMMAND ----------

def get_table_data(download_url):
    """function to get the table data from download link
    :param download_link: link to get the data for a particular entity
    """
    
    url = download_url
    step_control_log("Download URL: " + str(url))
    headers = {'Authorization': f"{auth_key}", "Content-Type": "application/json", "Ocp-Apim-Subscription-Key": f"{primary_subscription_key}"}

    #making GET request to the API URL
    req = requests.get(url, headers=headers)
    step_control_log("Response code obtained from the request: " + str(req.status_code))

    if str(req.status_code) == '200':
        data = json.loads(req.text)
        return data
    
    elif str(req.status_code) in ("400", "401"):
        step_control_log("Unauthorized Access. Client authentication failed. Please check the client credentials!")
        raise ValueError("Unauthorized Access. Client authentication failed. Please check the client credentials!")
    
    else:
        raise ValueError('There is some error in fetching data from QuickHelp API :' + str(url))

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

def get_user_history_data():
    """function to get data from QuickHelp's getUserHistory endpoint
    """

    # select query to get max date completed from lake table
    selectQuery = "SELECT MAX(CAST(UNIX_TIMESTAMP(TRIM(Date_Completed), 'MM/dd/yyyy') AS TIMESTAMP)) AS max_date_completed FROM corp_us_lake.corp_dd_learning_quickhelp"

    try:
        # Execute the SQL query
        res = spark.sql(selectQuery)
        # Extract the max_date_completed value
        max_date_completed = res.collect()[0].max_date_completed
        
        if max_date_completed:
            step_control_log('Record found in lake table')
            # Convert the max_date_completed to a datetime object
            max_date_completed = max_date_completed.date()
            step_control_log('Max Date completed obtained from lake table: '+str(max_date_completed))
            startDate = max_date_completed - timedelta(days=1)
        else:
            step_control_log('No record found in lake table')
            # take the start date as 1st April 2021 if there are no records in lake table
            startDate = datetime(2021, 4, 1)
            startDate = startDate.date()

        step_control_log('Start date for loading user history data will be: ' + str(startDate))

    except Exception as e:
        print("An error occurred:", str(e))
        step_control_log("There is some error in getting start date for loading the user history data.")
        raise e

    currentDate = datetime.now()
    step_control_log("End date for loading Data from User history endpoint: "+ str(currentDate))

    date_ranges = []
   
    # preparing the set of start and end dates with 90 days range
    while startDate <= currentDate.date():
        endDate = min(startDate + timedelta(days=90), currentDate.date())
        date_ranges.append((startDate.strftime("%m/%d/%Y"), endDate.strftime("%m/%d/%Y")))
        startDate = endDate + timedelta(days=1)

    final_data = []
    for fromDate, toDate in date_ranges:
        # preapring the url based on date ranges
        user_history_api = base_url + "User/History?fromDate={}&toDate={}".format(fromDate, toDate)
        step_control_log("getUserHistory API URL: " + str(user_history_api))
        data = get_table_data(user_history_api)
        final_data.extend(data)

    return final_data

# COMMAND ----------

def get_user_assignemnts_data():
    """function to get data from QuickHelp's getUserAssignments endpoint
    """

    user_assignments_api = base_url + "User/Assignments"
    step_control_log("getUserAssignments API URL: " + str(user_assignments_api))
    data = get_table_data(user_assignments_api)

    return data

# COMMAND ----------

def get_skill_paths_data():
    """function to get the data for skillpaths"""

    list_skillPath_api = base_url + "SkillPaths/List"
    step_control_log("listSkillPath API URL: " + str(list_skillPath_api))
    data = get_table_data(list_skillPath_api)

    return data

# COMMAND ----------

def get_skill_path_assets_data(skillPath_id):
    """function to get assets related to skillpaths"""

    skillPaths_assets_api = base_url + 'SkillPaths/Assets?skillPathId={}'.format(skillPath_id) 
    data = get_table_data(skillPaths_assets_api)   

    return data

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
        if entity_name == "QuickHelpSkillPaths":
            # getting the data from getUserAssignments API endpoint
            data = get_user_assignemnts_data()
            step_control_log("Data obtained for QuickSkillPaths entity from getUserAssignments API endpoint")

            if not data:
                step_control_log("No records obtained from the API")
                return

            # creating df from the obtained data
            df = create_df(data)
            step_control_log("Dataframe created for QuickHelpSkillPaths entity")

            # selecting and renaming the required columns
            df = df.select(col('userId').alias('User_Id'),
                           col('firstName').alias('First_Name'),
                           col('lastName').alias('Last_name'),
                           col('department').alias('Department'),
                           col('jobTitle').alias('Job_Title'),
                           col('email').alias('Email'),
                           col('country').alias('Country'),
                           col('dateStarted').alias('Date_Started'),
                           col('dateCompleted').alias('Date_Completed'),
                           col('dueDate').alias('Due_Date'),
                           col('title').alias('Title'),
                           col('type').alias('Type'),
                           col('url').alias('Url'))
            step_control_log("New Dataframe created for QuickHelpSkillPaths entity after selecting and renaming the columns")

            # filtering out the distinct rows from the df
            df = df.distinct()

        
        elif entity_name == "QuickHelp":
            # getting the data from getUserHistory endpoint
            data = get_user_history_data()
            step_control_log("Data obtained for QuickHelp entity from getUserHistory API endpoint")

            if not data:
                step_control_log("No records obtained from the API")
                return

            # creating df from the obtained data
            df = create_df(data)
            step_control_log("Dataframe created for QuickHelp entity")

            # df = df.withColumn('Date_Started', lit(None))
            # df = df.withColumn('Date_Started', df['Date_Started'].cast('string'))

            # selecting and renaming the required columns
            df = df.select(col('id').alias('Id'),
                           col('dateCompleted').alias('Date_Completed'),
                           col('title').alias('Title'),
                           col('description').alias('Description'),
                           col('type').alias('Type'),
                           col('duration').alias('Duration'),
                           col('categoryId').alias('Category_Id'),
                           col('categoryTitle').alias('Category_Name'),
                           col('topicId').alias('Topic_Id'),
                           col('topicTitle').alias('Topic_Name'),
                           col('firstName').alias('First_Name'),
                           col('lastName').alias('Last_Name'),
                           col('department').alias('Department'),
                           col('jobTitle').alias('Job_Title'),
                           col('email').alias('Email'),
                           col('userId').alias('User_Id'),
                           col('country').alias('Country'),
                           col('status').alias('Status'),
                           col('url').alias('Url')
                           )
            step_control_log("New Dataframe created for QuickHelp entity after selecting and renaming the columns")

            df = df.distinct()
            

        else:
            # getting the data from listSkillPaths endpoint
            data = get_skill_paths_data()
            step_control_log("Data obtained for SkillPaths from listSkillPaths API endpoint")
            skillPaths_df = create_df(data)
            step_control_log("Dataframe created for SkillPaths")

            skillPath_assets_data = []
            for row in skillPaths_df.collect():
                # getting the data from getSkillPAthAssets endpoint by passing in skillpath id
                data = get_skill_path_assets_data(row["id"])
                if data:
                    # adding the skillpath data along with the data obatined from the skillpathassets data
                    res = [dict(item, **{'SkillPath_Id': str(row["id"]), 'SkillPath_Title': str(row["title"]), 'SkillPath_Url': row["url"], 'SkillPath_Description': row["description"]}) for item in data]
                    skillPath_assets_data.extend(res) 
            step_control_log("Final Data obtained for SkillPathsAssets from getSkillPathAssets API endpoint")

            if not skillPath_assets_data:
                step_control_log("No records obtained from the API")
                return

            df = create_df(skillPath_assets_data)
            step_control_log("Dataframe created for SkillPathsAssets")

            # selecting and renaming the required columns
            df = df.select(col('SkillPath_Id'),
                           col('SkillPath_Title'),
                           col('SkillPath_Url'),
                           col('SkillPath_Description'),
                           col('id').alias('Asset_Id'),
                           col('title').alias('Asset_Title'),
                           col('type').alias('Asset_Type'),
                           col('description').alias('Asset_Description'),
                           col('duration').alias('Asset_Duration'),
                           col('assessments').alias('Assessments'),
                           col('topicId').alias('Topic_Id'),
                           col('topic').alias('Topic_Title'),
                           col('categoryId').alias('Category_Id'),
                           col('category').alias('Category_Name'),
                           col('creator').alias('Creator'),
                           col('courseId').alias('Course_Id'),
                           col('courseTitle').alias('Course_Title'))
            step_control_log("SkillPathsAssets Dataframe columns selected and renamed")
            
            df = df.distinct()

        step_control_log('Record count in final dataframe: ' + str(len(df.collect())))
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
        file_name = entity_name + "_API_Internal" + ".parquet"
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
        archive_file_name = entity_name + "_API_Internal_" + str(session_time_stamp.strftime('%Y%m%d%H%M%S')) + ".parquet"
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
    print(e)
    step_control_log("Exception came, the error is :"+str(e))
    return_dict.update({"error_msg":str(e)})

finally:
    #The Notebook Exit Command Will Exit Once The User's Code Is Executed And It Returns The User-Updated Dictionary In String Format
    return_dict.update({"message":message})
    dbutils.notebook.exit(json.dumps(return_dict))
    print("finally executed")

# COMMAND ----------

