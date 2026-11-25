# Databricks notebook source
import requests
import base64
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
    secrets_arn = dbutils.widgets.get('secrets_arn')
    secrets_arn  = secrets_arn.replace("'", "")

    # s3_bucket = "tpc-aws-ted-dev-edpp-raw-corp-us-east-1"
    # folder_location = "corp_us_raw/DDTLearningAnalyticsHub/Cvent/Cvent_Attendees/"
    # archive_location = "corp_us_raw/DDTLearningAnalyticsHub/archive/Cvent/"
    # entity_name = "Cvent"
    # endpoint_name = "listattendees"
    # # batch_name = dbutils.widgets.get('batch_name')
    # app_id = "CORP-DATA-DIGITAL"
    # secrets_arn = "arn:aws:secretsmanager:us-east-1:263789222982:secret:CORP-DATA-DIGITAL-CVENT-SECRETMANAGER-qLnPcG"
    # # secrets_arn  = secrets_arn.replace("'", "")

    
    step_control_log("s3_bucket is :"+s3_bucket)
    step_control_log("folder_location is: "+folder_location)
    step_control_log("archive_location is: "+archive_location)
    step_control_log("entity_name is: "+entity_name)
    step_control_log("batch_name is: "+batch_name)
    step_control_log("app_id is: "+app_id)
    step_control_log("endpoint_name is: "+endpoint_name)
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
    client_id = secval["client_id"]
    client_secret = secval["client_secret"]
    
except Exception as e:
    step_control_log("Error while reading the values from secret manager:" + str(e))
    raise e 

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

def generate_auth_token(client_id, client_secret):
    """function to generate authentication token from client id and client secret"""
    global auth_token
    try:
        #Generate authentication token and base64 encode
        encoded_auth = base64.b64encode("{}:{}".format(client_id, client_secret).encode()).decode("ascii")

        auth_url = base_url + "oauth2/token"

        headers = {"Authorization": f"Basic {encoded_auth}", "Content-Type": "application/x-www-form-urlencoded"}
        req_body = {"grant_type": "client_credentials"}
        res = requests.post(auth_url, headers = headers, data = req_body)
        auth_token = json.loads(res.text)

        step_control_log("Authentication token generated")
        
        return auth_token

    except Exception as e:
        step_control_log("There is some error in generate authentication token.")
        step_control_log(str(e))
        raise e

# COMMAND ----------

def get_api_response(auth_token, url, retry_attempts=0):
    """function to get the CVENT API data"""

    try:
        validation_headers =  {'Authorization': 'Bearer {}'.format(auth_token)}
        validation_url = base_url + "token-validation"

        #making GET request to the token_validation URL
        res = requests.request("GET", validation_url, headers=validation_headers)

        if str(res.status_code) == '200':
            # preparing the required headers by passing the auth token
            headers = {'Authorization': 'Bearer {}'.format(auth_token)}

            #making GET request to the API URL
            res = requests.request("GET", url, headers=headers)

            step_control_log("Resposne code returned from the API request: " + str(res.status_code))

            # If the request is successful, returning the API response
            if str(res.status_code) == '200':
                return res
            
            # If the status code is 429 i.e. errror due to throttling then again requesting the same API URL after a delay
            elif str(res.status_code) == '429':
                print("Error code 429")
                step_control_log("Error code 429 obatined due to throttling.")
                error_res = json.loads(res.text)
                # getting the retry-after parameter from the error response
                retry_secs = error_res.get('Retry-After', None)

                if retry_secs:
                    time.sleep(int(retry_secs))
                else:
                    time.sleep(10)
                step_control_log("Maing GET request to the same url again.")
                get_api_response(auth_token, url)
            
            # Raising the value error in case any other status code is obtained
            else:
                print(res)
                retry_attempts = retry_attempts

                while retry_attempts < 10:
                    time.sleep(5)
                    retry_attempts += 1
                    return get_api_response(auth_token, url, retry_attempts=retry_attempts)
                    
                raise ValueError('There is some error in fetching data from CVENT API')
        else:
            auth_token = generate_auth_token(client_id, client_secret)
            step_control_log("New Auth token generated")
            get_api_response(auth_token, url)

    except Exception as e:
        step_control_log("Error in fetching data from CVENT API")
        step_control_log(str(e))
        raise e

# COMMAND ----------

def fetch_data(url, auth_token, format_function):
    """function to get data from the specified API endpoint"""

    try:
        raw_data = []

        res = get_api_response(auth_token, url)
        res = json.loads(res.text)
        data = res.get("data", [])

        raw_data.extend(data)

        next_page=res["paging"].get("nextToken", "")

        while next_page:
            next_url = url + f"&token={next_page}"
            res = get_api_response(auth_token, next_url)
            res = json.loads(res.text)
            data = res.get("data", [])

            raw_data.extend(data)

            next_page=res["paging"].get("nextToken", "")

        # Define a lock for thread-safe access to final_data
        data_lock = threading.Lock()
        
        formatted_data = []
        with concurrent.futures.ThreadPoolExecutor() as executor:
            # Submit tasks to fetch and process data
            attendees_data = [executor.submit(format_function, row) for row in raw_data]
            attendees_data = [future.result() for future in concurrent.futures.as_completed(attendees_data)]
            
            # Collect and extend results in a thread-safe manner
            with data_lock:
                for result in attendees_data:
                    formatted_data.append(result)

        return formatted_data
    
    except Exception as e:
        step_control_log("Error occured in getting the CVENT API data")
        step_control_log(str(e))
        raise e

# COMMAND ----------

def format_list_attendees_data(row):
    """function to format the API data obtained from listAttendees endpoint"""

    try:    
        # data = {"id": row["id"], "eventId": row["event"]["id"], "confirmationNumber": row.get("confirmationNumber", ""), "firstName": row.get("contact", {}).get("firstName", ""), "lastName": row.get("contact", {}).get("lastName", ""),"middleName": row.get("contact", {}).get("middleName", ""), "email": row.get("contact", {}).get("email", ""),  "checkedIn": row.get("checkedIn", ""), "registeredAt": row.get("registeredAt", ""), "status": row["status"], "duration": row.get("duration", "")}


        data = {"id": row["id"], "eventId": row["event"]["id"], "confirmationNumber": row.get("confirmationNumber", ""), "firstName": row.get("contact", {}).get("firstName", ""), "lastName": row.get("contact", {}).get("lastName", ""),"middleName": row.get("contact", {}).get("middleName", ""), "email": row.get("contact", {}).get("email", ""),"gender": row.get("contact", {}).get("gender", ""),  "checkedIn": row.get("checkedIn", ""), "checkIn": row.get("checkIn", ""), "checkOut": row.get("checkOut", ""), "registeredAt": row.get("registeredAt", ""), "status": row["status"], "duration": row.get("duration", ""), "registrationTypeId": row.get("registrationType", {}).get("id", ""), "registrationTypeCode": row.get("registrationType", {}).get("code", ""), "registrationTypeName": row.get("registrationType", {}).get("name", ""), "note": row.get("note", ""), "unsubscribed": row.get("unsubscribed", ""), "registrationLastModified": row.get("registrationLastModified", ""), "registrationCancelledAt": row.get("registrationCancelledAt", ""), "invitedBy": row.get("invitedBy", ""), "responseMethod": row.get("responseMethod", ""), "visibility": row.get("visibility", ""), "attendeeLastModified": row.get("attendeeLastModified", ""), "created": row.get("created", ""), "createdBy": row.get("createdBy", ""), "lastModified": row.get("lastModified", ""), "lastModifiedBy": row.get("lastModifiedBy", "")}
    
        return data
    except Exception as e:
        step_control_log("Error occurred while formatting the listAttendees endpoint data:" + str(e))
        raise e

# COMMAND ----------

def format_list_sessions_data(row):
    """function to format the list sessions data"""

    try:
        # data = {"id": row["id"], "eventId": row.get("event", {}).get("id", ""), "title": row["title"], "code": row.get("code", ""), "category": row.get("category", {}).get("name", ""), "start": row["start"], "end": row["end"], "status": row["status"], "timezone": row.get("timezone", "")}

        data = {"includedSession": row.get("includedSession", ""), "relevance": row.get("relevance", ""), "id": row["id"],  "virtual": row.get("virtual", ""), "eventId": row.get("event", {}).get("id", ""), "title": row["title"], "code": row.get("code", ""), "categoryId": row.get("category", {}).get("id", ""), "categoryName": row.get("category", {}).get("name", ""), "typeId": row.get("type", {}).get("id", ""), "typeCode": row.get("type", {}).get("code", ""), "typeName": row.get("type", {}).get("name", ""), "locationId": row.get("location", {}).get("id", ""), "locationCode": row.get("location", {}).get("code", ""), "locationName": row.get("location", {}).get("name", ""), "description": row.get("description", ""), "start": row["start"], "end": row["end"], "status": row["status"], "automaticallyOpensOn": row.get("automaticallyOpensOn", ""),"automaticallyClosesOn": row.get("automaticallyClosesOn", ""),"enableWaitlist": row.get("enableWaitlist", ""),"waitlistCapacity": row.get("waitlistCapacity", ""),"enableWaitlistVirtual": row.get("enableWaitlistVirtual", ""),"capacity": row.get("capacity", ""),"capacityUnlimited": row.get("capacityUnlimited", ""),"capacityVirtual": row.get("capacityVirtual", ""),"virtualCapacityUnlimited": row.get("virtualCapacityUnlimited", ""),"waitlistCapacityVirtual": row.get("waitlistCapacityVirtual", ""), "timezone": row.get("timezone", ""), "displayOnAgenda": row.get("displayOnAgenda", ""), "featured": row.get("featured", ""), "groupId": row.get("group", {}).get("id", ""), "openForRegistration": row.get("openForRegistration", ""), "openForAttendeeHub": row.get("openForAttendeeHub", ""),"presentationType": row.get("presentationType", ""), "dataTagCode": row.get("dataTagCode", ""), "created": row.get("created", ""), "createdBy": row.get("createdBy", ""), "lastModified": row.get("lastModified", ""), "lastModifiedBy": row.get("lastModifiedBy", "")}
        return data
    except Exception as e:
        step_control_log("Error occurred while formatting the listSessions endpoint data:" + str(e))
        raise e

# COMMAND ----------

def format_list_enrollments_data(row):
    """function to get format the list enrollments API data"""

    try:
        data = {"id": row["id"], "eventId": row["event"]["id"], "sessionId": row["session"]["id"], "attendeeId": row["attendee"]["id"] , "deleted": row.get("deleted", ""), "status": row.get("status", ""), "created": row.get("created", ""), "createdBy": row.get("createdBy", ""), "lastModified": row.get("lastModified", ""), "lastModifiedBy": row.get("lastModifiedBy", "")}
        return data

    except Exception as e:
        step_control_log("Error occurred while formatting the listEnrollments endpoint data:" + str(e))
        raise e

# COMMAND ----------

def format_list_events_data(row):
    """function to format the list events data"""

    try:
        data = {"id": row["id"],  "title": row.get("title", ""), "code": row.get("code", ""),"virtual": row.get("virtual", ""),"format": row.get("format", ""),"description": row.get("description", ""),"start": row.get("start", ""),"end": row.get("end", ""),"closeAfter": row.get("closeAfter", ""),"archiveAfter": row.get("archiveAfter", ""),"launchAfter": row.get("launchAfter", ""),"timezone": row.get("timezone", ""),"status": row.get("status", ""),"eventStatus": row.get("eventStatus", ""),"planningStatus": row.get("planningStatus", ""),"testMode": row.get("testMode", ""),"created": row.get("created", ""),"lastModified": row.get("lastModified", ""),"meetingRequestId": row.get("meetingRequestId", ""),"createdBy": row.get("createdBy", ""),"lastModifiedBy": row.get("lastModifiedBy", "")}
        return data
    except Exception as e:
        step_control_log("Error occurred while formatting the listEvents endpoint data:" + str(e))
        raise e

# COMMAND ----------

def format_list_activities_data(row):
    """function to format the list activities data"""

    try:
        data = {"id": row["id"], "activityName": row.get("name", ""), "activityType": row.get("type", ""), "attendeeId": row["attendee"]["id"], "eventId": row.get("event", {}).get("id", ""), "sessionId": row.get("data", {}).get("session", {}).get("id", ""), "eventTitle": row.get("event", {}).get("title", ""), "sessionTitle": row.get("data", {}).get("session", {}).get("title", ""), "sessionCode": row.get("data", {}).get("session", {}).get("code", ""), "eventCode": row.get("event", {}).get("code", ""),"eventTimezone": row.get("event", {}).get("timezone", ""),"created": row.get("created", ""), "checkedIn": row.get("data", {}).get("checkedIn", ""),"checkOut": row.get("data", {}).get("checkOut", ""), "status": row.get("data", {}).get("status", ""), "lastActivity": row.get("data", {}).get("lastActivity", "")}
        return data
    except Exception as e:
        step_control_log("Error occurred while formatting the listEvents endpoint data:" + str(e))
        raise e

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
    """function to execute all other functions"""

    try:
        auth_token = generate_auth_token(client_id, client_secret)
        auth_token = auth_token["access_token"]

        if endpoint_name.lower() == "listattendees":
            # url for getting attendees data
            url = base_url + "attendees?limit=200"
            data = fetch_data(url, auth_token, format_list_attendees_data)

        elif endpoint_name.lower() == "listsessions":
            #url for getting sessions data
            url = base_url + "sessions?limit=200"
            data = fetch_data(url, auth_token, format_list_sessions_data)
            
        elif endpoint_name.lower() == "listenrollments":
            #url for getting enrollments data
            url = base_url + "sessions/enrollment?limit=200"
            data  = fetch_data(url, auth_token, format_list_enrollments_data)

        elif endpoint_name.lower() == "listevents":
            #url for getting enrollments data
            url = base_url + "events?limit=200"
            data  = fetch_data(url, auth_token, format_list_events_data)

        elif endpoint_name.lower() == "listactivities":
            # select query to get max aud load date from lake table, this date will be used as start date to load the data
            selectQuery = "Select MAX(CAST(TRIM(created) AS TIMESTAMP)) AS max_aud_load_date from corp_us_lake.corp_dd_learning_cvent_activities"
            try:
                # Execute the SQL query
                res = spark.sql(selectQuery)
                # Extract the max_date_completed value
                max_aud_load_date = res.collect()[0].max_aud_load_date
                if max_aud_load_date:
                    step_control_log('Record found in lake table')
                    date_str = str(max_aud_load_date)
                    date_str = str(date_str).split('.')[0]
                    created_after_time = datetime.strptime(date_str, '%Y-%m-%d %H:%M:%S') - timedelta(days=1)
                    created_after_time = created_after_time.isoformat(timespec='seconds') + 'Z'
                else:
                    step_control_log('No record found in lake table')
                    # take the start date as 1st April 2021 if there are no records in lake table
                    startDate = datetime(2021, 4, 1)
                    date_str = str(startDate)
                    date_str = str(date_str).split('.')[0]
                    created_after_time = datetime.strptime(date_str, '%Y-%m-%d %H:%M:%S')
                    created_after_time = created_after_time.isoformat(timespec='seconds') + 'Z'

                step_control_log('Start date for loading Activities data: ' + str(created_after_time))

            except Exception as e:
                step_control_log("There is some error in getting start date for loading the Activities Learning data.")
                raise e

            #url for getting activities data
            url = base_url + "attendees/activities?limit=200&after=" + str(created_after_time) + "&filter=type eq 'session.enrolled' or type eq 'session.unenrolled' or type eq 'session.waitlisted'  or type eq 'session.checkedIn'  or type eq 'session.noShow'  or type eq 'session.checkedOut' or type eq 'event.registered' or type eq 'event.registrationCancelled' or type eq 'event.waitlisted' or type eq 'event.registrationAbandoned' or type eq 'event.checkedIn' or type eq 'event.noShow' or type eq 'event.checkedOut'"
            data  = fetch_data(url, auth_token, format_list_activities_data)

        step_control_log("Data obtained from" + str(endpoint_name) + "API endpoint")
        df = create_df(data)

        step_control_log("Dataframe created from entire dataset")       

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

        # aud_batch_load_wid = spark.sql(selectQuery).first()[0]

        # aud_batch_load_wid = "Manual_load-12345"

        step_control_log("batch_id is:"+aud_batch_load_wid)

        session_time_stamp = datetime.utcnow()

        # preparing the final file name using the entity name
        file_name = entity_name + "_" + endpoint_name.title() +  "_API_Internal" + ".parquet"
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
        archive_file_name = entity_name + "_" + endpoint_name.title() + "_API_Internal_" + str(session_time_stamp.strftime('%Y%m%d%H%M%S')) + ".parquet"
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

