# Databricks notebook source
import requests
import json
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import col, lower, lit, date_format, udf, regexp_replace, when, current_timestamp, trim
import boto3
from datetime import datetime, timedelta
import base64
import time
import concurrent.futures
import threading
import math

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
    udemy_secrets_arn = dbutils.widgets.get('udemy_secrets_arn')
    udemy_secrets_arn  = udemy_secrets_arn.replace("'", "")

    translation_hub_secrets_arn = dbutils.widgets.get('translation_hub_secrets_arn')
    translation_hub_secrets_arn  = translation_hub_secrets_arn.replace("'", "")

    step_control_log("s3_bucket is :"+s3_bucket)
    step_control_log("folder_location is: "+folder_location)
    step_control_log("archive_location is: "+archive_location)
    step_control_log("entity_name is: "+entity_name)
    step_control_log("app_id is: "+app_id)
    step_control_log('udemy_secrets_arn is:' + udemy_secrets_arn)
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
    get_secret_value_response = client.get_secret_value(SecretId=udemy_secrets_arn)
    secval=json.loads(get_secret_value_response['SecretString'])

    api_base_url = secval['base_url']
    client_id = secval['client_id']
    client_secret = secval['client_secret']
    account_id = secval['account_id']
    account_name = secval['account_name']
    step_control_log("Secrets obtained from secret manager")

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
    
    step_control_log("Secrets obtained from secret manager")

except Exception as e:
    step_control_log("Error while reading the values from secret manager:" + str(e))
    raise e 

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

def generate_auth_token(client_id, client_secret):
    """function to generate authentication token from client id and client secret"""

    #Generate authentication token and base64 encode
    auth_token = base64.b64encode("{}:{}".format(client_id, client_secret).encode()).decode("ascii")
    step_control_log("Authentication token generated")
    
    return auth_token

# COMMAND ----------

def get_api_response(auth_token, url, retry_attempts=0):
    """function to get the Udemy API data"""

    # preparing the required headers by passing the auth token
    headers = {'Authorization': 'Basic {}'.format(auth_token)}

    #making GET request to the API URL
    res = requests.request("GET", url, headers=headers)
    
    step_control_log("Resposne code returned from the API request: " + str(res.status_code))

    # If the request is successful, returning the API response
    if str(res.status_code) == '200':
        return res
    
    elif str(res.status_code) in ("400", "401"):
        step_control_log("Unauthorized Access. Client authentication failed. Please check the client credentials!")
        raise ValueError("Unauthorized Access. Client authentication failed. Please check the client credentials!")


    # If the status code is 429 i.e. errror due to throttling then again requesting the same API URL after a delay
    elif str(res.status_code) == '429':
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
        retry_attempts = retry_attempts

        while retry_attempts < 10:
            time.sleep(5)
            retry_attempts += 1
            return get_api_response(auth_token, url, retry_attempts=retry_attempts)
            
        raise ValueError('There is some error in fetching data from Udemy API')

# COMMAND ----------

def fetch_data(url, auth_token):
    """Fetch and process data for a single URL"""

    try:
        data = get_api_response(auth_token, url)
        step_control_log("Response obtained from the API request")
        data = json.loads(data.text)
        return data.get("results", [])
    except Exception as e:
        step_control_log(f"Error fetching data from URL {url}: {str(e)}")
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
        print("Translation done!")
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

def main():

    try:
        step_control_log("Calling the function to generatee authentication token.")
        auth_token = generate_auth_token(client_id, client_secret)

        # select query to get max aud load date from lake table
        selectQuery = "SELECT MAX(CAST(TRIM(aud_load_dts) AS TIMESTAMP)) AS max_aud_load_date FROM corp_us_lake.corp_dd_learning_udemy"

        try:
            # Execute the SQL query
            res = spark.sql(selectQuery)
            # Extract the max_date_completed value
            max_aud_load_date = res.collect()[0].max_aud_load_date
            
            if max_aud_load_date:
                step_control_log('Record found in lake table')
                # Convert the max_date_completed to a datetime object
                max_aud_load_date = max_aud_load_date.date()
                step_control_log('Max Aud load date obtained from lake table: '+str(max_aud_load_date))
                startDate = max_aud_load_date - timedelta(days=1)
                step_control_log("start date based on max aud load date: "+str(startDate))

                currentDate = datetime.now().date()
                step_control_log("Current Date: "+str(currentDate))

                # when including a “from_date” and “to_date” parameter, there is a limit on the lookback period of 120 days. If either of the parameters is greater than 120 days in the past, the API request will fail
                dateCheck = currentDate - timedelta(days=120)
                step_control_log("Date check date "+str(dateCheck))

                if startDate > dateCheck:
                    step_control_log("Start date is within last four months")
                    from_date = startDate
                    to_date = currentDate
                else:
                    step_control_log("Start date is not within last four months")
                    from_date = None
                    to_date = None
            else:
                step_control_log('No record found in lake table')
                # take the start date as 1st April 2021 if there are no records in lake table
                from_date = None
                to_date = None

            step_control_log('Start date for loading Data for Udemy: ' + str(from_date))
            step_control_log("End date for loading Data for Udemy: "+ str(to_date))

        except Exception as e:
            step_control_log("There is some error in getting start date for loading the user history data.")
            raise e

        # if both the parameters are present then adding from_date and to_date in the url
        if from_date and to_date:
            endpoint = f"organizations/{account_id}/analytics/user-course-activity?from_date={from_date}&to_date={to_date}&"
        else:
            endpoint = f"organizations/{account_id}/analytics/user-course-activity?"

        step_control_log('Endpoint URL will be: ' + str(endpoint))        

        final_data = []

        # API URL to retrieve the Udemy data
        # url = api_base_url + "organizations/{}/analytics/user-course-activity?fromDate=2023-09-01&toDate=2023-09-05".format(account_id)
        # endpoint = "organizations/{}/analytics/user-course-activity".format(account_id)
        initial_url = api_base_url + endpoint +  "page=1&page_size=100"
        step_control_log('Udemy Initial API URL: ' + str(initial_url))

        # making first GET request to the initial url to get the count of data
        data = get_api_response(auth_token, initial_url)
        data = json.loads(data.text)
        final_data.extend(data.get("results", []))

        total_count = data.get("count", 0)
        step_control_log("Total Record count obtained from the initial url")
        step_control_log("Total record count: " + str(total_count))

        page_count = int(math.ceil(total_count/100))
        step_control_log("Total page count based on record count: " + str(page_count))

        urls_to_process = [api_base_url + endpoint +  f"page={page}&page_size=100" for page in range(2, page_count+1)]
        step_control_log("List of urls prepared based on page count.")


        # Define a lock for thread-safe access to final_data
        data_lock = threading.Lock()

        with concurrent.futures.ThreadPoolExecutor() as executor:
            # Submit tasks to fetch and process data from URLs concurrently
            futures = [executor.submit(fetch_data, next_url, auth_token) for next_url in urls_to_process]

            results = [future.result() for future in concurrent.futures.as_completed(futures)]
            
            # Collect and extend results in a thread-safe manner
            with data_lock:
                for result in results:
                    final_data.extend(result)

        
        # # initialising the next url parameter
        # next_url = True

        # final_data = []
        # #running a while loop to loop through the next urls
        # while next_url:
        #     # making GET request to the API URL
        #     data = get_api_response(auth_token, url)
        #     step_control_log("Response obtained from the API request")
        #     # getting the data from the response returned
        #     data = json.loads(data.text)

        #     # appending the data to the final dataset
        #     final_data.extend(data["results"])
        #     # getting the next url from the response returned
        #     next_url = data['next']

        #     if next_url:
        #         step_control_log("Next URL is: " + str(next_url))
        #         url = next_url


        step_control_log("Complete Dataset obtained from all the URLs")
        step_control_log("Record count of complete dataset obtained: " + str(len(final_data)))

        if not final_data:
            step_control_log("No records obtained from the API")
            return

        # creating df from the obtained data
        df = create_df(final_data)
        step_control_log("Dataframe created from entire dataset")       

        # trimming the extra whitespaces from the course title
        df = df.withColumn("course_title", trim(col("course_title")))
        step_control_log("Trimmed extra whitespaces from Course Title column")

        # Replacing the nulls in Course title with empty string
        filtered_df = df.withColumn("Course_title", when(col("Course_title").isNull(), "").otherwise(col("Course_title")))
        Course_df = filtered_df.select(col("Course_title").alias("Course_title_src")).distinct()  
        # Hardcoding the source column name with udemy
        Course_df = Course_df.withColumn("source",lit("Udemy")) 
        # calling the translated course name by calling the getTranslated function and passing the course df
        return_df = getTranslated(Course_df)

        # joining the translated df with the filtered df
        df = filtered_df.join(return_df, filtered_df.Course_title ==  return_df.Course_title_src,"left" )
        # dropping the extra column
        df=df.drop(df.Course_title_src).distinct()

        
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