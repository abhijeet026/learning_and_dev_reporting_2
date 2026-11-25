# Databricks notebook source
# pip install deep_translator #init.sh

# COMMAND ----------

# pip install langdetect

# COMMAND ----------

#Maintains The Each Step Of The Main Pipeline Execution Used For Logging (Optional)
import json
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

  '''
  
  #User's Code - Users Can Have Their Code Written In This Block Or Have A Function Call Here
  
      (1) Users Can Read Notebook Parameters (Optional)
            var1 = dbutils.widgets.get("")
            var2 = dbutils.widgets.get("")

      (2) Users Can Have Multiple Step Control Log Statements In Their Code For Logging The Code Line Execution In The CDP Metadata Table (Optional)
            step_control_log("Welcome To The Notebook Template To Use CDP Framework")

      (3) Update The Default Dictionary With The User's Values
            return_dict["source_layer"]='xyz'
            return_dict["target_layer"]='xyz'
            return_dict["source_object_location"]='xyz'
            return_dict["source_object_name"]='xyz'
            return_dict["target_object_location"]='xyz'
            return_dict["target_object_name"]='xyz'
            return_dict["source_count"]=10
            return_dict["target_count"]=10
  
  '''

# COMMAND ----------

#Try/except block is used for handling exceptions in the user's code
try:

    from pyspark.sql import SparkSession
    from pyspark.sql.functions import current_timestamp
    # from deep_translator import GoogleTranslator
    from pyspark.sql.functions import col, udf, regexp_replace, when
    from pyspark.sql.types import StringType
    from pyspark.sql.functions import lit
    # from langdetect import detect
    import boto3
    from datetime import datetime
    from time import sleep
    import time
    import requests
    import json

    step_control_log("Importing all required modules done")

    s3_Bucket = dbutils.widgets.get('s3_Bucket')
    s3_FolderPath = dbutils.widgets.get('s3_FolderPath')
    Parquet_FolderPath = dbutils.widgets.get('Parquet_FolderPath')
    Batch_Name = dbutils.widgets.get('Batch_Name')
    App_Id = dbutils.widgets.get('App_Id')
    secrets_arn = dbutils.widgets.get('secrets_arn')
    secrets_arn  = secrets_arn.replace("'", "")

    step_control_log("Reading required parameters from wrapper done")
    
    print("Parameter s3_Bucket: ",s3_Bucket)
    print("Parameter s3_FolderPath: ",s3_FolderPath)
    print("Parameter Parquet_FolderPath: ",Parquet_FolderPath)
    print("Parameter Batch_Name: ",Batch_Name)
    print("Parameter App_Id: ",App_Id)
    print("Parameter secrets_arn: ",secrets_arn)

    # Create an instance of the translator
    # translator = GoogleTranslator(source='auto', target='en')
    # step_control_log("Created an object of GoogleTranslator to translate the language")
    
    #Define a function to translate the language
    # def translate_text(text):
    #     if text == '':
    #         return text
    #     else:
    #         translation = translator.translate(text)
    #         return translation  



    # """secret manager code to get values using secert arn"""
    try:
        session = boto3.session.Session()
        client = session.client(service_name='secretsmanager',region_name='us-east-1')
        get_secret_value_response = client.get_secret_value(SecretId=secrets_arn)
        secval=json.loads(get_secret_value_response['SecretString'])

        base_url = secval['base_url']
        subscription_key = secval['subscription_key']
        subscription_region = secval['subscription_region']
        
        step_control_log("Secrets obtained from secret manager")

    except Exception as e:
        step_control_log("Error while reading the values from secret manager:" + str(e))
        raise e 

    def translate_text(text):
        try:
            if text == '':
                return text
            else:
                headers = {
                'Content-Type': 'application/json; charset=UTF-8',
                'Ocp-Apim-Subscription-Region': subscription_region,
                'Ocp-Apim-Subscription-Key': subscription_key
                }

                url = base_url

                params = {'api-version':'3.0', 'to':'en'}

                data = [{'Text':text}]
                res = requests.post(url, params=params, data=json.dumps(data), headers=headers)
                if res.status_code == 200:
                    data = json.loads(res.text)
                    if data:
                        translated_txt = data[0]['translations'][0]['text']
                        return translated_txt
                    
                    step_control_log('Error in translating the Course name:'+ str(text))
                    raise ValueError('Error in translating the Course name:'+ str(text)) 

                step_control_log('Error in translating the Course name:'+ str(text))
                raise ValueError('Error in translating the Course name:'+ str(text)) 
        
        except Exception as e:
            step_control_log(str(e))
            raise e
    
    # Register the translation UDF
    translated_udf = udf(translate_text, StringType())

    session_time_stamp = current_timestamp() #datetime.now().strftime("%d/%m/%Y %H:%M")
    time.sleep(1)

    def getTranslated(Course_df):
        CourseName_NLP = spark.sql("SELECT distinct Course_name,Course_Name_English FROM corp_us_hub.Ref_Hub_Corp_DD_Learning_CourseName_NLP_Glbl")
        Course_df = Course_df.join(CourseName_NLP, Course_df.Course_name_src ==  CourseName_NLP.Course_name,"left")
        Course_df = Course_df.drop(Course_df.Course_name)
        Course_df_Null = Course_df.filter(col("Course_Name_English").isNull())
        Course_df_NotNull = Course_df.filter(col("Course_Name_English").isNotNull())
        Course_df_Null = Course_df_Null.drop(Course_df_Null.Course_Name_English).withColumn("Course_Name_Src", regexp_replace(col("Course_Name_Src"), "\\.", "@qwerty@"))
        Course_df_Null = Course_df_Null.repartition(5)
        Course_df_Null = Course_df_Null.withColumn("Course_Name_English", translated_udf(col("Course_name_src")))
        Course_df_Null = Course_df_Null.repartition(1).withColumn("Course_Name_English", regexp_replace(col("Course_Name_English"), "@qwerty@", ".")).withColumn("Course_Name_English", regexp_replace(col("Course_Name_English"), " @ qwerty @", ".")).withColumn("Course_name_src", regexp_replace(col("Course_name_src"), "@qwerty@", "."))

        if not Course_df_Null.rdd.isEmpty():
            new_df = Course_df_Null.replace('nan', 'null')
            new_df = new_df.withColumnRenamed("Course_name_src","Course_name").distinct()
            new_df.write.format("delta").mode("append").option("mergeSchema","true").saveAsTable("corp_us_hub.Ref_Hub_Corp_DD_Learning_CourseName_NLP_Glbl")
            step_control_log(str(datetime.utcnow()) + ' - Writing Translated data done')

        Course_df = Course_df_Null.unionAll(Course_df_NotNull)
        Course_df = Course_df.replace('nan', 'null').distinct()
        # Course_df = Course_df.withColumnRenamed("Course_name_src","Course_name").distinct()
        # Course_df.write.format("delta").mode("append").option("mergeSchema","true").saveAsTable("corp_us_hub.Ref_Hub_Corp_DD_Learning_CourseName_NLP_Glbl")
        # step_control_log(str(datetime.utcnow()) + ' - Writing Translated data done')
        # Course_df = Course_df.withColumnRenamed("Course_name","Course_name_src").distinct()
        return Course_df

    def Udemy():
        
        step_control_log(str(datetime.utcnow()) + ' - Processing started for Udemy')
        print(str(datetime.utcnow()) + ' - Processing started for Udemy')
        
        s3_client =boto3.client("s3")
        response = s3_client.list_objects_v2(Bucket=s3_Bucket, Prefix=s3_FolderPath)
        step_control_log(str(datetime.utcnow()) + ' - Response created')

        # Get the file names
        file_list = [obj["Key"] for obj in response["Contents"]]
        
        csv_file=''
        for file_name in file_list:
            if "Udemy_Internal" in file_name:
                csv_file = file_name
        file_path = csv_file
        step_control_log(str(datetime.utcnow()) + " - File Path: "+ file_path)
        print(str(datetime.utcnow()) + " - File Path: "+ file_path)
        if file_path == '':
            step_control_log(str(datetime.utcnow()) + ' - Source file not present')
            raise Exception("Source file not present")

        load_path = f"s3://{s3_Bucket}/{file_path}"
        print(str(datetime.utcnow()) + " - File to be processed: "+ load_path)
        step_control_log(str(datetime.utcnow()) + " - File to be processed: "+ load_path)
        
        df =  spark.read.option("header", "true") \
             .option("delimiter", ",") \
             .option("quote", "\"") \
             .option("escape", "\"") \
             .option("multiline", "true") \
             .csv(load_path)
        
        print(str(datetime.utcnow()) + " - Reading csv file from s3 done")        
        step_control_log(str(datetime.utcnow()) + " - Reading csv file from s3 done")
        df = df.withColumn("Course Name", when(col("Course Name").isNull(), "").otherwise(col("Course Name")))
        Course_df = df.select(col("Course Name").alias("Course_name_src")).distinct()  
        Course_df = Course_df.withColumn("source",lit("Udemy")) 
        return_df = getTranslated(Course_df)
        df = df.withColumnRenamed("Course Name","Course_Name")
        df = df.join(return_df, df.Course_Name ==  return_df.Course_name_src,"left" )
        translated_df=df.drop(df.Course_name_src).distinct()

        step_control_log(str(datetime.utcnow()) + " - Translation of Content Name done")
        
        translated_df = translated_df.withColumnRenamed("Manager Email","Manager_Email")
        translated_df = translated_df.withColumnRenamed("Region(s)","Region")
        translated_df = translated_df.withColumnRenamed("Date of Registration or Sign-up","Date_of_Registration_or_Sign_up")
        translated_df = translated_df.withColumnRenamed("Course Source","Course_Source")
        translated_df = translated_df.withColumnRenamed("Course Name","Course_Name")
        translated_df = translated_df.withColumnRenamed("Date of Course","Date_of_Course")
        translated_df = translated_df.withColumnRenamed("Duration (Hrs)","Duration_Hrs")
        translated_df = translated_df.withColumnRenamed("percentComplete","percent_Complete")
        print(str(datetime.utcnow()) + " - Column renaming done")
        
        aud_batch_load_wid = spark.sql("select Batch_Run_Id||'-12345' Batch_Run_Id from eds_us_lake_cdp.cdp_batch_log  where Batch_Status = 'IN PROGRESS' and Batch_Id in (select  batch_id from eds_us_lake_cdp.batch_metadata where batch_name = 'CDP-CORP-DATA-DIGITAL-LEARNING-UDEMY' and app_id = 'CORP-DATA-DIGITAL')").first()[0]
        print(str(datetime.utcnow()) + " - Load Batch ID :" + aud_batch_load_wid)
        step_control_log(str(datetime.utcnow()) + " - Load Batch ID :" + aud_batch_load_wid)
        
        
        file_name_to_read = file_path.split('/')[-1]
        print(str(datetime.utcnow()) + " - File processed :" + file_name_to_read)
        step_control_log(str(datetime.utcnow()) + " - File processed :" + file_name_to_read)
        
        translated_df = translated_df.withColumn("aud_batch_load_wid",lit(aud_batch_load_wid))
        translated_df = translated_df.withColumn("aud_file_nm",lit(file_name_to_read))
        translated_df = translated_df.withColumn("aud_load_dts",lit(session_time_stamp))
        translated_df = translated_df.withColumn("aud_row_status_ind",lit(0))
        translated_df = translated_df.withColumn("aud_src_sys_id",lit(App_Id))
        translated_df = translated_df.withColumn("aud_upd_dts",lit(session_time_stamp))
        translated_df = translated_df.select([col(c).cast(StringType()).alias(c) for c in translated_df.columns])
        print(str(datetime.utcnow()) + " - Audit columns done")
        step_control_log(str(datetime.utcnow()) + " - Audit columns done")

        step_control_log(str(datetime.utcnow()) + " - Writing to Parquet started")
        file_name = 'Udemy.parquet'
        final_path = 's3://'+s3_Bucket+'/'+Parquet_FolderPath
        translated_df.repartition(1).write.parquet(final_path,mode='overwrite')
        print(str(datetime.utcnow()) + " - Parquet File Created")
        step_control_log(str(datetime.utcnow()) + " - Parquet File Created")

        # Create a Boto3 S3 client
        s3_client = boto3.client("s3")
        # List objects in the S3 folder
        response = s3_client.list_objects_v2(Bucket=s3_Bucket, Prefix=Parquet_FolderPath)
        
        new_key = Parquet_FolderPath + '/Udemy.parquet'
        s3_client.delete_object(Bucket=s3_Bucket, Key=new_key) 
        # Get the file names
        file_list = [obj["Key"] for obj in response["Contents"]]
 
        # Filter Parquet files
        parquet_files = [file_name for file_name in file_list if file_name.endswith(".parquet")]
        Non_parquet_files = [file_name for file_name in file_list if not file_name.endswith(".parquet")]
        print(parquet_files)

        # Rename Parquet files
        for file_name in parquet_files:    
            s3_client.copy_object(Bucket=s3_Bucket, CopySource={"Bucket": s3_Bucket, "Key": file_name}, Key=new_key)
            s3_client.delete_object(Bucket=s3_Bucket, Key=file_name)  
        
        for file_name in Non_parquet_files:    
            s3_client.delete_object(Bucket=s3_Bucket, Key=file_name)  
        print(str(datetime.utcnow()) + " - Parquet File renamed")
        step_control_log(str(datetime.utcnow()) + " - Parquet File renamed")

        # Delete CSV files
        s3_client.delete_object(Bucket=s3_Bucket, Key=file_path)
        print(str(datetime.utcnow()) + " - CSV File Deleted")
        step_control_log(str(datetime.utcnow()) + " - CSV File Deleted")

        #step_control_log(str(datetime.utcnow()) +" - Writing to Parquet Completed")
        spark.sql("refresh table corp_us_raw.Corp_DD_Learning_Udemy")
        print("process completed successfully")
        step_control_log(str(datetime.utcnow()) + " - process completed successfully")
    
    def LinkedInLearning():
        
        step_control_log(str(datetime.utcnow()) + ' - Processing started for LinkedInLearning')
        print(str(datetime.utcnow()) + ' - Processing started for LinkedInLearning')
        
        s3_client =boto3.client("s3")
        response = s3_client.list_objects_v2(Bucket=s3_Bucket, Prefix=s3_FolderPath)
        step_control_log(str(datetime.utcnow()) + ' - Response created')

        # Get the file names
        file_list = [obj["Key"] for obj in response["Contents"]]
        
        csv_file=''
        for file_name in file_list:
            if "LinkedInLearning_DataExport" in file_name:
                csv_file = file_name
        file_path = csv_file
        step_control_log(str(datetime.utcnow()) + " - File Path: "+ file_path)
        print(str(datetime.utcnow()) + " - File Path: "+ file_path)
        if file_path == '':
            step_control_log(str(datetime.utcnow()) + ' - Source file not present')
            raise Exception("Source file not present")

        load_path = f"s3://{s3_Bucket}/{file_path}"
        print(str(datetime.utcnow()) + " - File to be processed: "+ load_path)
        step_control_log(str(datetime.utcnow()) + " - File to be processed: "+ load_path)
        
        df =  spark.read.option("header", "true") \
             .option("delimiter", ",") \
             .option("quote", "\"") \
             .option("escape", "\"") \
             .option("multiline", "true") \
             .csv(load_path)
        print(str(datetime.utcnow()) + " - Reading csv file from s3 done")        
        step_control_log(str(datetime.utcnow()) + " - Reading csv file from s3 done")
        df = df.withColumn("Content Name", when(col("Content Name").isNull(), "").otherwise(col("Content Name")))
        Course_df = df.select(col("Content Name").alias("Course_name_src")).distinct()  
        Course_df = Course_df.withColumn("source",lit("LinkedinLearning")) 
        return_df = getTranslated(Course_df)
        df = df.withColumnRenamed("Content Name","Content_Name")
        df = df.join(return_df, df.Content_Name ==  return_df.Course_name_src,"left" )
        translated_df=df.drop(df.Course_name_src).distinct()
        
        step_control_log(str(datetime.utcnow()) + " - Translation of Content Name done")
        
        translated_df = translated_df.withColumnRenamed("Unique User ID","Unique_User_ID")
        translated_df = translated_df.withColumnRenamed("Course_Name_English","Content_Name_English")
        translated_df = translated_df.withColumnRenamed("Content Name","Content_Name")
        translated_df = translated_df.withColumnRenamed("Content Provider","Content_Provider")
        translated_df = translated_df.withColumnRenamed("Content Type","Content_Type")
        translated_df = translated_df.withColumnRenamed("Content ID","Content_ID")
        translated_df = translated_df.withColumnRenamed("Hours Viewed (LinkedIn Learning and Organization Content Only)","Hours_Viewed_LinkedIn_Learning_and_Organization_Content_Only")
        translated_df = translated_df.withColumnRenamed("Percent Completed","Percent_Completed")
        translated_df = translated_df.withColumnRenamed("Started (PST/PDT)","Started_PST_PDT")
        translated_df = translated_df.withColumnRenamed("Last Viewed During Time Range (PST/PDT)","Last_Viewed_During_Time_Range_PST_PDT")
        translated_df = translated_df.withColumnRenamed("Completed At (PST/PDT)","Completed_At_PST_PDT")
        translated_df = translated_df.withColumnRenamed("Total Assessments","Total_Assessments")
        translated_df = translated_df.withColumnRenamed("Number of Assessments Completed","Number_of_Assessments_Completed")
        translated_df = translated_df.withColumnRenamed("Course Name (LinkedIn Videos Only)","Course_Name_LinkedIn_Videos_Only")
        translated_df = translated_df.withColumnRenamed("Course ID (LinkedIn Videos Only)","Course_ID_LinkedIn_Videos_Only")
        translated_df = translated_df.withColumnRenamed("Groups (At Time Of Engagement)","Groups_At_Time_Of_Engagement")
        translated_df = translated_df.withColumnRenamed("Groups (Current Membership)","Groups_Current_membership")
        print(str(datetime.utcnow()) + " - Column renaming done")
        
        aud_batch_load_wid = spark.sql("select Batch_Run_Id||'-12345' Batch_Run_Id from eds_us_lake_cdp.cdp_batch_log  where Batch_Status = 'IN PROGRESS' and Batch_Id in (select  batch_id from eds_us_lake_cdp.batch_metadata where batch_name = 'CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING' and app_id = 'CORP-DATA-DIGITAL')").first()[0]
        print(str(datetime.utcnow()) + " - Load Batch ID :" + aud_batch_load_wid)
        step_control_log(str(datetime.utcnow()) + " - Load Batch ID :" + aud_batch_load_wid)
        
        
        file_name_to_read = file_path.split('/')[-1]
        print(str(datetime.utcnow()) + " - File processed :" + file_name_to_read)
        step_control_log(str(datetime.utcnow()) + " - File processed :" + file_name_to_read)
        
        translated_df = translated_df.withColumn("aud_batch_load_wid",lit(aud_batch_load_wid))
        translated_df = translated_df.withColumn("aud_file_nm",lit(file_name_to_read))
        translated_df = translated_df.withColumn("aud_load_dts",lit(session_time_stamp))
        translated_df = translated_df.withColumn("aud_row_status_ind",lit(0))
        translated_df = translated_df.withColumn("aud_src_sys_id",lit(App_Id))
        translated_df = translated_df.withColumn("aud_upd_dts",lit(session_time_stamp))
        translated_df = translated_df.select([col(c).cast(StringType()).alias(c) for c in translated_df.columns])
        print(str(datetime.utcnow()) + " - Audit columns done")
        step_control_log(str(datetime.utcnow()) + " - Audit columns done")

        print("final column name")
        print(translated_df.columns)

        step_control_log(str(datetime.utcnow()) + " - Writing to Parquet started")
        file_name = 'LinkedInLearning.parquet'
        final_path = 's3://'+s3_Bucket+'/'+Parquet_FolderPath
        translated_df.repartition(1).write.parquet(final_path,mode='overwrite')
        print(str(datetime.utcnow()) + " - Parquet File Created")
        step_control_log(str(datetime.utcnow()) + " - Parquet File Created")

        # Create a Boto3 S3 client
        s3_client = boto3.client("s3")
        # List objects in the S3 folder
        response = s3_client.list_objects_v2(Bucket=s3_Bucket, Prefix=Parquet_FolderPath)
        
        # Get the file names
        file_list = [obj["Key"] for obj in response["Contents"]]
        new_key = Parquet_FolderPath + '/LinkedinLearning.parquet'
        s3_client.delete_object(Bucket=s3_Bucket, Key=new_key)  

        # Filter Parquet files
        parquet_files = [file_name for file_name in file_list if file_name.endswith(".parquet")]
        Non_parquet_files = [file_name for file_name in file_list if not file_name.endswith(".parquet")]
        print(parquet_files)

        # Rename Parquet files
        for file_name in parquet_files:    
            s3_client.copy_object(Bucket=s3_Bucket, CopySource={"Bucket": s3_Bucket, "Key": file_name}, Key=new_key)
            s3_client.delete_object(Bucket=s3_Bucket, Key=file_name)  
        
        for file_name in Non_parquet_files:    
            s3_client.delete_object(Bucket=s3_Bucket, Key=file_name)  
        print(str(datetime.utcnow()) + " - Parquet File renamed")
        step_control_log(str(datetime.utcnow()) + " - Parquet File renamed")

        # Delete CSV files
        s3_client.delete_object(Bucket=s3_Bucket, Key=file_path)
        print(str(datetime.utcnow()) + " - CSV File Deleted")
        step_control_log(str(datetime.utcnow()) + " - CSV File Deleted")

        #step_control_log(str(datetime.utcnow()) +" - Writing to Parquet Completed")
        spark.sql("refresh table corp_us_raw.Corp_DD_Learning_LinkedInLearning")
        print("process completed successfully")
        step_control_log(str(datetime.utcnow()) + " - process completed successfully")
            
    if 'Udemy' in s3_FolderPath.split('/'):
        step_control_log("Udemy function called")
        print("udemy called")
        Udemy()
    else:
        step_control_log("LinkedInLearning function called")
        print("LinkedInLearning called")
        LinkedInLearning()
  
except Exception as e:
    #Any Error In The User's Code Will Execute This Block And Updating The Default error_msg Value In The Dictionary
    print("Exception came, the error is :"+str(e))
    return_dict.update({"error_msg":str(e)})

finally:
    #The Notebook Exit Command Will Exit Once The User's Code Is Executed And It Returns The User-Updated Dictionary In String Format
    return_dict.update({"message":message})
    dbutils.notebook.exit(json.dumps(return_dict))
    print("finally executed")