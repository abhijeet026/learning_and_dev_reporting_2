# Databricks notebook source
def convert_to_pst(column):
    """Function to convert epoch time to PST timezone"""
    
    return from_utc_timestamp((column / 1000).cast("timestamp"), "PST")

# COMMAND ----------

from pyspark.sql.functions import col, from_utc_timestamp

df = (
    spark.read
    .option("multiLine", "true")
    .json("s3://tpc-aws-ted-prd-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_rawVIDEO.json")
)

# COMMAND ----------

from pyspark.sql.functions import explode_outer, col, collect_list, concat_ws, flatten, array_distinct
def format_activity_data(final_data):
    # Extract learner details
    # final_data.display()
    content_details = final_data.selectExpr("contentDetails.*", "*").withColumnRenamed("name", "contentName")
    learner_details = content_details.select(
        col("learnerDetails.entity.profileUrn").alias("profileUrn"),
        "learnerDetails.*","*")

    learner_details2 = learner_details.groupBy("profileUrn").agg(
        concat_ws(", ", array_distinct(flatten(collect_list(col("enterpriseGroups"))))).alias("enterpriseGroup"))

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
    # return_df = getTranslated(Course_df)

    # joining the translated df with the filtered df
    df = filtered_df.join(Course_df, filtered_df.contentName ==  Course_df.Course_title_src,"left" )
    # dropping the extra column
    df = df.drop(df.Course_title_src).distinct()
    df = df.withColumnRenamed("Course_Name_English", "contentNameEnglish")
    df = df.drop(df.source)

    return df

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

# DBTITLE 1,Cell 2
from datetime import datetime
from pyspark.sql.functions import date_format, lit, regexp_extract, trim, when

df = format_activity_data(df)
# step_control_log("Finished formatting activity data")

# Clear cache to free memory
spark.catalog.clearCache()

# Order by lastEngagedAt descending — limit display to avoid driver OOM
df = df.orderBy("lastEngagedAt", ascending=False)
display(df.limit(100))

session_time_stamp = datetime.utcnow()
# process_and_write_data(df, entity_name, endpoint_name, batch_name, s3_bucket, folder_location)
# archive_parquet_files(s3_client, s3_bucket, folder_location, entity_name, endpoint_name, session_time_stamp, archive_location)

# COMMAND ----------



# COMMAND ----------

df = spark.read.format("parquet").load("s3://tpc-aws-ted-prd-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReportsVideo/")
df = df.orderBy("lastEngagedAt", ascending=False)
display(df.limit(100))
display(df)

# COMMAND ----------

df = spark.sql(
    """
    SELECT 
      *, 
      from_utc_timestamp(
        (latestDataAt / 1000)::timestamp, 
        'PST'
      ) AS latestDataAt_utc
    FROM corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
    -- WHERE uniqueUserId like '%aaron.amick@takeda.com%' 
    -- and to_date(lastEngagedAt) BETWEEN DATE('2025-09-01') AND DATE('2025-09-30') 
    """
)
df.display()


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT distinct firstEngagedAt
# MAGIC FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
# MAGIC WHERE aud_load_dts = '2026-07-01 18:45:46.228664'

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video (
# MAGIC     profileUrn,
# MAGIC     contentUrn,
# MAGIC     email,
# MAGIC     name,
# MAGIC     uniqueUserId,
# MAGIC     contentProviderName,
# MAGIC     contentName,
# MAGIC     latestDataAt,
# MAGIC     contentId,
# MAGIC     firstEngagedAt,
# MAGIC     assetType,
# MAGIC     progressPercentage,
# MAGIC     numberOfAssessmentsCompleted,
# MAGIC     dateCompleted,
# MAGIC     enterpriseGroups,
# MAGIC     secondsViewed,
# MAGIC     lastEngagedAt,
# MAGIC     contentNameEnglish,
# MAGIC     aud_batch_load_wid,
# MAGIC     aud_file_nm,
# MAGIC     aud_load_dts,
# MAGIC     aud_row_status_ind,
# MAGIC     aud_src_sys_id,
# MAGIC     aud_upd_dts,
# MAGIC     contentVideo
# MAGIC )
# MAGIC SELECT
# MAGIC     profileUrn,
# MAGIC     contentUrn,
# MAGIC     email,
# MAGIC     name,
# MAGIC     uniqueUserId,
# MAGIC     contentProviderName,
# MAGIC     contentName,
# MAGIC     latestDataAt,
# MAGIC     contentId,
# MAGIC     firstEngagedAt,
# MAGIC     assetType,
# MAGIC     progressPercentage,
# MAGIC     numberOfAssessmentsCompleted,
# MAGIC     dateCompleted,
# MAGIC     enterpriseGroups,
# MAGIC     secondsViewed,
# MAGIC     lastEngagedAt,
# MAGIC     contentNameEnglish,
# MAGIC     aud_batch_load_wid,
# MAGIC     aud_file_nm,
# MAGIC     aud_load_dts,
# MAGIC     aud_row_status_ind,
# MAGIC     aud_src_sys_id,
# MAGIC     aud_upd_dts,
# MAGIC     regexp_replace(contentUrn, '\\D', '') as contentVideo
# MAGIC FROM corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
# MAGIC WHERE assetType = 'VIDEO'

# COMMAND ----------

# MAGIC %sql
# MAGIC SET spark.sql.legacy.timeParserPolicy = LEGACY;
# MAGIC
# MAGIC WITH deduped AS (
# MAGIC   SELECT
# MAGIC     *
# MAGIC   EXCEPT (firstEngagedAt, lastEngagedAt, dateCompleted)
# MAGIC   FROM (
# MAGIC     SELECT *,
# MAGIC       ROW_NUMBER() OVER (
# MAGIC         PARTITION BY uniqueUserId, contentUrn
# MAGIC         ORDER BY aud_load_dts DESC
# MAGIC       ) as rn
# MAGIC     FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
# MAGIC     WHERE progressPercentage > 70
# MAGIC   ) t
# MAGIC   WHERE rn = 1
# MAGIC ),
# MAGIC grouped AS (
# MAGIC   SELECT
# MAGIC     uniqueUserId,
# MAGIC     contentUrn,
# MAGIC     MIN(firstEngagedAt) AS firstEngagedAt,
# MAGIC     MAX(lastEngagedAt) AS lastEngagedAt,
# MAGIC     MAX(dateCompleted) AS dateCompleted
# MAGIC     
# MAGIC   FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
# MAGIC   GROUP BY uniqueUserId, contentUrn
# MAGIC ),
# MAGIC final_join as(
# MAGIC SELECT 
# MAGIC   d.*,
# MAGIC   g.firstEngagedAt,
# MAGIC   g.lastEngagedAt,
# MAGIC   g.dateCompleted
# MAGIC FROM deduped d
# MAGIC LEFT JOIN grouped g
# MAGIC   ON d.uniqueUserId = g.uniqueUserId
# MAGIC   AND d.contentUrn = g.contentUrn
# MAGIC WHERE g.dateCompleted IS NOT NULL
# MAGIC   AND d.secondsViewed != 0
# MAGIC
# MAGIC ),
# MAGIC src as (
# MAGIC select max(final.lastEngagedAt) as Last_Viewed,
# MAGIC   first(final.name) AS Full_Name,
# MAGIC   CASE
# MAGIC     WHEN lower(final.email) = '' OR lower(final.email) IS NULL 
# MAGIC     THEN lower(final.uniqueUserId)
# MAGIC     ELSE lower(final.email)
# MAGIC   END AS Email,
# MAGIC   lower(final.uniqueUserId) AS Unique_User_ID,
# MAGIC   final.enterpriseGroups AS Groups_Current_Membership,
# MAGIC   final.contentName AS Video_Name,
# MAGIC   final.contentNameEnglish AS Video_Name_English,
# MAGIC   final.contentProviderName AS Course_Source,
# MAGIC   final.contentUrn AS Content_Urn,
# MAGIC   final.contentId AS Content_ID,
# MAGIC   final.contentVideo as Video_Id,
# MAGIC   final.assetType AS Content_Type,
# MAGIC   final.secondsViewed as Seconds_Viewed, 
# MAGIC   to_timestamp(final.firstEngagedAt) as Date_of_Registration,
# MAGIC   to_timestamp(final.dateCompleted) as Completed_At,
# MAGIC   cast(final.progressPercentage AS decimal(10,2)) AS Percentage_Complete,
# MAGIC   cast(final.numberOfAssessmentsCompleted AS int) AS Number_of_Assessments_Completed,
# MAGIC   to_timestamp(final.firstEngagedAt) as Training_Date,
# MAGIC   final.aud_file_nm AS Aud_File_Nm,
# MAGIC   final.aud_upd_dts as Aud_Upd_Dts,
# MAGIC   final.aud_load_dts AS Aud_Load_Dts,
# MAGIC   final.aud_batch_load_wid AS aud_batch_load_wid,
# MAGIC   COUNT(final.contentName) AS Video_Count,
# MAGIC   CASE
# MAGIC     WHEN cast(final.progressPercentage AS decimal(10,2)) = 100 THEN SUM(final.secondsViewed)
# MAGIC     ELSE SUM(final.secondsViewed) * 100 / cast(final.progressPercentage AS decimal(10,2))
# MAGIC   END AS Course_Duration
# MAGIC
# MAGIC from final_join as final GROUP BY final.lastEngagedAt, final.name, final.email, final.uniqueUserId, final.enterpriseGroups, final.contentName, final.contentNameEnglish, final.contentProviderName, final.contentUrn, final.contentId,final.contentVideo, final.assetType, final.secondsViewed, final.firstEngagedAt, final.dateCompleted, final.progressPercentage, final.numberOfAssessmentsCompleted, final.aud_file_nm, final.aud_upd_dts, final.aud_load_dts, final.aud_batch_load_wid)
# MAGIC
# MAGIC INSERT OVERWRITE TABLE corp_us_hub.Txn_Hub_Corp_DD_Learning_LinkedInLearning_ActivityReports_Video_Stg_Glbl
# MAGIC SELECT * EXCEPT (rn) FROM (
# MAGIC   SELECT 
# MAGIC     a.Full_Name,
# MAGIC     a.Email,
# MAGIC     a.Unique_User_ID,
# MAGIC     a.Groups_Current_Membership,
# MAGIC     a.Video_Name,
# MAGIC     a.Video_Name_English,
# MAGIC     a.Course_Source,
# MAGIC     a.Course_Number,
# MAGIC     a.Content_Urn,
# MAGIC     a.Content_Name,
# MAGIC     a.Content_Name_English,
# MAGIC     a.Content_Id,
# MAGIC     a.Video_Id,
# MAGIC     a.Content_Type,
# MAGIC     a.Date_of_Registration,
# MAGIC     a.Last_Viewed,
# MAGIC     trunc(a.Last_Viewed, 'MM') as Last_Viewed_Month,
# MAGIC     a.Completed_At,
# MAGIC     trunc(a.Completed_At, 'MM') as Completed_At_Month,
# MAGIC     a.Percentage_Complete,
# MAGIC     a.Number_of_Assessments_Completed,
# MAGIC     a.Seconds_Viewed,
# MAGIC     a.Training_Date,
# MAGIC     a.Status,
# MAGIC     a.Data_And_Digital_Topic,
# MAGIC     a.Data_And_Digital_Flag,
# MAGIC     a.calendar_quarter,
# MAGIC     a.Fiscal_Year,
# MAGIC     a.Fiscal_Quarter,
# MAGIC     a.Fiscal_Quarter_StartDate,
# MAGIC     a.Calendar_Year,
# MAGIC     a.Calendar_Month,
# MAGIC     a.empl_id,
# MAGIC     a.on_leave,
# MAGIC     a.worker,
# MAGIC     a.actv_trm,
# MAGIC     a.sprvsry_org,
# MAGIC     a.job_titl,
# MAGIC     a.bsnss_titl,
# MAGIC     a.job_profl,
# MAGIC     a.job_fmly,
# MAGIC     a.wrker_typ,
# MAGIC     a.nbr_of_drct_rprt,
# MAGIC     a.orig_hrd_dt,
# MAGIC     a.cntns_srvc_dt,
# MAGIC     a.len_of_srvc_in_yr_frm_cntns_srvc_dt,
# MAGIC     a.term_dt,
# MAGIC     a.eml_prmry_wrk,
# MAGIC     a.locon,
# MAGIC     a.locon_typ,
# MAGIC     a.cntry_reg,
# MAGIC     a.cntry,
# MAGIC     a.tet,
# MAGIC     a.tet_1,
# MAGIC     a.tet_2,
# MAGIC     a.tet_3,
# MAGIC     a.tet_4,
# MAGIC     a.tet_5,
# MAGIC     a.tet_3_mngr,
# MAGIC     a.tet_3_mngr_email,
# MAGIC     a.tet_4_mngr,
# MAGIC     a.tet_4_mngr_email,
# MAGIC     a.tet_5_mngr,
# MAGIC     a.tet_5_mngr_email,
# MAGIC     a.Name,
# MAGIC     a.Inactive,
# MAGIC     a.Manager,
# MAGIC     a.aud_load_dts as Aud_Ld_Dts,
# MAGIC     'Tidal_SVC' Aud_Ld_Usr_Id,
# MAGIC     'manual' as Aud_Ld_Btch_Id,
# MAGIC     'manual' as Aud_Ld_Job_Id,
# MAGIC     a.Aud_File_Nm,
# MAGIC     'LinkedInLearningVideo' as Aud_Src_Sys_Id,
# MAGIC     a.aud_upd_dts as Aud_Upd_Dts,
# MAGIC     a.aud_load_dts as Aud_Crt_Dts,
# MAGIC     a.aud_load_dts as Aud_Eff_Dts,
# MAGIC     TO_DATE('12/31/9999','MM/dd/yyyy') as Aud_End_Dts,
# MAGIC     'Y' as Aud_Cur_Ind,
# MAGIC     Row_Number() Over (partition by (MD5(NVL(a.Email,9999999)||NVL(a.Video_Name,9999999)||NVL(a.Content_ID,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy')))) order by (Select 1)) rn,
# MAGIC     a.Video_Count
# MAGIC   FROM (
# MAGIC     SELECT src.Full_Name,
# MAGIC       src.Email,
# MAGIC       src.Unique_User_ID,
# MAGIC       src.Groups_Current_Membership,
# MAGIC       src.Video_Name,
# MAGIC       src.Video_Name_English,
# MAGIC       acts.contentName as Content_Name,
# MAGIC       acts.contentNameEnglish as Content_Name_English,
# MAGIC       src.Course_Source,
# MAGIC       src.Content_Urn,
# MAGIC       src.Content_ID,
# MAGIC       src.Video_Id,
# MAGIC       src.Content_Type,
# MAGIC       src.Date_of_Registration,
# MAGIC       src.Last_Viewed,
# MAGIC       src.Completed_At,
# MAGIC       src.Percentage_Complete,
# MAGIC       src.Number_of_Assessments_Completed,
# MAGIC       src.Seconds_Viewed,
# MAGIC       src.Training_Date,
# MAGIC       src.Aud_File_Nm,
# MAGIC       'LIL' as Course_Number,
# MAGIC       'Registered' as Status,
# MAGIC       CASE 
# MAGIC         WHEN upper(trim(src.Video_Name_English)) LIKE '%BRIEF%' 
# MAGIC         THEN 'false' 
# MAGIC         ELSE 'true' 
# MAGIC       END as Data_And_Digital_Topic,
# MAGIC       CASE
# MAGIC         WHEN EXISTS (
# MAGIC           SELECT 1
# MAGIC           FROM corp_us_hub.Txn_Hub_Corp_DD_Learning_Keywords_Glbl kw
# MAGIC           WHERE upper(trim(src.Video_Name_English)) LIKE '%' || kw.Keywords_Included  || '%'
# MAGIC         ) THEN 'true'
# MAGIC         ELSE 'false'
# MAGIC       END AS Data_And_Digital_Flag,
# MAGIC       d.quarter as calendar_quarter,
# MAGIC       d.fiscalyear as Fiscal_Year,
# MAGIC       d.Fiscalquarter as Fiscal_Quarter,
# MAGIC       null as Fiscal_Quarter_StartDate,
# MAGIC       d.year as Calendar_Year,
# MAGIC       d.month as Calendar_Month,
# MAGIC       wd.empl_id as empl_id,
# MAGIC       wd.on_leave as on_leave,
# MAGIC       wd.worker as worker,
# MAGIC       wd.actv_trm as actv_trm,
# MAGIC       wd.sprvsry_org as sprvsry_org,
# MAGIC       wd.job_titl as job_titl,
# MAGIC       wd.bsnss_titl as bsnss_titl,
# MAGIC       wd.job_profl as job_profl,
# MAGIC       wd.job_fmly as job_fmly,
# MAGIC       wd.wrker_typ as wrker_typ,
# MAGIC       wd.nbr_of_drct_rprt as nbr_of_drct_rprt,
# MAGIC       wd.orig_hrd_dt as orig_hrd_dt,
# MAGIC       wd.cntns_srvc_dt as cntns_srvc_dt,
# MAGIC       wd.len_of_srvc_in_yr_frm_cntns_srvc_dt as len_of_srvc_in_yr_frm_cntns_srvc_dt,
# MAGIC       wd.term_dt as term_dt,
# MAGIC       wd.eml_prmry_wrk as eml_prmry_wrk,
# MAGIC       wd.locon as locon,
# MAGIC       wd.locon_typ as locon_typ,
# MAGIC       wd.cntry_reg as cntry_reg,
# MAGIC       wd.cntry as cntry,
# MAGIC       wd.tet as tet,
# MAGIC       wd.tet_1 as tet_1,
# MAGIC       wd.tet_2 as tet_2,
# MAGIC       wd.tet_3 as tet_3,
# MAGIC       wd.tet_4 as tet_4,
# MAGIC       wd.tet_5 as tet_5,
# MAGIC       wd.tet_3_mngr as tet_3_mngr,
# MAGIC       wd.tet_3_mngr_email,
# MAGIC       wd.tet_4_mngr,
# MAGIC       wd.tet_4_mngr_email,
# MAGIC       wd.tet_5_mngr,
# MAGIC       wd.tet_5_mngr_email,
# MAGIC       w.Name as Name,
# MAGIC       w.Inactive as Inactive,
# MAGIC       w.Manager as Manager,
# MAGIC       src.Aud_Upd_Dts,
# MAGIC       src.Aud_Load_Dts,
# MAGIC       src.Video_Count,
# MAGIC       src.Course_Duration
# MAGIC     FROM src
# MAGIC     LEFT JOIN (SELECT DISTINCT contentName, contentNameEnglish, contentId FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports) acts ON src.Content_ID = acts.contentId
# MAGIC     LEFT JOIN corp_us_mart.Ref_mrt_Corp_Phil_Date_Glbl d ON to_date(src.Date_of_Registration) = d.date
# MAGIC     LEFT JOIN (
# MAGIC       SELECT DISTINCT empl_id, on_leave, worker, actv_trm, sprvsry_org, job_titl, bsnss_titl, job_profl, job_fmly, wrker_typ, nbr_of_drct_rprt, orig_hrd_dt, cntns_srvc_dt, len_of_srvc_in_yr_frm_cntns_srvc_dt, term_dt, eml_prmry_wrk, locon, locon_typ, cntry_reg, cntry, tet, tet_1, tet_2, tet_3, tet_4, tet_5, tet_3_mngr, tet_3_mngr_email, tet_4_mngr, tet_4_mngr_email, tet_5_mngr, tet_5_mngr_email, sprvsry_org_id 
# MAGIC       FROM (
# MAGIC         SELECT DISTINCT empl_id, on_leave, worker, actv_trm, sprvsry_org, job_titl, bsnss_titl, job_profl, job_fmly, wrker_typ, nbr_of_drct_rprt, orig_hrd_dt, cntns_srvc_dt, len_of_srvc_in_yr_frm_cntns_srvc_dt, term_dt, eml_prmry_wrk, locon, locon_typ, cntry_reg, cntry, tet, tet_1, tet_2, tet_3, tet_4, tet_5, tet_3_mngr, tet_3_mngr_email, tet_4_mngr, tet_4_mngr_email, tet_5_mngr, tet_5_mngr_email, sprvsry_org_id, row_number() over (partition by lower(trim(eml_prmry_wrk)) order by aud_load_dts desc) rnk
# MAGIC         FROM corp_us_hub.ref_worker_data_edb_glbl
# MAGIC       ) WHERE rnk = 1 AND lower(trim(eml_prmry_wrk)) <> '' AND lower(trim(eml_prmry_wrk)) IS NOT NULL
# MAGIC     ) wd ON lower(trim(src.Email)) = lower(trim(wd.eml_prmry_wrk))
# MAGIC     LEFT JOIN corp_us_mart.Ref_worker_sprvsry_org_data_edb_glbl w ON trim(w.sprvsry_org_id) = trim(wd.sprvsry_org_id)
# MAGIC   ) a
# MAGIC ) WHERE rn = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH deduped AS (
# MAGIC   SELECT
# MAGIC     *
# MAGIC   EXCEPT (firstEngagedAt, lastEngagedAt, dateCompleted)
# MAGIC   FROM (
# MAGIC     SELECT *,
# MAGIC       ROW_NUMBER() OVER (
# MAGIC         PARTITION BY uniqueUserId, contentUrn
# MAGIC         ORDER BY aud_load_dts DESC
# MAGIC       ) as rn
# MAGIC     FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
# MAGIC     WHERE progressPercentage > 70
# MAGIC   ) t
# MAGIC   WHERE rn = 1
# MAGIC )
# MAGIC select * from deduped

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH grouped AS (
# MAGIC   SELECT
# MAGIC     uniqueUserId,
# MAGIC     contentUrn,
# MAGIC     -- MIN(dateCompletedAt) AS dateCompletedAt,
# MAGIC     MAX(lastEngagedAt) AS lastEngagedAt,
# MAGIC     MAX(dateCompleted) AS dateCompleted
# MAGIC   FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
# MAGIC   GROUP BY uniqueUserId, contentUrn
# MAGIC )
# MAGIC SELECT
# MAGIC   year(to_date(dateCompleted)) AS dateCompletedAt_year,
# MAGIC   month(to_date(dateCompleted)) AS dateCompletedAt_month,
# MAGIC   COUNT(DISTINCT uniqueUserId) AS uniqueUserId_count,
# MAGIC   COUNT(DISTINCT contentUrn) AS contentUrn_count,
# MAGIC   SUM(secondsViewed)/3600 AS HoursViewed_count
# MAGIC FROM corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Video
# MAGIC GROUP BY year(to_date(dateCompleted)), month(to_date(dateCompleted))

# COMMAND ----------

# MAGIC %sql
# MAGIC describe extended corp_us_hub.Txn_Hub_Corp_DD_Learning_LinkedInLearning_ActivityReports_Video_Glbl

# COMMAND ----------

df = spark.read.format("delta").load("s3://tpc-aws-ted-prd-edpp-hub-corp-us-east-1/corp_us_hub/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReportsVideo/Txn_Hub_Corp_DD_Learning_LinkedInLearning_ActivityReports_Video_Stg_Glbl")

selected_df = df.selectExpr(
    "Full_Name",
    "Email",
    "Unique_User_ID",
    "Video_Name",
    "Video_Name_English",
    "Course_Source",
    "Content_ID",
    "Content_Type",
    "Date_of_Registration",
    "Last_Viewed",
    "Completed_At",
    "Percentage_Complete",
    "Number_of_Assessments_Completed",
    "Seconds_Viewed",
    "Training_Date",
    "Status",
    "empl_id",
    "tet",
    "Last_Viewed_Month",
    "Completed_At_Month",
    "Video_Count"
)

selected_df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").save("s3://tpc-aws-ted-prd-edpp-hub-corp-us-east-1/corp_us_hub/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReportsVideo/Txn_Hub_Corp_DD_Learning_LinkedInLearning_ActivityReports_Video_Glbl")

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE TABLE corp_us_hub.Txn_Hub_Corp_DD_Learning_LinkedInLearning_ActivityReports_Video_Glbl
# MAGIC SELECT
# MAGIC     Full_Name,
# MAGIC     Email,
# MAGIC     Unique_User_ID,
# MAGIC     Video_Name,
# MAGIC     Video_Name_English,
# MAGIC     Course_Source,
# MAGIC     Content_ID,
# MAGIC     Content_Type,
# MAGIC     Date_of_Registration,
# MAGIC     Last_Viewed,
# MAGIC     Completed_At,
# MAGIC     Percentage_Complete,
# MAGIC     Number_of_Assessments_Completed,
# MAGIC     Seconds_Viewed,
# MAGIC     Training_Date,
# MAGIC     Status,
# MAGIC     empl_id,
# MAGIC     tet,
# MAGIC     Last_Viewed_Month,
# MAGIC     Completed_At_Month,
# MAGIC     Video_Count
# MAGIC FROM corp_us_hub.Txn_Hub_Corp_DD_Learning_LinkedInLearning_ActivityReports_Video_Glbl

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from corp_us_hub.Txn_Hub_Corp_DD_Learning_LinkedInLearning_ActivityReports_Video_Glbl 