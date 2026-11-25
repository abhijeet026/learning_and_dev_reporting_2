# Databricks notebook source
# MAGIC %md
# MAGIC ## Cvent - Corp Philosophy report

# COMMAND ----------

### pluralsight, quick help, udemy tienen que tener 1 en digital flag, formato de fecha y nombres raros

# COMMAND ----------

# MAGIC %md
# MAGIC Final report needs these variables:
# MAGIC - Email 
# MAGIC - Employee_ID
# MAGIC - Session_Name
# MAGIC - Source_System
# MAGIC - Start_Date
# MAGIC - End_Date
# MAGIC - Percentage_Complete
# MAGIC - TET
# MAGIC - TET_1
# MAGIC - TET_2
# MAGIC - wrker_type
# MAGIC - Active_At_End_Rep_Period
# MAGIC - Data_and_Digital_Flag

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC #### Read In Workday Data Variables

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

#bring in relevant WDAY variables:
emails = [
    "rohini.acharya@takeda.com", "victor.adafinoaiei@takeda.com", "nick.adams@takeda.com", "Archana.Addepalli@Takeda.com",
    # ... (existing emails omitted for brevity)
    "iris.gruber@takeda.com"
]



# COMMAND ----------

# MAGIC %md
# MAGIC ### LinkedIn Learning Data Read-In and Processing

# COMMAND ----------

# MAGIC %sql
# MAGIC --SELECT * FROM hive_metastore.default.learner_detail_27_feb_2025_28_may_2025
# MAGIC --SELECT * FROM hive_metastore.default.corp_phil_rep_apr_may_new
# MAGIC --SELECT * FROM hive_metastore.default.learner_detail_30_mar2025_30_jun_2025
# MAGIC --SELECT * FROM hive_metastore.default.learner_detail_01_jul_2025_31_jul_2025
# MAGIC --SELECT * FROM hive_metastore.default.learner_detail_01_jul_2025_31_jul_2025
# MAGIC select * from hive_metastore.default.learner_detail_31_mar_2025_29_jun_2025
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from hive_metastore.default.learner_detail_31_mar_2025_29_jun_2025

# COMMAND ----------

# read in relevant time range. Courses have already been filtered on 100% complete so I hard-coded all to be 100% complete
##April and May
lil_2025 = spark.sql("""
    SELECT
        Email,
        content_name AS Session_Name,
        started_pst_pdt AS Start_Date,
        completed_at_pst_pdt as End_Date,
        percent_completed AS Percentage_Complete
    FROM
    hive_metastore.default.learner_detail_31_mar_2025_29_jun_2025
    WHERE
        unix_timestamp(started_pst_pdt, 'MM/dd/yy, h:mm a')
        BETWEEN unix_timestamp('2025-04-01', 'yyyy-MM-dd')
        AND unix_timestamp('2025-06-30', 'yyyy-MM-dd')
    
    """)
#Convert to pandas DataFrame
lil_2025 = lil_2025.toPandas()

#Hard Code Source System  and percent complete
lil_2025['Source_System'] = 'LinkedIn Learning'
#lil_2025['Percentage_Completed'] = "

#Display the DataFrame
display(lil_2025)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Merge LinkedIn and WDAY data

# COMMAND ----------

#TODO: Cambiar Source System de CVENT a DDTU


# COMMAND ----------

#merce in WDAY data on Email and retain only Employee worket types
import pandas as pd

merged_df_lil = pd.merge(
    lil_2025.assign(Email = lil_2025['Email'].str.lower()),
    wday.assign(Email = wday['Email'].str.lower()),
    how = 'left',
    on ='Email')


#filter on employees only
merged_df_lil  = merged_df_lil[merged_df_lil['wrker_typ'] == 'Employee']
display(merged_df_lil)
merged_df_lil.info()



# COMMAND ----------

merged_df_lil['Percentage_Complete'] = merged_df_lil['Percentage_Complete'].apply(
    lambda x: int(str(x).replace('%', ''))
)

# COMMAND ----------

print(merged_df_lil['Percentage_Complete'].unique())

# COMMAND ----------

display(merged_df_lil)
merged_df_lil.info()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read in Databricks API data -Cvent - ACloudGuru - Quickhelp 

# COMMAND ----------

# MAGIC %md
# MAGIC - Cvent data comes in two different files
# MAGIC - 100% complete

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
# MAGIC Select * except (rn) from
# MAGIC (
# MAGIC SELECT
# MAGIC a.Full_Name
# MAGIC ,a.Last_Name
# MAGIC ,a.First_Name
# MAGIC ,a.Email
# MAGIC ,a.Date_of_Registration
# MAGIC ,a.Session_Registration_Status
# MAGIC ,a.Course_Topic
# MAGIC ,a.Course_Name
# MAGIC ,a.Events_Title
# MAGIC ,a.Event_id
# MAGIC ,a.Events_Code
# MAGIC ,a.Course_Number
# MAGIC ,a.Training_Date
# MAGIC ,a.Date_Completed
# MAGIC ,a.Regions
# MAGIC ,a.Status
# MAGIC ,a.Duration_Hrs
# MAGIC ,a.Course_Label
# MAGIC ,a.Course_Source
# MAGIC ,a.Percentage_Complete
# MAGIC ,a.Data_And_Digital_Topic
# MAGIC ,a.Data_And_Digital_Flag
# MAGIC ,a.calendar_quarter
# MAGIC ,a.Fiscal_Year
# MAGIC ,a.Fiscal_Quarter
# MAGIC ,a.Fiscal_Quarter_StartDate
# MAGIC ,a.Calendar_Year
# MAGIC ,a.Calendar_Month
# MAGIC ,a.empl_id
# MAGIC ,a.on_leave
# MAGIC ,a.worker
# MAGIC ,a.actv_trm
# MAGIC ,a.sprvsry_org
# MAGIC ,a.job_titl
# MAGIC ,a.bsnss_titl
# MAGIC ,a.job_profl
# MAGIC ,a.job_fmly
# MAGIC ,a.wrker_typ
# MAGIC ,a.nbr_of_drct_rprt
# MAGIC ,a.orig_hrd_dt
# MAGIC ,a.cntns_srvc_dt
# MAGIC ,a.len_of_srvc_in_yr_frm_cntns_srvc_dt
# MAGIC ,a.term_dt
# MAGIC ,a.eml_prmry_wrk
# MAGIC ,a.locon
# MAGIC ,a.locon_typ
# MAGIC ,a.cntry_reg
# MAGIC ,a.cntry
# MAGIC ,a.tet
# MAGIC ,a.tet_1
# MAGIC ,a.tet_2
# MAGIC ,a.tet_3
# MAGIC ,a.tet_4
# MAGIC ,a.tet_5
# MAGIC ,a.tet_3_mngr
# MAGIC ,a.tet_3_mngr_email
# MAGIC ,a.tet_4_mngr
# MAGIC ,a.tet_4_mngr_email
# MAGIC ,a.tet_5_mngr
# MAGIC ,a.tet_5_mngr_email
# MAGIC ,a.Name
# MAGIC ,a.Inactive
# MAGIC ,a.Manager
# MAGIC ,MD5(NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999)||current_timestamp()) as Unqe_Hsh_Key,
# MAGIC
# MAGIC MD5(NVL(a.Full_Name,9999999)||NVL(a.Last_Name,9999999)||NVL(a.First_Name,9999999)||NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Session_Registration_Status,9999999)||NVL(a.Course_Topic,9999999)||NVL(a.Course_Name,9999999)||NVL(a.Events_Title,9999999)||NVL(a.Course_Number,9999999)||NVL(a.Training_Date,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Date_Completed,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Regions,9999999)||NVL(a.Status,9999999)||NVL(a.Duration_Hrs,9999999)||NVL(a.Percentage_Complete,9999999)||Data_And_Digital_Flag) as Data_Hsh_Key,
# MAGIC
# MAGIC MD5(NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999)) as Ntrl_Hsh_Key,
# MAGIC
# MAGIC a.Job_Start_Date_Time as Aud_Ld_Dts
# MAGIC ,'Tidal_SVC' as Aud_Ld_Usr_Id
# MAGIC ,a.batch_run_id as Aud_Ld_Btch_Id
# MAGIC ,a.job_run_id as Aud_Ld_Job_Id
# MAGIC ,'Cvent_DigitalAcademy_Mart_To_Mart' as Aud_File_Nm
# MAGIC ,'Cvent_DigitalAcademy' as Aud_Src_Sys_Id
# MAGIC ,a.Job_Start_Date_Time as Aud_Upd_Dts
# MAGIC ,a.Job_Start_Date_Time as Aud_Crt_Dts
# MAGIC ,a.Job_Start_Date_Time as Aud_Eff_Dts
# MAGIC ,TO_DATE('12/31/9999','MM/dd/yyyy') as Aud_End_Dts
# MAGIC ,'Y' as Aud_Cur_Ind
# MAGIC ,Row_Number() Over (partition by (MD5(NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999))) order by (Date_Completed) desc) rn
# MAGIC from
# MAGIC (
# MAGIC select
# MAGIC Attendees.Full_Name as Full_Name,
# MAGIC Attendees.Last_Name as Last_Name,
# MAGIC Attendees.First_Name as First_Name,
# MAGIC Attendees.Email as Email,
# MAGIC Sessions.Start as Date_of_Registration,
# MAGIC Enrollments.Status as Session_Registration_Status,
# MAGIC Sessions.Category_Name as Course_Topic,
# MAGIC Sessions.Title as Course_Name,
# MAGIC Events.Title as Events_Title,
# MAGIC Events.Event_Id as Event_id,
# MAGIC Events.Code as Events_Code,
# MAGIC Sessions.Code as Course_Number,
# MAGIC Sessions.Start as Training_Date,
# MAGIC Sessions.End as Date_Completed,
# MAGIC Sessions.Location_Name as Regions,
# MAGIC
# MAGIC
# MAGIC CASE
# MAGIC WHEN trim(upper(Activities.Activity_Type)) = 'SESSION.CHECKEDIN' THEN 'Attended'
# MAGIC WHEN trim(upper(Enrollments.Status)) = 'WAITLISTED' THEN 'Waitlisted'
# MAGIC WHEN trim(upper(Enrollments.Status)) = 'CANCELLED' THEN 'Cancelled'
# MAGIC WHEN Sessions.End <= from_utc_timestamp(current_timestamp(),-4) and trim(upper(Enrollments.Status)) = 'REGISTERED' THEN 'No Show'
# MAGIC ELSE 'Registered'
# MAGIC END AS Status,
# MAGIC
# MAGIC (CASE WHEN (timestampdiff(second,(SUBSTRING_INDEX(Sessions.start, ' ', -1)),(SUBSTRING_INDEX(Sessions.end, ' ', -1)))/3600) <0 then 24 +(timestampdiff(second,(SUBSTRING_INDEX(Sessions.start, ' ', -1)),(SUBSTRING_INDEX(Sessions.end, ' ', -1)))/3600) else (timestampdiff(second,(SUBSTRING_INDEX(Sessions.start, ' ', -1)),(SUBSTRING_INDEX(Sessions.end, ' ', -1)))/3600) end)*(timestampdiff(day,Sessions.Start,Sessions.End)+1) as Duration_Hrs,
# MAGIC
# MAGIC 'Cvent_DigitalAcademy' as Course_Label,
# MAGIC 'Cvent_DigitalAcademy' as Course_Source,
# MAGIC
# MAGIC CASE
# MAGIC WHEN trim(upper(Activities.Activity_Type)) = 'SESSION.CHECKEDIN' THEN 100
# MAGIC ELSE 0
# MAGIC END AS Percentage_Complete,
# MAGIC
# MAGIC CASE
# MAGIC WHEN upper(trim(Sessions.Title)) LIKE '%BRIEF%' THEN 'false'
# MAGIC ELSE 'true'
# MAGIC END as Data_And_Digital_Topic,
# MAGIC CASE
# MAGIC WHEN EXISTS (
# MAGIC SELECT
# MAGIC 1
# MAGIC FROM
# MAGIC corp_us_hub.Txn_Hub_Corp_DD_Learning_Keywords_Glbl kw
# MAGIC WHERE
# MAGIC upper(trim(Sessions.Title)) LIKE '%' || kw.Keywords_Included || '%'
# MAGIC ) THEN 'true'
# MAGIC ELSE 'false'
# MAGIC END AS Data_And_Digital_Flag,
# MAGIC d.quarter as calendar_quarter,
# MAGIC d.fiscalyear as Fiscal_Year,
# MAGIC d.Fiscalquarter as Fiscal_Quarter,
# MAGIC null as Fiscal_Quarter_StartDate,
# MAGIC d.year as Calendar_Year,
# MAGIC d.month as Calendar_Month,
# MAGIC Attendees.empl_id as empl_id,
# MAGIC Attendees.on_leave as on_leave,
# MAGIC Attendees.worker as worker,
# MAGIC Attendees.actv_trm as actv_trm,
# MAGIC Attendees.sprvsry_org as sprvsry_org,
# MAGIC Attendees.job_titl as job_titl,
# MAGIC Attendees.bsnss_titl as bsnss_titl,
# MAGIC Attendees.job_profl as job_profl,
# MAGIC Attendees.job_fmly as job_fmly,
# MAGIC Attendees.wrker_typ as wrker_typ,
# MAGIC Attendees.nbr_of_drct_rprt as nbr_of_drct_rprt,
# MAGIC Attendees.orig_hrd_dt as orig_hrd_dt,
# MAGIC Attendees.cntns_srvc_dt as cntns_srvc_dt,
# MAGIC Attendees.len_of_srvc_in_yr_frm_cntns_srvc_dt,
# MAGIC Attendees.term_dt as term_dt,
# MAGIC Attendees.eml_prmry_wrk as eml_prmry_wrk,
# MAGIC Attendees.locon as locon,
# MAGIC Attendees.locon_typ as locon_typ,
# MAGIC Attendees.cntry_reg as cntry_reg,
# MAGIC Attendees.cntry as cntry,
# MAGIC Attendees.tet as tet,
# MAGIC Attendees.tet_1 as tet_1,
# MAGIC Attendees.tet_2 as tet_2,
# MAGIC Attendees.tet_3 as tet_3,
# MAGIC Attendees.tet_4 as tet_4,
# MAGIC Attendees.tet_5 as tet_5,
# MAGIC Attendees.tet_3_mngr as tet_3_mngr,
# MAGIC Attendees.tet_3_mngr_email as tet_3_mngr_email,
# MAGIC Attendees.tet_4_mngr as tet_4_mngr,
# MAGIC Attendees.tet_4_mngr_email as tet_4_mngr_email,
# MAGIC Attendees.tet_5_mngr as tet_5_mngr,
# MAGIC Attendees.tet_5_mngr_email as tet_5_mngr_email,
# MAGIC Attendees.Name as Name,
# MAGIC Attendees.Inactive as Inactive,
# MAGIC Attendees.Manager as Manager,
# MAGIC job_log.Batch_Run_Id,
# MAGIC job_log.Job_Run_Id,
# MAGIC job_log.Job_Start_Date_Time
# MAGIC
# MAGIC from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_Enrollments_Glbl as Enrollments
# MAGIC
# MAGIC left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_sessions_glbl as Sessions on Enrollments.Session_Id = Sessions.Session_Id
# MAGIC
# MAGIC
# MAGIC left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_attendees_glbl as Attendees on Enrollments.Attendee_Id = Attendees.Attendee_Id
# MAGIC
# MAGIC left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_events_glbl as Events on Enrollments.Event_Id = Events.Event_Id
# MAGIC
# MAGIC left join (select distinct Activity_Type,Attendee_Id,Session_Id,Event_Id from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_Activities_Glbl where trim(upper(Activity_Type)) = 'SESSION.CHECKEDIN') as Activities on Enrollments.Attendee_Id = Activities.Attendee_Id and Enrollments.Session_Id = Activities.Session_Id and Enrollments.Event_Id = Activities.Event_Id
# MAGIC
# MAGIC left join corp_us_mart.Ref_mrt_Corp_Phil_Date_Glbl d on to_date(Sessions.Start) = d.date
# MAGIC
# MAGIC Left join (select Batch_Run_Id, Job_Run_Id, Job_Start_Date_Time, row_number() over (partition by job_id order by Job_Start_Date_Time desc) rn from eds_us_lake_cdp.cdp_job_log where job_id =(Select job_id from eds_us_lake_cdp.job_metadata where job_name = '020-CDP-CORP-DATA-DIGITAL-LEARNING-CVENT-DIGITALACADEMY-API-INGESTION-MART-TO-MART') and status = 'IN PROGRESS') Job_log on job_log.rn =1
# MAGIC
# MAGIC )a
# MAGIC
# MAGIC ) where rn=1

# COMMAND ----------

# DBTITLE 1,h
UPDATE corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
SET Data_And_Digital_Flag = 1
WHERE Events_Code IN (
  'ZXNL53SD5JD','Y3NXJDSVBBQ','WWNYYRYTJL5','WHNMM3N89ZV','SBNW5N22XVB',
  'RHNHSBNJB8H','R9NBY3M74LH','MDNJZXB5T22','J4NJTNN5CZN','H8NMRZ2TQF4',
  'GBNBK4K2GQ4','FBNPV2NTBY7','C3NHHGSKDHS','4TNNYK7763C','4MN89VLS2GK',
  '35N398FHQB5','2KNHC6QSB9N','CBNPC9PF9XT','H2N2PLRVQQF','GHN7PLGGZFV'
);

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl where 

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE eds_us_lake_cdp.cdp_entity_mstr 
# MAGIC SET sql_for_run = 
# MAGIC "insert into corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
# MAGIC Select * except (rn) from
# MAGIC (
# MAGIC SELECT
# MAGIC a.Full_Name
# MAGIC ,a.Last_Name
# MAGIC ,a.First_Name
# MAGIC ,a.Email
# MAGIC ,a.Date_of_Registration
# MAGIC ,a.Session_Registration_Status
# MAGIC ,a.Course_Topic
# MAGIC ,a.Course_Name
# MAGIC ,a.Events_Title
# MAGIC ,a.Event_id
# MAGIC ,a.Events_Code
# MAGIC ,a.Course_Number
# MAGIC ,a.Training_Date
# MAGIC ,a.Date_Completed
# MAGIC ,a.Regions
# MAGIC ,a.Status
# MAGIC ,a.Duration_Hrs
# MAGIC ,a.Course_Label
# MAGIC ,a.Course_Source
# MAGIC ,a.Percentage_Complete
# MAGIC ,a.Data_And_Digital_Topic
# MAGIC ,a.Data_And_Digital_Flag
# MAGIC ,a.calendar_quarter
# MAGIC ,a.Fiscal_Year
# MAGIC ,a.Fiscal_Quarter
# MAGIC ,a.Fiscal_Quarter_StartDate
# MAGIC ,a.Calendar_Year
# MAGIC ,a.Calendar_Month
# MAGIC ,a.empl_id
# MAGIC ,a.on_leave
# MAGIC ,a.worker
# MAGIC ,a.actv_trm
# MAGIC ,a.sprvsry_org
# MAGIC ,a.job_titl
# MAGIC ,a.bsnss_titl
# MAGIC ,a.job_profl
# MAGIC ,a.job_fmly
# MAGIC ,a.wrker_typ
# MAGIC ,a.nbr_of_drct_rprt
# MAGIC ,a.orig_hrd_dt
# MAGIC ,a.cntns_srvc_dt
# MAGIC ,a.len_of_srvc_in_yr_frm_cntns_srvc_dt
# MAGIC ,a.term_dt
# MAGIC ,a.eml_prmry_wrk
# MAGIC ,a.locon
# MAGIC ,a.locon_typ
# MAGIC ,a.cntry_reg
# MAGIC ,a.cntry
# MAGIC ,a.tet
# MAGIC ,a.tet_1
# MAGIC ,a.tet_2
# MAGIC ,a.tet_3
# MAGIC ,a.tet_4
# MAGIC ,a.tet_5
# MAGIC ,a.tet_3_mngr
# MAGIC ,a.tet_3_mngr_email
# MAGIC ,a.tet_4_mngr
# MAGIC ,a.tet_4_mngr_email
# MAGIC ,a.tet_5_mngr
# MAGIC ,a.tet_5_mngr_email
# MAGIC ,a.Name
# MAGIC ,a.Inactive
# MAGIC ,a.Manager
# MAGIC ,MD5(NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999)||current_timestamp()) as Unqe_Hsh_Key,
# MAGIC
# MAGIC MD5(NVL(a.Full_Name,9999999)||NVL(a.Last_Name,9999999)||NVL(a.First_Name,9999999)||NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Session_Registration_Status,9999999)||NVL(a.Course_Topic,9999999)||NVL(a.Course_Name,9999999)||NVL(a.Events_Title,9999999)||NVL(a.Course_Number,9999999)||NVL(a.Training_Date,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Date_Completed,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Regions,9999999)||NVL(a.Status,9999999)||NVL(a.Duration_Hrs,9999999)||NVL(a.Percentage_Complete,9999999)||Data_And_Digital_Flag) as Data_Hsh_Key,
# MAGIC
# MAGIC MD5(NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999)) as Ntrl_Hsh_Key,
# MAGIC
# MAGIC a.Job_Start_Date_Time as Aud_Ld_Dts
# MAGIC ,'Tidal_SVC' as Aud_Ld_Usr_Id
# MAGIC ,a.batch_run_id as Aud_Ld_Btch_Id
# MAGIC ,a.job_run_id as Aud_Ld_Job_Id
# MAGIC ,'Cvent_DigitalAcademy_Mart_To_Mart' as Aud_File_Nm
# MAGIC ,'Cvent_DigitalAcademy' as Aud_Src_Sys_Id
# MAGIC ,a.Job_Start_Date_Time as Aud_Upd_Dts
# MAGIC ,a.Job_Start_Date_Time as Aud_Crt_Dts
# MAGIC ,a.Job_Start_Date_Time as Aud_Eff_Dts
# MAGIC ,TO_DATE('12/31/9999','MM/dd/yyyy') as Aud_End_Dts
# MAGIC ,'Y' as Aud_Cur_Ind
# MAGIC ,Row_Number() Over (partition by (MD5(NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999))) order by (Date_Completed) desc) rn
# MAGIC from
# MAGIC (
# MAGIC select
# MAGIC Attendees.Full_Name as Full_Name,
# MAGIC Attendees.Last_Name as Last_Name,
# MAGIC Attendees.First_Name as First_Name,
# MAGIC Attendees.Email as Email,
# MAGIC Sessions.Start as Date_of_Registration,
# MAGIC Enrollments.Status as Session_Registration_Status,
# MAGIC Sessions.Category_Name as Course_Topic,
# MAGIC Sessions.Title as Course_Name,
# MAGIC Events.Title as Events_Title,
# MAGIC Events.Event_Id as Event_id,
# MAGIC Events.Code as Events_Code,
# MAGIC Sessions.Code as Course_Number,
# MAGIC Sessions.Start as Training_Date,
# MAGIC Sessions.End as Date_Completed,
# MAGIC Sessions.Location_Name as Regions,
# MAGIC
# MAGIC
# MAGIC CASE
# MAGIC WHEN trim(upper(Activities.Activity_Type)) = 'SESSION.CHECKEDIN' THEN 'Attended'
# MAGIC WHEN trim(upper(Enrollments.Status)) = 'WAITLISTED' THEN 'Waitlisted'
# MAGIC WHEN trim(upper(Enrollments.Status)) = 'CANCELLED' THEN 'Cancelled'
# MAGIC WHEN Sessions.End <= from_utc_timestamp(current_timestamp(),-4) and trim(upper(Enrollments.Status)) = 'REGISTERED' THEN 'No Show'
# MAGIC ELSE 'Registered'
# MAGIC END AS Status,
# MAGIC
# MAGIC (CASE WHEN (timestampdiff(second,(SUBSTRING_INDEX(Sessions.start, ' ', -1)),(SUBSTRING_INDEX(Sessions.end, ' ', -1)))/3600) <0 then 24 +(timestampdiff(second,(SUBSTRING_INDEX(Sessions.start, ' ', -1)),(SUBSTRING_INDEX(Sessions.end, ' ', -1)))/3600) else (timestampdiff(second,(SUBSTRING_INDEX(Sessions.start, ' ', -1)),(SUBSTRING_INDEX(Sessions.end, ' ', -1)))/3600) end)*(timestampdiff(day,Sessions.Start,Sessions.End)+1) as Duration_Hrs,
# MAGIC
# MAGIC 'Cvent_DigitalAcademy' as Course_Label,
# MAGIC 'Cvent_DigitalAcademy' as Course_Source,
# MAGIC
# MAGIC CASE
# MAGIC WHEN trim(upper(Activities.Activity_Type)) = 'SESSION.CHECKEDIN' THEN 100
# MAGIC ELSE 0
# MAGIC END AS Percentage_Complete,
# MAGIC
# MAGIC CASE
# MAGIC WHEN upper(trim(Sessions.Title)) LIKE '%BRIEF%' THEN 'false'
# MAGIC ELSE 'true'
# MAGIC END as Data_And_Digital_Topic,
# MAGIC CASE
# MAGIC WHEN EXISTS (
# MAGIC SELECT
# MAGIC 1
# MAGIC FROM
# MAGIC corp_us_hub.Txn_Hub_Corp_DD_Learning_Keywords_Glbl kw
# MAGIC WHERE
# MAGIC upper(trim(Sessions.Title)) LIKE '%' || kw.Keywords_Included || '%'
# MAGIC ) THEN 'true'
# MAGIC ELSE 'false'
# MAGIC END AS Data_And_Digital_Flag,
# MAGIC d.quarter as calendar_quarter,
# MAGIC d.fiscalyear as Fiscal_Year,
# MAGIC d.Fiscalquarter as Fiscal_Quarter,
# MAGIC null as Fiscal_Quarter_StartDate,
# MAGIC d.year as Calendar_Year,
# MAGIC d.month as Calendar_Month,
# MAGIC Attendees.empl_id as empl_id,
# MAGIC Attendees.on_leave as on_leave,
# MAGIC Attendees.worker as worker,
# MAGIC Attendees.actv_trm as actv_trm,
# MAGIC Attendees.sprvsry_org as sprvsry_org,
# MAGIC Attendees.job_titl as job_titl,
# MAGIC Attendees.bsnss_titl as bsnss_titl,
# MAGIC Attendees.job_profl as job_profl,
# MAGIC Attendees.job_fmly as job_fmly,
# MAGIC Attendees.wrker_typ as wrker_typ,
# MAGIC Attendees.nbr_of_drct_rprt as nbr_of_drct_rprt,
# MAGIC Attendees.orig_hrd_dt as orig_hrd_dt,
# MAGIC Attendees.cntns_srvc_dt as cntns_srvc_dt,
# MAGIC Attendees.len_of_srvc_in_yr_frm_cntns_srvc_dt,
# MAGIC Attendees.term_dt as term_dt,
# MAGIC Attendees.eml_prmry_wrk as eml_prmry_wrk,
# MAGIC Attendees.locon as locon,
# MAGIC Attendees.locon_typ as locon_typ,
# MAGIC Attendees.cntry_reg as cntry_reg,
# MAGIC Attendees.cntry as cntry,
# MAGIC Attendees.tet as tet,
# MAGIC Attendees.tet_1 as tet_1,
# MAGIC Attendees.tet_2 as tet_2,
# MAGIC Attendees.tet_3 as tet_3,
# MAGIC Attendees.tet_4 as tet_4,
# MAGIC Attendees.tet_5 as tet_5,
# MAGIC Attendees.tet_3_mngr as tet_3_mngr,
# MAGIC Attendees.tet_3_mngr_email as tet_3_mngr_email,
# MAGIC Attendees.tet_4_mngr as tet_4_mngr,
# MAGIC Attendees.tet_4_mngr_email as tet_4_mngr_email,
# MAGIC Attendees.tet_5_mngr as tet_5_mngr,
# MAGIC Attendees.tet_5_mngr_email as tet_5_mngr_email,
# MAGIC Attendees.Name as Name,
# MAGIC Attendees.Inactive as Inactive,
# MAGIC Attendees.Manager as Manager,
# MAGIC job_log.Batch_Run_Id,
# MAGIC job_log.Job_Run_Id,
# MAGIC job_log.Job_Start_Date_Time
# MAGIC
# MAGIC from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_Enrollments_Glbl as Enrollments
# MAGIC
# MAGIC left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_sessions_glbl as Sessions on Enrollments.Session_Id = Sessions.Session_Id
# MAGIC
# MAGIC
# MAGIC left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_attendees_glbl as Attendees on Enrollments.Attendee_Id = Attendees.Attendee_Id
# MAGIC
# MAGIC left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_events_glbl as Events on Enrollments.Event_Id = Events.Event_Id
# MAGIC
# MAGIC left join (select distinct Activity_Type,Attendee_Id,Session_Id,Event_Id from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_Activities_Glbl where trim(upper(Activity_Type)) = 'SESSION.CHECKEDIN') as Activities on Enrollments.Attendee_Id = Activities.Attendee_Id and Enrollments.Session_Id = Activities.Session_Id and Enrollments.Event_Id = Activities.Event_Id
# MAGIC
# MAGIC left join corp_us_mart.Ref_mrt_Corp_Phil_Date_Glbl d on to_date(Sessions.Start) = d.date
# MAGIC
# MAGIC Left join (select Batch_Run_Id, Job_Run_Id, Job_Start_Date_Time, row_number() over (partition by job_id order by Job_Start_Date_Time desc) rn from eds_us_lake_cdp.cdp_job_log where job_id =(Select job_id from eds_us_lake_cdp.job_metadata where job_name = '020-CDP-CORP-DATA-DIGITAL-LEARNING-CVENT-DIGITALACADEMY-API-INGESTION-MART-TO-MART') and status = 'IN PROGRESS') Job_log on job_log.rn =1
# MAGIC
# MAGIC )a
# MAGIC
# MAGIC ) where rn=1"
# MAGIC WHERE batch_id = '102159' AND job_id = '102161'

# COMMAND ----------

# MAGIC %sql
# MAGIC update eds_us_lake_cdp.job_metadata 
# MAGIC set Notebook_Params = '{"job_name":"030-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ACTIVITYREPORTS-API-INGESTION-PREPROCESSING","batch_name":"CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ACTIVITYREPORTS-API-INGESTION","user_id":"sxb4435","sns_topic_arn":"arn:aws:sns:us-east-1:432372222409:CDP-US-Corporate-BU-Data-Digital-Learning","custom_notebook_path":"/Workspace/CORP/DDTLearningAnalyticsHub/LinkedInLearning_API_Data_Extraction_Script","custom_notebook_param":"s3_bucket::tpc-aws-ted-prd-edpp-raw-corp-us-east-1,archive_location::corp_us_raw/DDTLearningAnalyticsHub/archive/LinkedInLearning/,folder_location::corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/,entity_name::LinkedInLearning,linkedinlearning_secrets_arn::arn:aws:secretsmanager:us-east-1:432372222409:secret:CORP_DATA_DIGITAL_LINKEDIN_LEARNING_SECRETMANAGER-r3TROq,translation_hub_secrets_arn::arn:aws:secretsmanager:us-east-1:432372222409:secret:CORP-DATA-DIGITAL-TAKEDA-TRANSLATOR-HUB-SECRETMANAGER-DMuwFh,endpoint_name::activityreports,batch_name::CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ACTIVITYREPORTS-API-INGESTION,App_Id::CORP-DATA-DIGITAL,job_name::030-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ACTIVITYREPORTS-API-INGESTION-PREPROCESSING,sns_topic_arn::arn:aws:sns:us-east-1:432372222409:CDP-US-Corporate-BU-Data-Digital-Learning,user_id::diosel-enid.sanchez@takeda.com", "isvideo": "False", "is_true": "True"}'
# MAGIC where batch_id = '98870' and job_id = '98872' 
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT OVERWRITE TABLE corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_Glbl
# MAGIC SELECT *
# MAGIC FROM corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_Glbl
# MAGIC WHERE Course_Name IN (
# MAGIC   SELECT Course_Name 
# MAGIC   FROM corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
# MAGIC )

# COMMAND ----------

df_linkedinlearning_course = spark.read.json("s3://tpc-aws-ted-prd-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/corp_dd_learning_linkedinlearning_activity_rawCOURSE.json")
df_linkedinlearning_course = df_linkedinlearning_course.filter(
    (df_linkedinlearning_course.latestDataAt >= 1776087168000) &
    (df_linkedinlearning_course.latestDataAt <= 1778679168000)
)
display(df_linkedinlearning_course)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * 
# MAGIC from corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports
# MAGIC order by aud_upd_dts desc

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE or replace VIEW corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl (
# MAGIC   Source_system,
# MAGIC   Email,
# MAGIC   Course_Name,
# MAGIC   Course_Number,
# MAGIC   Training_Date,
# MAGIC   Content_Duration_Hrs,
# MAGIC   Hrs_Completed,
# MAGIC   Course_Label,
# MAGIC   Course_Source,
# MAGIC   Date_of_Registration,
# MAGIC   Date_Completed,
# MAGIC   Status,
# MAGIC   Percentage_Complete,
# MAGIC   Data_And_Digital_Topic,
# MAGIC   Data_And_Digital_Flag,
# MAGIC   calendar_quarter,
# MAGIC   Fiscal_Year,
# MAGIC   Fiscal_Quarter,
# MAGIC   Fiscal_Quarter_StartDate,
# MAGIC   Calendar_Year,
# MAGIC   Calendar_Month,
# MAGIC   empl_id,
# MAGIC   on_leave,
# MAGIC   worker,
# MAGIC   actv_trm,
# MAGIC   sprvsry_org,
# MAGIC   job_titl,
# MAGIC   bsnss_titl,
# MAGIC   job_profl,
# MAGIC   job_fmly,
# MAGIC   wrker_typ,
# MAGIC   nbr_of_drct_rprt,
# MAGIC   orig_hrd_dt,
# MAGIC   cntns_srvc_dt,
# MAGIC   len_of_srvc_in_yr_frm_cntns_srvc_dt,
# MAGIC   term_dt,
# MAGIC   eml_prmry_wrk,
# MAGIC   locon,
# MAGIC   locon_typ,
# MAGIC   cntry_reg,
# MAGIC   cntry,
# MAGIC   tet,
# MAGIC   tet_1,
# MAGIC   tet_2,
# MAGIC   tet_3,
# MAGIC   tet_4,
# MAGIC   tet_5,
# MAGIC   tet_3_mngr,
# MAGIC   tet_3_mngr_email,
# MAGIC   tet_4_mngr,
# MAGIC   tet_4_mngr_email,
# MAGIC   tet_5_mngr,
# MAGIC   tet_5_mngr_email,
# MAGIC   Name,
# MAGIC   Inactive,
# MAGIC   Manager,
# MAGIC   BU_Function)
# MAGIC AS (
# MAGIC select Aud_Src_Sys_Id Source_system,Email,Course_Name,Course_Number,  Training_Date, case when (Duration_Hrs<>0 and Duration_Hrs is not null and Percentage_Complete<>0 and Percentage_Complete is not null) then cast((Duration_Hrs*100)/Percentage_Complete as decimal(10,2)) else 0 end Content_Duration_Hrs, Duration_Hrs Hrs_Completed,Course_Label,Course_Source,Date_of_Registration,Date_Completed,  Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_ACloudGuru_Glbl
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date, Duration_Hrs Content_Duration_Hrs, case when (Duration_Hrs is not null) then Duration_Hrs else 0 end Hrs_Completed, Course_Label,Course_Source,Date_of_Registration,Date_Completed, Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_Glbl where Email is not null and Aud_Cur_Ind ='Y'
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name,Course_Number,  Training_Date, Duration_Hrs Content_Duration_Hrs, 0 Hrs_Completed,Course_Label,Course_Source,Date_of_Registration,  Date_Completed, Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_ExecOnline_Glbl
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name_English,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs, Hrs_Completed,Course_Label,Course_Source,Date_of_Registration, Completed_At Date_Completed, Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_LinkedInLearning_ActivityReports_Glbl where upper(trim(Content_type)) <> upper(trim('VIDEO'))
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,Total_Hours Hrs_Completed, Course_Label, Course_Source,Training_Date Date_of_Registration, Date_Completed,Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET from corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightSkills_Content_Progress_Glbl
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,Total_Hours Hrs_Completed, Course_Label, Course_Source,Training_Date Date_of_Registration, Date_Completed,Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET from corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightTQ_Content_Progress_Glbl
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,case when (Date_Completed is not null and Duration_Hrs is not null) then Duration_Hrs else 0 end Hrs_Completed, Course_Label, Course_Source,Date_of_Registration, Date_Completed,Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_QuickHelp_Glbl where lower(trim(type)) not in ('event')
# MAGIC union
# MAGIC select 'QuickHelpEvents' Aud_Src_Sys_Id,Email,Course_Name,'QHE' Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,case when (Date_Completed is not null and Duration_Hrs is not null) then Duration_Hrs else 0 end Hrs_Completed, Course_Label, Course_Source,Date_of_Registration, Date_Completed,Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_QuickHelp_Glbl where lower(trim(type)) in ('event')
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name_English Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs, Hrs_Completed , Course_Label, Course_Source,Date_of_Registration, Course_first_completion_date Date_Completed, Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Udemy_Glbl )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- insert into corp_us_hub.Txn_Hub_Corp_DD_Learning_PluralsightSkills_Content_Progress_Stg_Glbl
# MAGIC
# MAGIC -- Select * except (rn) from 
# MAGIC
# MAGIC -- (
# MAGIC
# MAGIC --  SELECT
# MAGIC
# MAGIC --   a.Account_Name 
# MAGIC
# MAGIC --     ,a.Plan_Id 
# MAGIC
# MAGIC --     ,a.User_Id  
# MAGIC
# MAGIC --     ,a.Email  
# MAGIC
# MAGIC --     ,a.Additional_Emails 
# MAGIC
# MAGIC --     ,a.First_Name 
# MAGIC
# MAGIC --     ,a.Last_Name 
# MAGIC
# MAGIC --     ,a.Content_Type 
# MAGIC
# MAGIC --     ,a.Content_Id  
# MAGIC
# MAGIC --     ,a.Content_Path_Name 
# MAGIC
# MAGIC --     ,a.Content_Slug 
# MAGIC
# MAGIC --     ,a.Course_Name 
# MAGIC
# MAGIC --     ,a.First_View_Date 
# MAGIC
# MAGIC --     ,a.Last_View_Date
# MAGIC
# MAGIC --     ,a.Duration_Hrs 
# MAGIC
# MAGIC --     ,a.Percentage_Complete
# MAGIC
# MAGIC --     ,a.Is_Complete 
# MAGIC
# MAGIC --     ,a.Note 
# MAGIC
# MAGIC --     ,a.Team_Names 
# MAGIC
# MAGIC --     ,a.Is_On_Account 
# MAGIC
# MAGIC --     ,a.Removed_On 
# MAGIC
# MAGIC --     ,a.Last_Login 
# MAGIC
# MAGIC --     ,a.Product_Ids 
# MAGIC
# MAGIC --     ,a.Date_Completed
# MAGIC
# MAGIC --  ,a.Training_Date 
# MAGIC
# MAGIC --     ,a.Id_Num 
# MAGIC
# MAGIC --     ,a.Subjects 
# MAGIC
# MAGIC --     ,a.All_Tags 
# MAGIC
# MAGIC --     ,a.Certifications 
# MAGIC
# MAGIC --     ,a.Year 
# MAGIC
# MAGIC --     ,a.Month 
# MAGIC
# MAGIC --     ,a.Total_Hours 
# MAGIC
# MAGIC --     ,a.Course_Label 
# MAGIC
# MAGIC --     ,a.Course_Source 
# MAGIC
# MAGIC --     ,a.Course_Number 
# MAGIC
# MAGIC --     ,a.Status 
# MAGIC
# MAGIC --     ,a.Data_And_Digital_Topic 
# MAGIC
# MAGIC --     ,a.Data_And_Digital_Flag 
# MAGIC
# MAGIC --     ,a.calendar_quarter 
# MAGIC
# MAGIC --     ,a.Fiscal_Year 
# MAGIC
# MAGIC --     ,a.Fiscal_Quarter 
# MAGIC
# MAGIC --     ,a.Fiscal_Quarter_StartDate 
# MAGIC
# MAGIC --     ,a.Calendar_Year 
# MAGIC
# MAGIC --     ,a.Calendar_Month 
# MAGIC
# MAGIC --  ,a.empl_id 
# MAGIC
# MAGIC --  ,a.on_leave 
# MAGIC
# MAGIC --  ,a.worker 
# MAGIC
# MAGIC --  ,a.actv_trm 
# MAGIC
# MAGIC --  ,a.sprvsry_org 
# MAGIC
# MAGIC --  ,a.job_titl 
# MAGIC
# MAGIC --  ,a.bsnss_titl 
# MAGIC
# MAGIC --  ,a.job_profl 
# MAGIC
# MAGIC --  ,a.job_fmly 
# MAGIC
# MAGIC --  ,a.wrker_typ 
# MAGIC
# MAGIC --  ,a.nbr_of_drct_rprt 
# MAGIC
# MAGIC --  ,a.orig_hrd_dt 
# MAGIC
# MAGIC --  ,a.cntns_srvc_dt 
# MAGIC
# MAGIC --  ,a.len_of_srvc_in_yr_frm_cntns_srvc_dt 
# MAGIC
# MAGIC --  ,a.term_dt 
# MAGIC
# MAGIC --  ,a.eml_prmry_wrk 
# MAGIC
# MAGIC --  ,a.locon 
# MAGIC
# MAGIC --  ,a.locon_typ 
# MAGIC
# MAGIC --  ,a.cntry_reg 
# MAGIC
# MAGIC --  ,a.cntry 
# MAGIC
# MAGIC --  ,a.tet 
# MAGIC
# MAGIC --  ,a.tet_1 
# MAGIC
# MAGIC --  ,a.tet_2 
# MAGIC
# MAGIC --  ,a.tet_3 
# MAGIC
# MAGIC --  ,a.tet_4 
# MAGIC
# MAGIC --  ,a.tet_5 
# MAGIC
# MAGIC --  ,a.tet_3_mngr 
# MAGIC
# MAGIC --  ,a.tet_3_mngr_email 
# MAGIC
# MAGIC --  ,a.tet_4_mngr 
# MAGIC
# MAGIC --  ,a.tet_4_mngr_email 
# MAGIC
# MAGIC --  ,a.tet_5_mngr 
# MAGIC
# MAGIC --  ,a.tet_5_mngr_email 
# MAGIC
# MAGIC --  ,a.Name 
# MAGIC
# MAGIC --  ,a.Inactive 
# MAGIC
# MAGIC --  ,a.Manager
# MAGIC
# MAGIC
# MAGIC --  ,MD5(NVL(a.User_Id,9999999)||NVL(a.Email,9999999)||NVL(a.First_View_Date,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999)||current_timestamp()) as Unqe_Hsh_Key,
# MAGIC
# MAGIC
# MAGIC --  MD5(NVL(a.Account_Name,9999999)||NVL(a.Plan_Id,9999999)||NVL(a.User_Id,9999999)||NVL(a.Email,9999999)||NVL(a.Additional_Emails,9999999)||NVL(a.First_Name,9999999)||NVL(a.Last_Name,9999999)||NVL(a.Content_Type,9999999)||NVL(a.Content_Id,9999999)||NVL(a.Content_Path_Name,9999999)||NVL(a.Content_Slug,9999999)||NVL(a.Course_Name,9999999)||NVL(a.First_View_Date,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Last_View_Date,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Duration_Hrs,9999999)||NVL(a.Percentage_Complete,9999999)||NVL(cast(a.Is_Complete as string),9999999)||NVL(a.Note,9999999)||NVL(a.Team_Names,9999999)||NVL(cast(a.Is_On_Account as string),9999999)||NVL(a.Removed_On,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Last_Login,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Product_Ids,9999999)||NVL(a.Date_Completed,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Training_Date,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Id_Num,9999999)||NVL(a.Subjects,9999999)||NVL(a.All_Tags,9999999)||NVL(a.Certifications,9999999)||NVL(a.Year,9999999)||NVL(a.Month,9999999)||NVL(a.Total_Hours,9999999)||Data_And_Digital_Flag) as Data_Hsh_Key,
# MAGIC
# MAGIC
# MAGIC --  MD5(NVL(a.User_Id,9999999)||NVL(a.Email,9999999)||NVL(a.First_View_Date,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999)) as Ntrl_Hsh_Key,
# MAGIC
# MAGIC
# MAGIC --  a.Job_Start_Date_Time as Aud_Ld_Dts,
# MAGIC
# MAGIC --  'Tidal_SVC' as Aud_Ld_Usr_Id,
# MAGIC
# MAGIC --  a.batch_run_id as Aud_Ld_Btch_Id,
# MAGIC
# MAGIC --  a.job_run_id as Aud_Ld_Job_Id,
# MAGIC
# MAGIC --  a.Aud_File_Nm,
# MAGIC
# MAGIC --  'PluralsightSkills' as Aud_Src_Sys_Id,
# MAGIC
# MAGIC --  a.Job_Start_Date_Time as Aud_Upd_Dts,
# MAGIC
# MAGIC --  a.Job_Start_Date_Time as Aud_Crt_Dts,
# MAGIC
# MAGIC --  a.Job_Start_Date_Time as Aud_Eff_Dts,
# MAGIC
# MAGIC --  TO_DATE('12/31/9999','MM/dd/yyyy') as Aud_End_Dts,
# MAGIC
# MAGIC --  'Y' as Aud_Cur_Ind,
# MAGIC
# MAGIC
# MAGIC --  Row_Number() Over (partition by (MD5(NVL(a.User_Id,9999999)||NVL(a.Email,9999999)||NVL(a.First_View_Date,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999))) order by (Select 1)) rn
# MAGIC
# MAGIC --  from
# MAGIC
# MAGIC --  (
# MAGIC
# MAGIC   select
# MAGIC
# MAGIC   trim(psklscp.Account_Name) as Account_Name,
# MAGIC
# MAGIC   trim(psklscp.Plan_Id) as Plan_Id,
# MAGIC
# MAGIC   Users.User_Id as User_Id,
# MAGIC
# MAGIC   Users.Email as Email,
# MAGIC
# MAGIC         Users.Additional_Emails as Additional_Emails,
# MAGIC
# MAGIC      Users.First_Name as First_Name,
# MAGIC
# MAGIC      Users.Last_Name as Last_Name,
# MAGIC
# MAGIC   trim(psklscp.Content_Type) as Content_Type,
# MAGIC
# MAGIC   trim(psklscp.Content_Id) as Content_Id,
# MAGIC
# MAGIC   trim(psklscp.Content_Path_Name) as Content_Path_Name,
# MAGIC
# MAGIC   trim(psklscp.Content_Slug) as Content_Slug,
# MAGIC
# MAGIC   trim(psklscp.Content_Title) as Course_Name,
# MAGIC
# MAGIC   cast(UNIX_TIMESTAMP(trim(psklscp.First_Activity_On), 'yyyy-MM-dd') as timestamp) as First_View_Date,
# MAGIC
# MAGIC   DATE(cast(UNIX_TIMESTAMP(trim(psklscp.Last_Activity_On), 'yyyy-MM-dd') as timestamp)) as Last_View_Date,
# MAGIC
# MAGIC   round((cast(psklscp.Duration as decimal(10, 2))/3600),2) as Duration_Hrs,
# MAGIC
# MAGIC   cast(trim(psklscp.Percent_Complete) as float) as Percentage_Complete, 
# MAGIC
# MAGIC   cast(trim(psklscp.Is_Complete) as boolean) as Is_Complete,
# MAGIC
# MAGIC   Users.Note as Note,
# MAGIC
# MAGIC         Users.Team_Names as Team_Names,
# MAGIC
# MAGIC         Users.Is_On_Account as Is_On_Account,
# MAGIC
# MAGIC         Users.Removed_On as Removed_On,
# MAGIC
# MAGIC         Users.Last_Login as Last_Login,
# MAGIC
# MAGIC         Users.Product_Ids as Product_Ids,
# MAGIC
# MAGIC   cast(UNIX_TIMESTAMP(trim(psklscp.Completed_On), 'yyyy-MM-dd') as timestamp) as Date_Completed,
# MAGIC
# MAGIC   cast(UNIX_TIMESTAMP(trim(psklscp.First_Activity_On), 'yyyy-MM-dd') as timestamp) as Training_Date,
# MAGIC
# MAGIC   cast(trim(psklscp.Id_Num) as int) as Id_Num,
# MAGIC
# MAGIC   Tags.Subjects as Subjects,
# MAGIC
# MAGIC   Tags.All_Tags as All_Tags,
# MAGIC
# MAGIC   Tags.Certifications as Certifications,
# MAGIC
# MAGIC   CASE 
# MAGIC
# MAGIC          WHEN cast(trim(psklscp.Percent_Complete) as float) = 100 
# MAGIC
# MAGIC          THEN EXTRACT(YEAR FROM DATE(cast(UNIX_TIMESTAMP(trim(psklscp.Completed_On), 'yyyy-MM-dd') as timestamp)))
# MAGIC
# MAGIC          WHEN cast(trim(psklscp.Percent_Complete) as float) < 100
# MAGIC
# MAGIC          THEN EXTRACT(YEAR FROM DATE(cast(UNIX_TIMESTAMP(trim(psklscp.Last_Activity_On), 'yyyy-MM-dd') as timestamp)))
# MAGIC
# MAGIC          END as Year,
# MAGIC
# MAGIC         CASE 
# MAGIC
# MAGIC          WHEN cast(trim(psklscp.Percent_Complete) as float) = 100 
# MAGIC
# MAGIC          THEN EXTRACT(MONTH FROM DATE(cast(UNIX_TIMESTAMP(trim(psklscp.Completed_On), 'yyyy-MM-dd') as timestamp)))
# MAGIC
# MAGIC          WHEN cast(trim(psklscp.Percent_Complete) as float) < 100
# MAGIC
# MAGIC          THEN EXTRACT(MONTH FROM DATE(cast(UNIX_TIMESTAMP(trim(psklscp.Last_Activity_On), 'yyyy-MM-dd') as timestamp)))
# MAGIC
# MAGIC          END as Month,   
# MAGIC
# MAGIC    CASE 
# MAGIC
# MAGIC          WHEN cast(trim(psklscp.Percent_Complete) as float) = 100 
# MAGIC
# MAGIC          THEN round((cast(psklscp.Duration as decimal(10, 2))/3600),2)
# MAGIC
# MAGIC          WHEN cast(trim(psklscp.Percent_Complete) as float) < 100
# MAGIC
# MAGIC          THEN round(((cast(trim(psklscp.Percent_Complete) as float)*round((cast(psklscp.Duration as decimal(10, 2))/3600),2))/100),2)
# MAGIC
# MAGIC          END as Total_Hours,
# MAGIC
# MAGIC   'Pluralsight' as Course_Label,
# MAGIC
# MAGIC   'Pluralsight' as Course_Source,
# MAGIC
# MAGIC   'PLS' as Course_Number,
# MAGIC
# MAGIC   'Registered' as Status,
# MAGIC
# MAGIC   CASE
# MAGIC
# MAGIC   WHEN upper(trim(psklscp.Content_Title)) LIKE '%BRIEF%' THEN 'false'
# MAGIC
# MAGIC   ELSE 'true'
# MAGIC
# MAGIC   END as Data_And_Digital_Topic,
# MAGIC
# MAGIC   CASE
# MAGIC
# MAGIC   WHEN EXISTS (
# MAGIC
# MAGIC    SELECT
# MAGIC
# MAGIC    1
# MAGIC
# MAGIC    FROM
# MAGIC
# MAGIC    corp_us_hub.Txn_Hub_Corp_DD_Learning_Keywords_Glbl kw
# MAGIC
# MAGIC    WHERE
# MAGIC
# MAGIC    upper(trim(psklscp.Content_Title)) LIKE '%' || kw.Keywords_Included || '%'
# MAGIC
# MAGIC   ) THEN 'true'
# MAGIC
# MAGIC   ELSE 'false'
# MAGIC
# MAGIC   END AS Data_And_Digital_Flag,
# MAGIC
# MAGIC   d.quarter as calendar_quarter,
# MAGIC
# MAGIC   d.fiscalyear as Fiscal_Year,
# MAGIC
# MAGIC   d.Fiscalquarter as Fiscal_Quarter,
# MAGIC
# MAGIC   null as Fiscal_Quarter_StartDate,
# MAGIC
# MAGIC   d.year as Calendar_Year,
# MAGIC
# MAGIC   d.month as Calendar_Month,
# MAGIC
# MAGIC   Users.empl_id as empl_id,
# MAGIC
# MAGIC      Users.on_leave as on_leave ,
# MAGIC
# MAGIC      Users.worker as worker,
# MAGIC
# MAGIC      Users.actv_trm as actv_trm,
# MAGIC
# MAGIC      Users.sprvsry_org as sprvsry_org,
# MAGIC
# MAGIC      Users.job_titl as job_titl,
# MAGIC
# MAGIC      Users.bsnss_titl as bsnss_titl,
# MAGIC
# MAGIC      Users.job_profl as job_profl,
# MAGIC
# MAGIC      Users.job_fmly as job_fmly,
# MAGIC
# MAGIC      Users.wrker_typ as wrker_typ,
# MAGIC
# MAGIC      Users.nbr_of_drct_rprt as nbr_of_drct_rprt,
# MAGIC
# MAGIC      Users.orig_hrd_dt as orig_hrd_dt,
# MAGIC
# MAGIC      Users.cntns_srvc_dt as cntns_srvc_dt,
# MAGIC
# MAGIC      Users.len_of_srvc_in_yr_frm_cntns_srvc_dt as len_of_srvc_in_yr_frm_cntns_srvc_dt,
# MAGIC
# MAGIC      Users.term_dt as term_dt,
# MAGIC
# MAGIC      Users.eml_prmry_wrk as eml_prmry_wrk,
# MAGIC
# MAGIC      Users.locon as locon,
# MAGIC
# MAGIC      Users.locon_typ as locon_typ,
# MAGIC
# MAGIC      Users.cntry_reg as cntry_reg,
# MAGIC
# MAGIC      Users.cntry as cntry,
# MAGIC
# MAGIC      Users.tet as tet,
# MAGIC
# MAGIC      Users.tet_1 as tet_1,
# MAGIC
# MAGIC      Users.tet_2 as tet_2,
# MAGIC
# MAGIC      Users.tet_3 as tet_3,
# MAGIC
# MAGIC      Users.tet_4 as tet_4,
# MAGIC
# MAGIC      Users.tet_5 as tet_5,
# MAGIC
# MAGIC      Users.tet_3_mngr as tet_3_mngr,
# MAGIC
# MAGIC      Users.tet_3_mngr_email as tet_3_mngr_email,
# MAGIC
# MAGIC      Users.tet_4_mngr as tet_4_mngr,
# MAGIC
# MAGIC      Users.tet_4_mngr_email as tet_4_mngr_email,
# MAGIC
# MAGIC      Users.tet_5_mngr as tet_5_mngr,
# MAGIC
# MAGIC      Users.tet_5_mngr_email as tet_5_mngr_email,
# MAGIC
# MAGIC      Users.Name as Name,
# MAGIC
# MAGIC      Users.Inactive as Inactive,
# MAGIC
# MAGIC      Users.Manager as Manager,
# MAGIC
# MAGIC   psklscp.aud_file_nm as Aud_File_Nm,
# MAGIC
# MAGIC   psklscp.Aud_Src_Sys_Id as Aud_Src_Sys_Id
# MAGIC
# MAGIC   -- job_log.Batch_Run_Id,
# MAGIC
# MAGIC   -- job_log.Job_Run_Id,
# MAGIC
# MAGIC   -- job_log.Job_Start_Date_Time
# MAGIC
# MAGIC   from
# MAGIC
# MAGIC   corp_us_lake.Corp_DD_Learning_PluralsightSkills_Content_Progress psklscp
# MAGIC
# MAGIC   left join corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightSkills_Users_Glbl Users on trim(psklscp.User_Id) = Users.User_Id
# MAGIC
# MAGIC   left join corp_us_mart.Ref_Mrt_Corp_DD_Learning_PluralsightSkills_Tags_Glbl Tags on trim(psklscp.Content_Id) = Tags.Content_Id
# MAGIC
# MAGIC   left join corp_us_mart.Ref_mrt_Corp_Phil_Date_Glbl d on to_date(cast(UNIX_TIMESTAMP(trim(psklscp.First_Activity_On), 'yyyy-MM-dd') as timestamp)) = d.date
# MAGIC
# MAGIC where 
# MAGIC CAST(SUBSTRING(Date, 1, 10) AS DATE) BETWEEN '2025-12-01' AND '2026-01-01'
# MAGIC   -- LEFT JOIN eds_us_lake_cdp.cdp_job_log job_log on job_log.Status = 'IN PROGRESS' and job_log.Batch_Run_Id =( substring_index(psklscp.aud_batch_load_wid,'-'||substring_index(psklscp.aud_batch_load_wid,'-',-1),1)) and job_log.Job_Id = (Select job_id from eds_us_lake_cdp.job_metadata where job_name = '050-CDP-CORP-DATA-DIGITAL-LEARNING-PLURALSIGHTSKILLS-CONTENTPROGRESS-API-INGESTION-LAKE-TO-HUB'
# MAGIC
# MAGIC   -- )
# MAGIC
# MAGIC   -- WHERE cast(unix_timestamp(psklscp.aud_load_dts,'yyyy-MM-dd HH:mm:ss') as timestamp) = (SELECT MAX(cast(unix_timestamp(aud_load_dts,'yyyy-MM-dd HH:mm:ss') as timestamp)) FROM corp_us_lake.Corp_DD_Learning_PluralsightSkills_Content_Progress)
# MAGIC
# MAGIC
# MAGIC --  ) a
# MAGIC
# MAGIC  
# MAGIC
# MAGIC -- ) where rn=1

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from
# MAGIC
# MAGIC   corp_us_lake.Corp_DD_Learning_PluralsightSkills_Content_Progress 
# MAGIC   -- psklscp
# MAGIC
# MAGIC
# MAGIC   -- left join 
# MAGIC   -- corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightSkills_Users_Glbl 
# MAGIC   
# MAGIC   -- Users on trim(psklscp.User_Id) = Users.User_Id
# MAGIC   where 
# MAGIC CAST(SUBSTRING(First_Activity_On
# MAGIC , 1, 10) AS DATE) BETWEEN '2024-01-01' AND '2025-03-01'

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightSkills_Users_Glbl
# MAGIC where 
# MAGIC CAST(SUBSTRING(tet, 1, 10) AS DATE) BETWEEN '2025-12-01' AND '2026-01-01' AND CAST(SUBSTRING(tet_1, 1, 10) AS DATE) BETWEEN '2025-12-01' AND '2026-01-01' 

# COMMAND ----------

# MAGIC %sql
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,Total_Hours Hrs_Completed, Course_Label, Course_Source,Training_Date Date_of_Registration, Date_Completed,Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET from corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightSkills_Content_Progress_Glbl where CAST(SUBSTRING(Training_Date, 1, 10) AS DATE) BETWEEN '2025-12-01' AND '2026-01-01' AND CAST(SUBSTRING(Date_Completed, 1,10) AS DATE) BETWEEN '2025-12-01' AND '2026-01-01' 

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC select * from corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl where source_system like '%Pluralsight%' AND CAST(SUBSTRING(Training_Date, 1, 10) AS DATE) BETWEEN '2025-12-01' AND '2026-01-01' AND CAST(SUBSTRING(Date_Completed, 1,10) AS DATE) BETWEEN '2025-12-01' AND '2026-01-01' 

# COMMAND ----------

# Add new emails from user request
additional_emails = [
    "sanchari.basak@takeda.com", "allam.deepak.kumar@takeda.com", "dimitrios.bourakis@takeda.com", "s-jayanth.avinash@takeda.com",
    "uladzislau.neviarouski@takeda.com", "navyasree.pendyala@takeda.com", "Princemon.Rajendran@takeda.com", "sowmyashree.shivaprakash@takeda.com",
    "vishnu-tejaswini.dhupatrezakeda.com", "carlos.anaya@takeda.com", "jose-carlos.cardoso@takeda.com", "luis-alberto.chavez@takeda.com",
    "javier.chavez@takeda.com", "alberto.cortes@takeda.com", "armando.diegoperez@takeda.com", "juan-carlos.espinosa@takeda.com",
    "diego.esquiv@l@takeda.com", "jesus.gomez1@takeda.com", "karen-joanna.guerrero@takeda.com", "angel-david.hernandez@takeda.com",
    "nevil-omar.leon@take.comom", "jose-francisco.paunero@takeda.com", "jonathan.perez@takeda.com", "luistaker.rivera@takeda.com",
    "edgar.rivera@takeda.com", "jose-antonio.torres@takeda.com", "isaac-daniel.villascan@takeda.com", "veronica.alonso@takeda.com",
    "kaitl.l.ambrogio@takeda.com", "rah.lathullah.b@takeda.com", "oscar-david.caballero@takeda.com", "barbara.camacho-ruedas@takeda.com",
    "stephanie.farnworth@takeda.com", "eliska.furtkevicova@takeda.com", "elizabeth.garcia@takeda.com", "marek.hitka@takeda.com",
    "priyanka.jain1@takeda.com", "ermis.makis@takeda.com", "alexandra.rummerova@takeda.com", "julio.villarreal@takeda.com",
    "rahul.nair1@takeda.com", "sumit.sarkar@takeda.com", "jaroslav.sidor@takeda.com", "ales.smolka@takeda.com",
    "Lizeth.Angulo@takeda.com", "alexandra.badurova@takeda.com", "maria.barradas@takeda.com", "martin.bosko@takeda.com",
    "maria-iine.cardona@takeda.com", "andrea.chavero@takeda.com", "andrea.chrappa@takeda.com", "ronita-teresa.cutinho@takeda.com",
    "sohrab.faraz@takeda.com", "francisco-jassim.gutierrez@takeda.com", "edmundo-dantes.herrera@takeda.com", "diana.korenova@takeda.com",
    "camila.lian@takeda.com", "gabriela.limas@takeda.com", "freeda.lobo@takeda.com", "stephany.martinez1@takeda.com",
    "veronika.martinkovicova@takeda.com", "paola-viridiana.mendoza@takeda.com", "sofia.mota-kovanic@takeda.com", "jonathan.nava@takeda.com",
    "montserrat.olivares@takeda.com", "aldo.ortiz@takeda.com", "rossana.prados@takeda.com", "paola.rodriguez@takeda.com",
    "diana.rusnakova@takeda.com", "martina.slaninkova@takeda.com", "ivana.terekova@takeda.com", "beatriz.tufino@takeda.com",
    "abeena.adasserykudy@takeda.com", "fendi-benito.angeles@takeda.com", "heike.bruening@takeda.com", "lavanya.devasenathipathi@takeda.com",
    "akula.divya@takeda.com", "ramaiah.guggilla@takeda.com", "chandra-shekhar.g@takeda.com", "manjunath.lnu@takeda.com",
    "Miguel-Angel.Jimenez@takeda.com", "ganapati.lnu@takeda.com", "raghvendra-m.kathavakar@takeda.com", "prajwal-praveen.kumar@takeda.com",
    "roopesh.mallesh@takeda.com", "karthik.m-s@takeda.com", "naga-sai-akhil.bezawada@takeda.com", "saswat.patra@takeda.com",
    "abhishek.pratap@takeda.com", "abhishek.pujar@takeda.com", "rajsimha-reddy.donthireddy@takeda.com", "nanda-kishore.reddy-rangaiahgari@takeda.com",
    "santhipriya.paladugu@takeda.com", "hasham.shariff@takeda.com", "pramod.sharma@takeda.com", "muni-sree-vathsa.t@takeda.com",
    "rakesh.u@takeda.com", "antonyshipin.sahayaanbumani@takeda.com", "anusha.bellamkonda@takeda.com", "bhaskar.j-v@takeda.com",
    "dinesh.reddy1@takeda.com", "durgesh.nandini@takeda.com", "sai-charan.gattu@takeda.com", "sujan.h-s@takeda.com",
    "shilpaakhs@takeda.com", "komalteja.mattupalli@takeda.com", "sanjeev-kumar.k-c@takeda.com", "rohan.londhe@takeda.com",
    "g.prathima@takeda.com", "mohana.sundar@takeda.com", "dhinesh-mani.radhakrishnan@takeda.com", "riya.ghosh@takeda.com",
    "harjinder.singh-naggi@takeda.com", "filip.spes@takeda.com", "swetha.swathanthran@takeda.com", "dilipkumar.t-m@takeda.com",
    "iris.bardel-kahr@takeda.com", "Daniel.Bonesi@takeda.com", "phelim.caffrey@takeda.com", "Yogesh.Devare@zydustakeda.com",
    "thomas.eibl@takeda.com", "Jan-Hendrik.Erdmann@takeda.com", "Radoslaw.Falecikowski@takeda.com", "Ivan.Fonseca@takeda.com",
    "Robert.Gundlach@takeda.com", "Angela.kennedy@takeda.com", "jana-katherina.kroeger@takeda.com", "Alexander.Molokov@takeda.com",
    "carl.murphy@takeda.com", "Edward.Reilly@takeda.com", "donnamarie.ryan@takeda.com", "rachel.torreggiani@takeda.com",
    "tomas.brnak@takeda.com", "divya.d-s@takeda.com", "tanya.das@takeda.com", "ramarao.gogineni@takeda.com", "rupmala.jha@takeda.com",
    "sharin.khan@takeda.com", "khushboo.pareek1@takeda.com", "shammy.pathak@takeda.com", "aashish.prashant@takeda.com",
    "supriya.singh1@takeda.com", "pranshu.tandan@takeda.com", "shiv.yadav@takeda.com", "alexia.hernandez@takeda.com",
    "rosalia.martinez-carreno@takeda.com", "raul.martinez@takeda.com", "alan.ramirez-lever@takeda.com", "lizette.rodriguez@takeda.com",
    "magali.san-juan@takeda.com", "noe.san-juan@takeda.com", "guillermo.sanchez2@takeda.com", "vishal-ravi.bashetti@takeda.com",
    "jagadesh.boddu@takeda.com", "manikanta-swamy.joka-svdn@takeda.com", "magenapan.v@takeda.com", "tribhuvan.r-m@takeda.com",
    "srilatha.g@takeda.com", "matus.bokor@takeda.com", "patel.charan-reddy@takeda.com", "James.Dinniss@takeda.com",
    "divakar-reddy.kalluru@takeda.com", "Marcin.Dziuda@takeda.com", "David.Formston@takeda.com", "Patrick.Meessen@takeda.com",
    "philipp.orschel@takeda.com", "Alessandro.Picco@takeda.com", "Chiara.Pieri@takeda.com", "beata.tovt@takeda.com",
    "tadashi.tsukamoto@takeda.com", "carlos.aguirre2@takeda.com", "adriana.canseco@takeda.com", "omar-alejandro.llanes@takeda.com",
    "diana-karen.torres@takeda.com", "raul.damian@takeda.com", "ivan.anguiano@takeda.com", "bryan-guillermo.ballesteros@takeda.com",
    "ruben-enrique.bobadilla@takeda.com", "daniel.carmona@takeda.com", "francisco.carro@takeda.com","ithiana.ceron-martinez@takeda.com",
    "francisco-jose.flores@takeda.com", "abraham.gandaria@takeda.com", "leonardo.gonzalez@takeda.com", "dante.gutierrez-granados@takeda.com",
    "yael.hernandez@takeda.com", "mariana-lara.villamar@takeda.com", "alealndro-fidel.lopez@takeda.com", "Cesar-Sidartha.Lopez@takeda.com",
    "adrian.martinez1@takeda.com", "diego.olvera@takeda.com", "miguel-angel.rios@takeda.com", "jefri-romey.ruiz@takeda.com",
    "diosel-enid.sanchez@takeda.com", "maria-elena.sotelo@takeda.com", "diego-emmanuel.suarez@takeda.com", "sowmika.andavarpu@takeda.com",
    "pavla.bernadicova@takeda.com", "monikongkana.bharadwaj@takeda.com", "rohan.dutta@takeda.com", "barbora.fuzesiova@takeda.com",
    "pavithra.hari@takeda.com", "renata.hrusecka@takeda.com", "mohammad.ismail@takeda.com", "keerthi.annavarapu@takeda.com",
    "jagdish.mane@takeda.com", "Jean.Marinoff@takeda.com", "shruti.mitra@takeda.com", "nikoletta.molnar@takeda.com",
    "hirokazu.niwa@takeda.com", "kalluraya.pallavi@takeda.com", "suhasini.patil@takeda.com", "cynthia-iliana.pena@takeda.com",
    "pavithra.ponraj@takeda.com", "vaishali.rana@takeda.com", "avinash.rathod@takeda.com", "Yared.Abebe@takeda.com",
    "Alyssa.Ambroise@Takeda.com", "Cindi.Barrett@Takeda.com", "leslie.baughman@takeda.com", "alta.bazile@takeda.com",
    "holli.bomar@takeda.com", "pj.brown@takeda.com", "fernanda.campbell@takeda.com", "anderson.carobressi@takeda.com",
    "april.berry@takeda.com", "francine.chatterton@takeda.com", "Kai.Chen@takeda.com", "Elena.Cheremukhina@takeda.com",
    "nina.choun@takeda.com", "karen.ciampa@takeda.com", "carolyn.cihak@takeda.com", "shawna.colarullo@takeda.com",
    "sandra.creamer@takeda.com", "melissa.downie@takeda.com", "julianne.foley@takeda.com", "liam.fraser@takeda.com",
    "loretta.fritts@takeda.com", "gloria.gamba@takeda.com", "dawn.gill@takeda.com", "angela.giovine@takeda.com",
    "justyna.gronek@takeda.com", "emily.guo@takeda.com", "bonnie.gusciara@takeda.com", "Samuel.Hayden@takeda.com",
    "AnnMarie.Hayes@takeda.com", "Christopher.Horton@Takeda.com", "charlotte.houessinon@takeda.com", "caitlin.jackson@takeda.com",
    "corinne.janoska@takeda.com", "ryan.johnson2@takeda.com", "Chris.Juran@takeda.com", "urte.jurcikonyte@takeda.com",
    "anna.kalinowska@takeda.com", "susan.kaplan@takeda.com", "valerie.mcmullen@takeda.com", "elizabeth.kearney@takeda.com",
    "david.kisakye@takeda.com", "vanessa.krempa@takeda.com", "miroslawa.kucinska@takeda.com", "ELISA.MAIOLATESI@takeda.com",
    "tetiana.protsenko@takeda.com", "caroline.mcglynn@takeda.com", "emily.monaco@takeda.com", "shanna.morin@takeda.com",
    "Donna.Morris@takeda.com", "stacy.mosko@takeda.com", "jacqueline.munoz@takeda.com", "jennifer.murphy2@takeda.com",
    "Carlos.Neri@takeda.com", "carol.nielsen@takeda.com", "pamela.padian@takeda.com", "harvey.pena@takeda.com",
    "stephanie.phillips@takeda.com", "tina.pierce@takeda.com", "Yvette.Pitl@takeda.com", "natalia.plich@takeda.com",
    "kristin.prescott@takeda.com", "Nadja.Raesch@takeda.com", "daynah.leblanc@takeda.com", "mohammed.ridha@takeda.com",
    "adnan.rizvanbegovic@takeda.com", "alison.rose@takeda.com", "lorraine.scott@takeda.com", "rich.small@takeda.com",
    "brenda.talucci@takeda.com", "elizabeth.terek@takeda.com", "Stephanie.Terrizzi@takeda.com", "nami.vanyo@takeda.com",
    "holly.vaughn@takeda.com", "josie.vella@takeda.com", "robert.ventresco@takeda.com", "heather.wedlake@takeda.com",
    "sarah.wieling@takeda.com", "natalia.wlodarczyk@takeda.com", "Anna.Michalak@takeda.com", "satwik.behera@takeda.com",
    "nagasravya.beram@takeda.com", "beatriz.carramolino-arranz@takeda.com", "gagan.dilliwar@takeda.com", "ronald.hubbard@takeda.com",
    "virbhadra.inde@takeda.com", "jacob.sachu@takeda.com", "tomas.jucha@takeda.com", "kamil.kafunek@takeda.com",
    "boris.kracalik@takeda.com", "anupam.kumar@takeda.com", "daryna.lukianenko@takeda.com", "nagamani.m-p@takeda.com",
    "kseniia.malanka@takeda.com", "amarendra.mishra@takeda.com", "Patrick.Oelhaf@takeda.com", "sharmila.pallipati@takeda.com",
    "upasana.pani@takeda.com", "suchitra.paricha@takeda.com", "madhuchandran.r@takeda.com", "subhathra.ramalingam@takeda.com",
    "chaitanya.s@takeda.com", "vineet.singh1@takeda.com", "vinoba.t@takeda.com", "kishore-kumar.veeramani@takeda.com",
    "abhishek.verma2@takeda.com", "anula.aboobacker@takeda.com", "ashley.alvarez@takeda.com", "yuko.barnaby@takeda.com",
    "amanda.bohnenstingl@takeda.com", "Robert.Bonin@takeda.com", "noreen.buckley@takeda.com", "Claudia.Caban@takeda.com",
    "jason.cannon@takeda.com", "mariela.castillo@takeda.com", "abhijit.chakladar@takeda.com", "Jinine.Chen@Takeda.com",
    "lena.chugunow@takeda.com", "sharon.cotnam@takeda.com", "angela.cutrone@takeda.com", "Jessica.De-Vos@takeda.com",
    "jacob.dolman@takeda.com", "Andrew.Ferguson@takeda.com", "leaignens@takeda.com", "hamilton.gilbert@takeda.com",
    "al.granada1@takeda.com", "ann.grogan@takeda.com", "gina.guerrero@takeda.com", "judit.guillen@takeda.com",
    "kerry.hartman@takeda.com", "christopher.hitt@takeda.com", "corinne.huor@takeda.com", "corey.hurley@takeda.com",
    "srinivas.karempudi@takeda.com", "matus.katrinak@takeda.com", "julie.kenney@takeda.com", "Andrea.Kolligian@takeda.com",
    "nelly.kwakye@takeda.com", "andrew.lapointe@takeda.com", "michele.lobina@takeda.com", "jyoti.lokre@takeda.com",
    "Justin.Long@takeda.com", "cody.lucky@takeda.com", "anirban.majumder@takeda.com", "christopher.markos@takeda.com",
    "renee.martinez@takeda.com", "victoria.flagg-durkin@takeda.com", "amy.mcclatchy@takeda.com", "Krista.McKee@Takeda.com",
    "brandon.meuchel@takeda.com", "Diana.Montano@Takeda.com", "susan.morency@takeda.com", "michelle.murphy1@takeda.com",
    "rebecca.murphy1@taanaa.com", "marci.murray@takeda.com", "eyrusalem.nega@takeda.com", "christine.neumar@takeda.com",
    "ana.nguyen@takeda.com", "philipp.nietlispach@takeda.com", "shelley.oconnell@takeda.com", "Dana.Olson@takeda.com",
    "ashley.owenhill@takeda.com", "Martin.Paton@Takeda.com", "ineza.pletty@takeda.com", "nahathai.rainville@takeda.com",
    "nicole.sakowitz@takeda.com", "jasmine.sanchez1@takeda.com", "gilmaris.santana@takeda.com", "marcelino.santos@takeda.com",
    "diane.scaffidi@takeda.com", "shreyas.s@takeda.com", "sangeeta.shah@takeda.com", "yoshika.sherring@takeda.com",
    "Olena.Sikorska@takeda.com", "shakthi.singh@takeda.com", "lubov.sovalov@takeda.com", "Peter.Stoessel@takeda.com",
    "lora.temple@takeda.com", "petra.tockner@takeda.com", "Christian.Tolentino@Takeda.anc", "Nidhi.Trivedi@takeda.com",
    "avani.upadhyay@takeda.com", "diana.vazquez@takeda.com", "sheila.westmoreland@takeda.com", "peter-j.wong@takeda.com",
    "kristen.zablocki@takeda.com", "lubos.baca@takeda.com", "odaniel.hros@takeda.com", "sarka.katumincova@takeda.com",
    "vijay.khairnar@takeda.com", "juraj.krivda@takeda.com", "sampat.kumar@takeda.com", "dominika.laukova@takeda.com",
    "tatiana.micudova@takeda.com", "simona.mikle@takeda.com", "petronela.mikova@takeda.com", "ema.muchova@takeda.com",
    "lukas.nano@takeda.com", "david.oros@takeda.com", "robert.pipich@takeda.com", "martin.podplesky@takeda.com",
    "juraj.prerovsky@takeda.com", "tomas.remak@takeda.com", "roman.smatana@takeda.com", "antonios.stamatelatos@takeda.com",
    "juraj.svanda@takeda.com", "radoslav.terezka@takeda.com", "barbora.lofaj@takeda.com", "rajiv.kumar1@takeda.com",
    "shivakumar.m@takeda.com", "queency.mittal@takeda.com", "tushar.natarajan@takeda.com", "sharad.prakash@takeda.com",
    "chaitanya.shivhare1@takeda.com", "yoko.akizawa@takeda.com", "saeed.babaeizadeh@takeda.com", "Hila.Bahar@takeda.com",
    "anabela.baloghova@takeda.com", "fernanda.barreira@takeda.com", "m.bhupathy@takeda.com", "eric.bohne@takeda.com",
    "heidi.boyda@takeda.com", "marc.bramlett@takeda.com", "michael.brown@takeda.com", "ulrich.bruggemann@takeda.com",
    "donna.caranto@takeda.com", "jennifer.cardella@takeda.com", "nanci.colby@takeda.com", "michele.corlett@takeda.com",
    "Ronald.Cotter@Takeda.com", "christie.dame@takeda.com", "carmen.danielson@takeda.com", "david.eshelman@takeda.com",
    "mike.fede@takeda.com", "andrea.fee@takeda.com", "terra.finderson@takeda.com", "Peter.Galik@takeda.com",
    "isabelle.garon@takeda.com", "rebekah.gorney@takeda.com", "Jesse.Gray@Takeda.com", "cyndi.gregory@takeda.com",
    "burak.gulen@takeda.com", "roz.hare@takeda.com", "catherine.heinzinger-fratino@takeda.com", "viki.herring@takeda.com",
    "elisa.hong@takeda.com", "Mojgan.Hossein-Nia@takeda.com", "gaurang.jani@takeda.com", "shiva.kalinga@takeda.com",
    "emily.karlie@takeda.com", "Tim.Kayser@Takeda.com", "kristin.kemper@takeda.com", "nathalie.khalil@takeda.com",
    "andrea.koenigsberg@takeda.com", "aleks.lang@takeda.com", "andrew.lanier@takeda.com", "adam.levithan@takeda.com",
    "jing.li1@takeda.com", "Nancy.Luna@takeda.com", "Kate.Lynch@Takeda.com", "sarah.matuszczak@takeda.com",
    "sibel.mccormick@takeda.com", "lynn.mei@takeda.com", "douglas.meyer@takeda.com", "christina.mossey@takeda.com",
    "dario.motti@takeda.com", "bri.murphy1@takeda.com", "joshua.ndyaija@takeda.com", "vesna.nesic@takeda.com",
    "xiomara.otero@takeda.com", "cheryl.patterson-munroe1@takeda.com", "lucy.pecoraro@takeda.com", "paul.pittore@takeda.com",
    "vilashini.rajaratnam@takeda.com", "sabine.remick@takeda.com", "kara.riemenschneider@takeda.com", "john.roach-guinn@takeda.com",
    "cecilia.rudd@takeda.com", "catherine.shetzline@takeda.com", "may.sy@takeda.com", "elizabeth.teegan@takeda.com",
    "ailene.rivas@takeda.com", "Michelle.Vallei@takeda.com", "lisi.wang@takeda.com", "elizabeth.welsh@takeda.com",
    "xin.xu2@takeda.com", "catherine.xue@takeda.com", "chuan-yi.yap@takeda.com", "nario.young@takeda.com",
    "madeline.brisotti@takeda.com", "reka.jesenska@takeda.com", "hector.agosto@takeda.com", "juanma.alvarez@takeda.com",
    "daniel.asrat@takeda.com", "sarah.barden@takeda.com", "Heather.Barsalou@Takeda.com", "amelie.beauvais-gascon@takeda.com",
    "lindsay.bender@takeda.com", "SaraTong.Benyamini@Takeda.com", "diane.blais@takeda.com", "kate.booher@takeda.com",
    "chuck.bourgeois@takeda.com", "caitlin.breakey@takeda.com", "beth.bronstein@takeda.com", "anna.brooks@takeda.com",
    "brian.brundidge@takeda.com", "victoria.cabuhat@takeda.com", "debra.cahn@takeda.com", "helen.canetta@takeda.com",
    "susan.carr@takeda.com", "hadassah.castaneda@takeda.com", "holly.clifford@takeda.com", "cassy.cortez@takeda.com",
    "John.a.Craft@takeda.com", "darlene.cuker@takeda.com", "ashwin.dcunha@takeda.com", "beth.dean@takeda.com",
    "mike.dear@takeda.com", "mia.demichele@takeda.com", "kaneesha.dennis@takeda.com", "ani.dersarkissian@takeda.com",
    "alessandro.di-caro@takeda.com", "ramiro.diaz@takeda.com", "madison.dickson@takeda.com", "daniel.dlugos@takeda.com",
    "jennifer.douglas1@takeda.com", "heather.dow@takeda.com", "richard.dunne@takeda.com", "dave.dye@takeda.com",
    "suzanne.evans@takeda.com", "meagan.faas@takeda.com", "roxana.farjadi@takeda.com", "Renda.Ferrari@takeda.com",
    "tracey.filzen@takeda.com", "erica.freiman@takeda.com", "joseph.fry@takeda.com", "jennifer.galasso@takeda.com",
    "suzanne.gangi@takeda.com", "kayla.grambort@takeda.com", "lilia.griffin@takeda.com", "melissa.griffin1@takeda.com",
    "jeff.guertin@takeda.com", "greg.hackbart@takeda.com", "Ashley.Hardin@Takeda.com", "hugh.hardman@takeda.com",
    "suchismita.hazarika@takeda.com", "theresa.helger@takeda.com", "rachelle.higgins@takeda.com", "amy.howard1@takeda.com",
    "Delaine.Iverson@takeda.com", "shefali.jobanputra@takeda.com", "Jeffrey.Jorgensen@takeda.com", "lavina.khan@takeda.com",
    "arpana.khatri@takeda.com", "jennifer.kilbury@takeda.com", "jacob.king@takeda.com", "amitava.kundu@takeda.com",
    "gerson.lagos@takeda.com", "stephen.lamb@takeda.com", "francesco.lavecchia@takeda.com", "devin.lebsack@takeda.com",
    "regina.lemus@takeda.com", "tricia.lenhart@takeda.com", "norma.leyva@takeda.com", "ying.li@takeda.com",
    "ringo.lin@takeda.com", "sharon.macdonald@takeda.com", "donna.magana@takeda.com", "mala.mani@takeda.com",
    "jennifer.mares@takeda.com", "laura.mark@takeda.com", "lee.martin@takeda.com", "ray.mazzoleni@takeda.com",
    "pamella.mcdonald@takeda.com", "joshua.moreaux@takeda.com", "Patrick.ndukwe@takeda.com", "neal.niswonger@takeda.com",
    "daniel.novaestepan@takeda.com", "alexia.nunez@takeda.com", "hugh.oconnor@takeda.com", "rosi.odulio@takeda.com",
    "nihal.okan@takeda.com", "janelle.olsen@takeda.com", "takashi.ouchi@takeda.com", "keith.parker@takeda.com",
    "michael.paull1@takeda.com", "alejandro.perry@takeda.com", "mark.publico@takeda.com", "mercyanne.publico@takeda.com",
    "wendy.qiao@takeda.com", "lee.rammage@takeda.com", "sandra.riveros@takeda.com", "bertha.rodriguez@takeda.com",
    "David.Rogovitz@takeda.com", "Sylvia.Rubi-Velez@takeda.com", "natalie.salaam@takeda.com", "daniel.schauer@takeda.com",
    "josephine.see@takeda.com", "drishti.shah@takeda.com", "clare.shawcross@takeda.com", "Jolene.Shelp@takeda.com",
    "vivian.shen@takeda.com", "PETER.SIEM@TAKEDA.COM", "carol.singh@takeda.com", "sansi.sussman@takeda.com",
    "kristy.szretter@takeda.com", "victor.taubinger@takeda.com", "susan.termini@takeda.com", "Virginia.Thomas@takeda.com",
    "april.thormahlen@takeda.com", "randy.tipton@takeda.com", "khushbu.trivedi@takeda.com", "julie.tynan@takeda.com",
    "shiva.vaswani@takeda.com", "luiz.vieira@takeda.com", "janet.wallace@takeda.com", "randall.warren@takeda.com",
    "ronna.weaver@takeda.com", "kayla.weaver@takeda.com", "shari.weiss@takeda.com", "fran.young@takeda.com",
    "Imran.Zaman@takeda.com", "carol.zimmer@takeda.com", "carolyn.adams@takeda.com", "Madhuri.Akella@Takeda.com",
    "helin.alagoz@takeda.com", "rashad.alkurdi@takeda.com", "Nuredin.Ametov@takeda.com", "karen.andrews@takeda.com",
    "stephany.asare@takeda.com", "Juan.Asbun@takeda.com", "alemseged-ayele.asfaw@takeda.com", "cedric.assaouloff@takeda.com",
    "kelly.baker@takeda.com", "viktor.barczi@takeda.com", "erick.beardsley@takeda.com", "erin.beauregard@takeda.com",
    "martin.benes@takeda.com", "Michele.Bentley2@takeda.com", "branislav.berec@takeda.com", "zdenek.berger@takeda.com",
    "Rainer.Blum@takeda.com", "milena.bohacek@takeda.com", "katie.boyle@takeda.com", "nicole.broussard@takeda.com",
    "lara.brum@takeda.com", "larry.burris@takeda.com", "tom.cahill@takeda.com", "yunliang.cai@takeda.com",
    "raven.card@takeda.com", 
    "alexandra.cottin@takeda.com", "tara.cox@takeda.com", "rebecca.cox@takeda.com", "dennis.crimer@takeda.com", "emil.cristian@takeda.com",
    "Nicola.Crofts@takeda.com", "sean.crowley@takeda.com", "Brendan.Cruise@takeda.com", "aliz.cser@takeda.com", "peter.csordas@takeda.com",
    "Alessandro.Cuccioletta@takeda.com", "joanna.cwik@takeda.com", "Blazej.Cygrymus@takeda.com", "anna.czajka1@takeda.com", "giovanni.dannunzio1@takeda.com",
    "Rocco.DAmbrosio@takeda.com", "marta.dabska@takeda.com", "Daniel.Dallinger@takeda.com", "Terry.Daly@takeda.com", "bradley.dam@takeda.com",
    "yariatou.dambel@takeda.com", "sowmya.damodaran@takeda.com", "olga.daniel-warchulska@takeda.com", "marilou.darrius@takeda.com", "daria.dashina@takeda.com",
    "nalin.dave@takeda.com", "niloofar.davoodi@takeda.com", "douglas.campos@takeda.com", "Isabel.de-Castro@takeda.com", "Paula.de-Jesus@takeda.com",
    "Kathy.De-Lobel@takeda.com", "Naomi.De-Roo@takeda.com", "pawel.debski@takeda.com", "herve-joel.defeu-soufo@takeda.com", "chiara.delia@takeda.com",
    "andrzej.dembowski@takeda.com", "iryna.demchuk@takeda.com", "artemis.denekos@takeda.com", "marchello.denton@takeda.com", "yves.deschamps@takeda.com",
    "angelo.dessi@takeda.com", "corina.deubelbeiss@takeda.com", "madeline.brisotti@takeda.com", "darren.devlin@takeda.com", "sanjay.dey@takeda.com",
    "michele.di-candia@takeda.com", "gonzalo.di-ciancia@takeda.com", "mira.dinca@takeda.com", "Catalin.Dinica@takeda.com", "iwona.dobrowolska@takeda.com",
    "alexandra.doe@takeda.com", "ingrid.dohme@takeda.com", "christopher.dolan@takeda.com", "Marcelina.Domagalska@takeda.com", "Mark.Donlon@takeda.com",
    "kathleen.donohoe@takeda.com", "Anne-Claire.Donze@takeda.com", "umesh.doobaree@takeda.com", "faeze.dorchei@takeda.com", "orla.doyle@takeda.com",
    "emmanuelle.drezet@takeda.com", "mark.drinan@takeda.com", "Olga.Drozdova@takeda.com", "ewelina.drygulska@takeda.com", "Dolcy.Dsouza@takeda.com",
    "alena.dubovcova@takeda.com", "martin.duffala@takeda.com", "raphael.dufour@takeda.com", "fabrice.dumans@takeda.com", "alain.dumont@takeda.com",
    "marina.dunn@takeda.com", "christine.duprat@takeda.com", "pawel.dyguda@takeda.com", "Maciej.Dyjaczynski@takeda.com", "waldemar.dziedzic@takeda.com",
    "maja.dzioba@takeda.com", "kenneth.edelson@takeda.com", "martin.egan@takeda.com", "Stefanie.Ehrhardt@takeda.com", "Monica.Eiland@takeda.com",
    "helen.eivers@takeda.com", "diana.engels@takeda.com", "simon.enoch@takeda.com", "wolfhard.erdlenbruch@takeda.com", "alex.ernihold@takeda.com",
    "christian.ertl@takeda.com", "sini.eskola@takeda.com", "Susanne.Esser@takeda.com", "Ian.Esterhuizen@takeda.com", "Darragh.Farrell@takeda.com",
    "andrea.fee@takeda.com", "britt.fehmer@takeda.com", "David.Feldman@takeda.com", "Andrew.Ferguson@takeda.com", "blanca.fernandezcatalan@takeda.com",
    "luis.martins@takeda.com", "marika.fesani@takeda.com", "michelle.files@takeda.com", "chadd.fisher@takeda.com", "Keith.Fitzpatrick@takeda.com",
    "conor.fitzpatrick@takeda.com", "Darryl.Flint@takeda.com", "donna.flood@takeda.com", "john.ford@takeda.com", "damien.formaglio@takeda.com",
    "bernard.francon@takeda.com", "Kathleen.Frappier@Takeda.com", "conor.freeman@takeda.com", "patrick.freiburghaus@takeda.com", "nadja.friesen@takeda.com",
    "anita.froeschl@takeda.com", "Michel.Froment@takeda.com", "joanna.frontczak@takeda.com", "NICOLA.FROST@TAKEDA.COM", "sabine.fuchs-telka@takeda.com",
    "roman.gaborik@takeda.com", "manuela.gabrielli@takeda.com", "noga.gadir-david@takeda.com", "avani.gajjar@takeda.com", "anderson.gakundi@takeda.com",
    "tibor.galambos@takeda.com", "michal.galamon@takeda.com", "ida.galarza@takeda.com", "helen.gallagher@takeda.com", "Amy.Galvin@takeda.com",
    "martin.gansterer@takeda.com", "elvis.garcia@takeda.com", "Sergio.Garrido@takeda.com", "kelly.gasser-matos@takeda.com", "john.gavin@takeda.com",
    "efstathios.gavrielatos@takeda.com", "morenikeji.gbadamosi@takeda.com", "peter.gelinger@takeda.com", "marie-odile.gerhards@takeda.com", "jesus.gil@takeda.com",
    "dawn.gill@takeda.com", "heleen.gillon@takeda.com", "angela.giovine@takeda.com", "gerald.glaise@takeda.com", "addison.gloor@takeda.com",
    "karolina.goczal@takeda.com", "daniel.gomez@takeda.com", "eric.gomolka@takeda.com", "martina.kulichova@takeda.com", "annica.grandelius@takeda.com",
    "anthony.grant@takeda.com", "esther.greaves@takeda.com", "Nicola.Greenway@takeda.com", "Imke.Gregersen@takeda.com", "fiona.gribben@takeda.com",
    "Delia-Griffiths.Hansen@takeda.com", "peter.griger@takeda.com", "Szymon.Grodecki@takeda.com", "ann.grogan@takeda.com", "agnieszka.gromko@takeda.com",
    "justyna.gronek@takeda.com", "dorothea.grosse-kreul@takeda.com", "iris.gruber@takeda.com"
]

from pyspark.sql.functions import lower, col
# 
emails_set = set([e.lower() for e in emails if e and '@' in e])


wday = spark.sql("""
    SELECT 
        eml_prmry_wrk as Email, 
        empl_id AS Employee_ID, 
        tet AS TET, 
        tet_1 AS TET_1, 
        tet_2 AS TET_2, 
        wrker_typ, 
        term_dt, 
        actv_trm
    FROM corp_us_mart.ref_worker_data_edb_glbl
""").filter(
    lower(col("eml_prmry_wrk")).isin(list(emails_set))
)

wday = wday.toPandas()
display(wday)

# COMMAND ----------

db_Q1_FY2025_linkedin = spark.sql("""
SELECT 
    Email,
    empl_id AS Employee_ID,
    tet AS TET,
    tet_1 AS TET_1,
    tet_2 AS TET_2,
    Source_System,
    Course_Name AS Session_Name,
    Training_Date AS Start_Date,
    Date_Completed AS End_Date,
    Percentage_Complete,
    wrker_typ,
    term_dt,
    actv_trm,
    Data_And_Digital_Flag
FROM 
    corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl
WHERE
    Source_System IN ('LinkedInLearning') --exlude these data sources that we are adding manually , 'QuickHelpVideos', 'QuickHelpPollAssessment', 'QuickHelpPDF', 'QuickHelpevent', 'QuickHelpGradeAssessment', 'QuickHelpHTML', 'QuickHelpEmbeddedVideo', 'QuickHelpGradedAssessment'

    AND Percentage_Complete = 100
    AND CAST(SUBSTRING(Training_Date, 1, 10) AS DATE) = '2026-08-30'
    AND CAST(SUBSTRING(Date_Completed, 1,10) AS DATE) = '2025-08-30'
    AND wrker_typ = 'Employee'

    """)

# Convert to pandas DataFrame
db_Q1_FY2025_linkedin = db_Q1_FY2025_linkedin.toPandas()

#Hard code sources system and PCT complete as this has already been filtered on 
##cvent_may_2025['Percentage_Complete'] = "100"

display(db_Q1_FY2025_linkedin)
len(db_Q1_FY2025_linkedin)

# COMMAND ----------

# MAGIC %md
# MAGIC **# **Read the records based on the period in process****

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VIEW corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl (
# MAGIC   Source_system,
# MAGIC   Email,
# MAGIC   Course_Name,
# MAGIC   Course_Number,
# MAGIC   Training_Date,
# MAGIC   Content_Duration_Hrs,
# MAGIC   Hrs_Completed,
# MAGIC   Course_Label,
# MAGIC   Course_Source,
# MAGIC   Date_of_Registration,
# MAGIC   Date_Completed,
# MAGIC   Status,
# MAGIC   Percentage_Complete,
# MAGIC   Data_And_Digital_Topic,
# MAGIC   Data_And_Digital_Flag,
# MAGIC   calendar_quarter,
# MAGIC   Fiscal_Year,
# MAGIC   Fiscal_Quarter,
# MAGIC   Fiscal_Quarter_StartDate,
# MAGIC   Calendar_Year,
# MAGIC   Calendar_Month,
# MAGIC   empl_id,
# MAGIC   on_leave,
# MAGIC   worker,
# MAGIC   actv_trm,
# MAGIC   sprvsry_org,
# MAGIC   job_titl,
# MAGIC   bsnss_titl,
# MAGIC   job_profl,
# MAGIC   job_fmly,
# MAGIC   wrker_typ,
# MAGIC   nbr_of_drct_rprt,
# MAGIC   orig_hrd_dt,
# MAGIC   cntns_srvc_dt,
# MAGIC   len_of_srvc_in_yr_frm_cntns_srvc_dt,
# MAGIC   term_dt,
# MAGIC   eml_prmry_wrk,
# MAGIC   locon,
# MAGIC   locon_typ,
# MAGIC   cntry_reg,
# MAGIC   cntry,
# MAGIC   tet,
# MAGIC   tet_1,
# MAGIC   tet_2,
# MAGIC   tet_3,
# MAGIC   tet_4,
# MAGIC   tet_5,
# MAGIC   tet_3_mngr,
# MAGIC   tet_3_mngr_email,
# MAGIC   tet_4_mngr,
# MAGIC   tet_4_mngr_email,
# MAGIC   tet_5_mngr,
# MAGIC   tet_5_mngr_email,
# MAGIC   Name,
# MAGIC   Inactive,
# MAGIC   Manager,
# MAGIC   BU_Function)
# MAGIC AS (
# MAGIC select Aud_Src_Sys_Id Source_system,Email,Course_Name,Course_Number,  Training_Date, case when (Duration_Hrs<>0 and Duration_Hrs is not null and Percentage_Complete<>0 and Percentage_Complete is not null) then cast((Duration_Hrs*100)/Percentage_Complete as decimal(10,2)) else 0 end Content_Duration_Hrs, Duration_Hrs Hrs_Completed,Course_Label,Course_Source,Date_of_Registration,Date_Completed,  Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_ACloudGuru_Glbl
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date, Duration_Hrs Content_Duration_Hrs, case when (Duration_Hrs is not null) then Duration_Hrs else 0 end Hrs_Completed, Course_Label,Course_Source,Date_of_Registration,Date_Completed, Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_Glbl where Email is not null and Aud_Cur_Ind ='Y'
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name,Course_Number,  Training_Date, Duration_Hrs Content_Duration_Hrs, 0 Hrs_Completed,Course_Label,Course_Source,Date_of_Registration,  Date_Completed, Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_ExecOnline_Glbl
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name_English,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs, Hrs_Completed,Course_Label,Course_Source,Date_of_Registration, Completed_At Date_Completed, Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_LinkedInLearning_ActivityReports_Glbl where upper(trim(Content_type)) <> upper(trim('VIDEO'))
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,Total_Hours Hrs_Completed, Course_Label, Course_Source,Training_Date Date_of_Registration, Date_Completed,Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET from corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightSkills_Content_Progress_Glbl
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,Total_Hours Hrs_Completed, Course_Label, Course_Source,Training_Date Date_of_Registration, Date_Completed,Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET from corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightTQ_Content_Progress_Glbl
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,case when (Date_Completed is not null and Duration_Hrs is not null) then Duration_Hrs else 0 end Hrs_Completed, Course_Label, Course_Source,Date_of_Registration, Date_Completed,Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_QuickHelp_Glbl where lower(trim(type)) not in ('event')
# MAGIC union
# MAGIC select 'QuickHelpEvents' Aud_Src_Sys_Id,Email,Course_Name,'QHE' Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,case when (Date_Completed is not null and Duration_Hrs is not null) then Duration_Hrs else 0 end Hrs_Completed, Course_Label, Course_Source,Date_of_Registration, Date_Completed,Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_QuickHelp_Glbl where lower(trim(type)) in ('event')
# MAGIC union
# MAGIC select Aud_Src_Sys_Id,Email,Course_Name_English Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs, Hrs_Completed , Course_Label, Course_Source,Date_of_Registration, Course_first_completion_date Date_Completed, Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg else case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,case when (cntry is not null and trim(cntry)<>'') then cntry else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,Name,Inactive,Manager,TET as BU_Function from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Udemy_Glbl )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl where Source_system like '%Pluralsight%' AND CAST(SUBSTRING(Training_Date, 1, 10) AS DATE) BETWEEN '2025-12-01' AND '2026-01-01' AND CAST(SUBSTRING(Date_Completed, 1,10) AS DATE) BETWEEN '2025-12-01' AND '2026-01-01' and email is not null;
# MAGIC     -- AND wrker_typ = 'Employee'
# MAGIC
# MAGIC
# MAGIC select * from corp_us_raw.Corp_DD_Learning_PluralsightSkills_Users where CAST(SUBSTRING(Created_On, 1, 10) AS DATE) BETWEEN '2025-12-01' AND '2026-01-01' AND CAST(SUBSTRING(Created_On, 1, 10) AS DATE) BETWEEN '2025-12-01' AND '2026-01-01'

# COMMAND ----------

# MAGIC %md
# MAGIC CORP PHIL

# COMMAND ----------

db_Q1_FY2025 = spark.sql("""
SELECT 
    Email,
    empl_id AS Employee_ID,
    tet AS TET,
    tet_1 AS TET_1,
    tet_2 AS TET_2,
    Source_System,
    Course_Name AS Session_Name,
    Training_Date AS Start_Date,
    Date_Completed AS End_Date,
    Percentage_Complete,
    wrker_typ,
    term_dt,
    actv_trm,
    Data_And_Digital_Flag
FROM 
    corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl
WHERE
    --Source_System NOT IN ('LinkedInLearning') --exlude these data sources that we are adding manually , 'QuickHelpVideos', 'QuickHelpPollAssessment', 'QuickHelpPDF', 'QuickHelpevent', 'QuickHelpGradeAssessment', 'QuickHelpHTML', 'QuickHelpEmbeddedVideo', 'QuickHelpGradedAssessment'

    Percentage_Complete = 100
    AND CAST(SUBSTRING(Training_Date, 1, 10) AS DATE) BETWEEN '2025-04-01' AND '2026-02-01'
    AND CAST(SUBSTRING(Date_Completed, 1,10) AS DATE) BETWEEN '2025-04-01' AND '2026-02-01'
    AND wrker_typ = 'Employee'

    """)

# Convert to pandas DataFrame
db_Q1_FY2025 = db_Q1_FY2025.toPandas()

#Hard code sources system and PCT complete as this has already been filtered on 
##cvent_may_2025['Percentage_Complete'] = "100"

# display(db_Q1_FY2025.dropna(subset=['wrker_typ']))
len(db_Q1_FY2025)

# COMMAND ----------

# MAGIC %md
# MAGIC Format dates

# COMMAND ----------

import pandas as pd
db_Q1_FY2025['Start_Date'] = pd.to_datetime(db_Q1_FY2025['Start_Date'])
db_Q1_FY2025['End_Date'] = pd.to_datetime(db_Q1_FY2025['End_Date'])

db_Q1_FY2025['Start_Date'] = db_Q1_FY2025['Start_Date'].dt.strftime('%Y-%m-%d')
db_Q1_FY2025['End_Date'] = db_Q1_FY2025['End_Date'].dt.strftime('%Y-%m-%d')
db_Q1_FY2025['Percentage_Complete'] = db_Q1_FY2025['Percentage_Complete'].apply(lambda x: int(x))

# display(db_Q1_FY2025)

# COMMAND ----------

## Check the source system
distinct_values = db_Q1_FY2025['Source_System'].unique()
distinct_values = db_Q1_FY2025['Percentage_Complete'].unique()

print(distinct_values)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Format dates and data types before binding DF's

# COMMAND ----------

# MAGIC %md
# MAGIC ## Merge API all others data and WDAY data

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate and Export for Labeling

# COMMAND ----------

combined_df_Q1_FY2025 = db_Q1_FY2025

# COMMAND ----------

'LinkedIn Learning' 'Cvent_DigitalAcademy' 'PluralsightSkills'
 'PluralsightTQ' 'QuickHelpVideos' 'QuickHelpevent'
 'QuickHelpPollAssessment' 'QuickHelpPDF' 'QuickHelpEmbeddedVideo'
 'QuickHelpGradedAssessment' 'QuickHelpHTML' 'Udemy' 'ACloudGuru'

# COMMAND ----------

#Check sources
print(combined_df_Q1_FY2025['Source_System'].unique())
#check we only have employees
print(combined_df_Q1_FY2025['wrker_typ'].unique())

# COMMAND ----------

#Remove null worker types:
combined_df_Q1_FY2025 = combined_df_Q1_FY2025.dropna(subset=['wrker_typ'])
# display(combined_df_Q1_FY2025)


# COMMAND ----------

#Check missingness (nulls and NA's)
#Count blank rows (emtpy strings) for each column
blank_counts = combined_df_Q1_FY2025.isin(['']).sum()

#Count null values for each column
null_counts = combined_df_Q1_FY2025.isnull().sum()

#print counts for each column
for column in combined_df_Q1_FY2025.columns:
    print(f"Column '{column}': blank_counts = {blank_counts[column]}, null_counts = {null_counts[column]}")


# COMMAND ----------

# MAGIC %md
# MAGIC #### Deduplication

# COMMAND ----------

#deduplicate

combined_df_Q1_FY2025 = combined_df_Q1_FY2025.drop_duplicates()
# display(combined_df_Q1_FY2025})
len(combined_df_Q1_FY2025)


# COMMAND ----------

# MAGIC %md
# MAGIC #### Add in Registration type variable 

# COMMAND ----------

import numpy as np

#Assuming combined_df is your dataframe, mine is combined_df_Q1_FY2025
##DD&T or NonDD&T
combined_df_Q1_FY2025['Registration_Type'] = np.where(combined_df_Q1_FY2025['TET'] == "Data, Digital & Technology", "DD&T", "Non-DD&T")

# display(combined_df_Q1_FY2025)

# COMMAND ----------

#Check that filters are working properly
print(combined_df_Q1_FY2025['Percentage_Complete'].unique())
print(combined_df_Q1_FY2025['wrker_typ'].unique())
print(combined_df_Q1_FY2025['Registration_Type'].unique())

# COMMAND ----------

# Contar cuántos NA hay en la columna 'Percentage_Complete'
na_percentagecomplete = combined_df_Q1_FY2025['Percentage_Complete'].isna().sum()
print(f"NA en 'percentage': {na_percentagecomplete}")



# COMMAND ----------

# MAGIC %md
# MAGIC ### Graph Distribution of Learning Accross Platforms 
# MAGIC

# COMMAND ----------

import matplotlib.pyplot as plt

#Count the number of rows for each value of Agenda_Item_Code
agenda_item_counts = combined_df_Q1_FY2025['Source_System'].value_counts()

#create the bar graph
plt.figure(figsize = (10,6))
bars = agenda_item_counts.plot(kind= 'bar')

#Add labels and title
plt.xlabel('Source_System')
plt.ylabel('Number of Rows')
plt.title('Number of Rows by Source_System')
###plt.xticks(rotation=45)

# Ad counts on top of each bar
for bar in bars.patches:
  plt.text(bar.get_x() + bar.get_width() / 2, #x coordinate for text
           bar.get_height() + 0.5,           #y coordinate for text (slightly above the bar)
           int(bar.get_height()),
           ha = 'center', va = 'bottom')

#Display the graph
plt.show() 

# COMMAND ----------

# MAGIC %md
# MAGIC ## Export Data for labeling

# COMMAND ----------

# MAGIC %md
# MAGIC #### Create Col Active through "FY-2024"

# COMMAND ----------

import numpy as np
import pandas as pd

combined_df_Q1_FY2025['Active_At_End_Date'] = np.where(
  (combined_df_Q1_FY2025['term_dt'].isnull()) | (combined_df_Q1_FY2025['term_dt'] > pd.Timestamp('2024-12-30')), 
  True, 
  False 
)
combined_df_Q1_FY2025['term_dt'] = pd.to_datetime(combined_df_Q1_FY2025['term_dt'], format='%m/%d/%y, %I:%M %p').dt.strftime('%Y-%m-%d')

# COMMAND ----------

# MAGIC %md
# MAGIC Format dates

# COMMAND ----------

export_file = combined_df_Q1_FY2025.drop(columns=['term_dt', 'actv_trm'])
export_file['Employee_ID'] = export_file['Employee_ID'].astype(int).astype(str)
# export_file['Data_and_Digital_Flag'] = (export_file['TET'] == 'Data, Digital & Technology').astype(int)
# display(export_file)
len(export_file)

# COMMAND ----------

import re

# Remove all non-ASCII characters from 'Session_Name'
export_file['Session_Name'] = export_file['Session_Name'].str.replace(r'[^\x00-\x7F]', '', regex=True)

# Find all values in 'Session_Name' that originally contained non-ASCII characters (now cleaned)
non_ascii_digit_values = export_file.drop_duplicates(subset='Session_Name')
display(non_ascii_digit_values)

# Download as Excel file with ISO-8859-1 encoding
# non_ascii_digit_values.to_excel('/dbfs/tmp/non_ascii_digit_values.xlsx', index=False)

# COMMAND ----------

column_order = [
    'Email', 'Session_Name', 'Start_Date', 'End_Date', 'Percentage_Complete', 'Source_System',
    'Employee_ID', 'TET', 'TET_1', 'TET_2', 'wrker_typ', 'Registration_Type',
    'Active_At_End_Date', 'Data_And_Digital_Flag'
]
export_file_deduplicated = export_file.drop_duplicates()
# [export_file['Session_Name'].str.contains(r'[^\x00-\x7F]', na=False)]
export_file_deduplicated = export_file_deduplicated[column_order]
display(export_file_deduplicated)
len(export_file_deduplicated)

# COMMAND ----------

##TODO: QUITAR LUNCH y los que comiencen con número de CVENT

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SELECT * FROM corp_us_lake.Corp_DD_Learning_PluralsightSkills_Users 
# MAGIC -- ORDER BY Started_On DESC
# MAGIC -- corp_us_hub.Txn_Hub_Corp_DD_Learning_PluralsightSkills_Users_Stg_Glbl	
# MAGIC
# MAGIC TRUNCATE TABLE corp_us_hub.Txn_Hub_Corp_DD_Learning_PluralsightSkills_Users_Stg_Glbl;
# MAGIC
# MAGIC insert into corp_us_hub.Txn_Hub_Corp_DD_Learning_PluralsightSkills_Users_stg_Glbl
# MAGIC
# MAGIC Select * except (rn) from 
# MAGIC (
# MAGIC  SELECT 
# MAGIC      a.User_Id 
# MAGIC     ,a.Email 
# MAGIC     ,a.Additional_Emails
# MAGIC     ,a.First_Name 
# MAGIC     ,a.Last_Name 
# MAGIC     ,a.Started_On   
# MAGIC     ,a.Created_On 
# MAGIC     ,a.Note 
# MAGIC     ,a.Team_Names 
# MAGIC     ,a.Is_On_Account 
# MAGIC     ,a.Removed_On 
# MAGIC     ,a.Last_Login 
# MAGIC     ,a.Plan_Id 
# MAGIC     ,a.Plan_User_Id 
# MAGIC     ,a.Product_Ids 
# MAGIC  ,a.empl_id 
# MAGIC  ,a.on_leave 
# MAGIC  ,a.worker 
# MAGIC  ,a.actv_trm 
# MAGIC  ,a.sprvsry_org 
# MAGIC  ,a.job_titl 
# MAGIC  ,a.bsnss_titl 
# MAGIC  ,a.job_profl 
# MAGIC  ,a.job_fmly 
# MAGIC  ,a.wrker_typ 
# MAGIC  ,a.nbr_of_drct_rprt 
# MAGIC  ,a.orig_hrd_dt 
# MAGIC  ,a.cntns_srvc_dt 
# MAGIC  ,a.len_of_srvc_in_yr_frm_cntns_srvc_dt 
# MAGIC  ,a.term_dt 
# MAGIC  ,a.eml_prmry_wrk 
# MAGIC  ,a.locon 
# MAGIC  ,a.locon_typ 
# MAGIC  ,a.cntry_reg 
# MAGIC  ,a.cntry 
# MAGIC  ,a.tet 
# MAGIC  ,a.tet_1 
# MAGIC  ,a.tet_2 
# MAGIC  ,a.tet_3 
# MAGIC  ,a.tet_4 
# MAGIC  ,a.tet_5 
# MAGIC  ,a.tet_3_mngr 
# MAGIC  ,a.tet_3_mngr_email 
# MAGIC  ,a.tet_4_mngr 
# MAGIC  ,a.tet_4_mngr_email 
# MAGIC  ,a.tet_5_mngr 
# MAGIC  ,a.tet_5_mngr_email 
# MAGIC  ,a.Name 
# MAGIC  ,a.Inactive 
# MAGIC  ,a.Manager 
# MAGIC  
# MAGIC  ,MD5(NVL(a.User_Id,9999999)||NVL(a.Email,9999999)||NVL(a.Started_On,TO_DATE('12/31/9999','MM/dd/yyyy'))) as Unqe_Hsh_Key,
# MAGIC  
# MAGIC  MD5(NVL(a.User_Id,9999999)||NVL(a.Email,9999999)||NVL(a.Additional_Emails,9999999)||NVL(a.First_Name,9999999)||NVL(a.Last_Name,9999999)||NVL(a.Started_On,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Created_On,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Note,9999999)||NVL(a.Team_Names,9999999)||NVL(cast(a.Is_On_Account as string),9999999)||NVL(a.Removed_On,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Last_Login,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Plan_Id,9999999)||NVL(a.Plan_User_Id,9999999)||NVL(a.Product_Ids,9999999)) as Data_Hsh_Key,
# MAGIC  
# MAGIC  MD5(NVL(a.User_Id,9999999)||NVL(a.Email,9999999)||NVL(a.Started_On,TO_DATE('12/31/9999','MM/dd/yyyy'))) as Ntrl_Hsh_Key,
# MAGIC  
# MAGIC  a.Job_Start_Date_Time as Aud_Ld_Dts,
# MAGIC  'Tidal_SVC' as Aud_Ld_Usr_Id,
# MAGIC  a.batch_run_id as Aud_Ld_Btch_Id,
# MAGIC  a.job_run_id as Aud_Ld_Job_Id,
# MAGIC  a.Aud_File_Nm,
# MAGIC  'PluralsightSkills' as Aud_Src_Sys_Id,
# MAGIC  a.Job_Start_Date_Time as Aud_Upd_Dts,
# MAGIC  a.Job_Start_Date_Time as Aud_Crt_Dts,
# MAGIC  a.Job_Start_Date_Time as Aud_Eff_Dts,
# MAGIC
# MAGIC  Row_Number() Over (partition by (NVL(a.User_Id,9999999)||NVL(a.Email,9999999)||NVL(a.Started_On,TO_DATE('12/31/9999','MM/dd/yyyy'))) order by (Select 1)) rn
# MAGIC  from
# MAGIC  (
# MAGIC   select
# MAGIC   trim(psklsu.Id) as User_Id,
# MAGIC   lower(trim(psklsu.Email)) as Email,
# MAGIC   trim(psklsu.Additional_Emails) as Additional_Emails,
# MAGIC   trim(psklsu.First_Name) as First_Name,
# MAGIC   trim(psklsu.Last_Name) as Last_Name,
# MAGIC   DATE(cast(UNIX_TIMESTAMP(trim(psklsu.Started_On),'yyyy-MM-dd') as timestamp)) as Started_On,
# MAGIC   DATE(cast(UNIX_TIMESTAMP(trim(psklsu.Created_On),'yyyy-MM-dd') as timestamp)) as Created_On,
# MAGIC   trim(psklsu.Note) as Note,
# MAGIC   trim(psklsu.Team_Names) as Team_Names,
# MAGIC   cast(trim(psklsu.Is_On_Account) as boolean) as Is_On_Account,
# MAGIC   DATE(cast(UNIX_TIMESTAMP(trim(psklsu.Removed_On),'yyyy-MM-dd') as timestamp)) as Removed_On,
# MAGIC   DATE(cast(UNIX_TIMESTAMP(trim(psklsu.Last_Login),'yyyy-MM-dd') as timestamp)) as Last_Login,
# MAGIC   trim(psklsu.Plan_Id) as Plan_Id,
# MAGIC   trim(psklsu.Plan_User_Id) as Plan_User_Id,
# MAGIC   trim(psklsu.Product_Ids) as Product_Ids,
# MAGIC   wd.empl_id as empl_id,
# MAGIC   wd.on_leave as on_leave,
# MAGIC   wd.worker as worker,
# MAGIC   wd.actv_trm as actv_trm,
# MAGIC   wd.sprvsry_org as sprvsry_org,
# MAGIC   wd.job_titl as job_titl,
# MAGIC   wd.bsnss_titl as bsnss_titl,
# MAGIC   wd.job_profl as job_profl,
# MAGIC   wd.job_fmly as job_fmly,
# MAGIC   wd.wrker_typ as wrker_typ,
# MAGIC   wd.nbr_of_drct_rprt as nbr_of_drct_rprt,
# MAGIC   wd.orig_hrd_dt as orig_hrd_dt,
# MAGIC   wd.cntns_srvc_dt as cntns_srvc_dt,
# MAGIC   wd.len_of_srvc_in_yr_frm_cntns_srvc_dt as len_of_srvc_in_yr_frm_cntns_srvc_dt,
# MAGIC   wd.term_dt as term_dt,
# MAGIC   wd.eml_prmry_wrk as eml_prmry_wrk,
# MAGIC   wd.locon as locon,
# MAGIC   wd.locon_typ as locon_typ,
# MAGIC   wd.cntry_reg as cntry_reg,
# MAGIC   wd.cntry as cntry,
# MAGIC   wd.tet as tet,
# MAGIC   wd.tet_1 as tet_1,
# MAGIC   wd.tet_2 as tet_2,
# MAGIC   wd.tet_3 as tet_3,
# MAGIC   wd.tet_4 as tet_4,
# MAGIC   wd.tet_5 as tet_5,
# MAGIC   wd.tet_3_mngr as tet_3_mngr,
# MAGIC   wd.tet_3_mngr_email as tet_3_mngr_email,
# MAGIC   wd.tet_4_mngr as tet_4_mngr,
# MAGIC   wd.tet_4_mngr_email as tet_4_mngr_email,
# MAGIC   wd.tet_5_mngr as tet_5_mngr,
# MAGIC   wd.tet_5_mngr_email as tet_5_mngr_email,
# MAGIC   w.Name as Name,
# MAGIC   w.Inactive as Inactive,
# MAGIC   w.Manager as Manager,
# MAGIC   psklsu.aud_file_nm as Aud_File_Nm,
# MAGIC   psklsu.Aud_Src_Sys_Id as Aud_Src_Sys_Id,
# MAGIC   job_log.Batch_Run_Id,
# MAGIC   job_log.Job_Run_Id,
# MAGIC   job_log.Job_Start_Date_Time
# MAGIC   from
# MAGIC   corp_us_lake.Corp_DD_Learning_PluralsightSkills_Users psklsu
# MAGIC   left join (
# MAGIC    SELECT DISTINCT empl_id, on_leave, worker, actv_trm, sprvsry_org, job_titl, bsnss_titl, job_profl, job_fmly, wrker_typ, nbr_of_drct_rprt, orig_hrd_dt, cntns_srvc_dt, len_of_srvc_in_yr_frm_cntns_srvc_dt, term_dt, eml_prmry_wrk, locon, locon_typ, cntry_reg, cntry, tet, tet_1, tet_2, tet_3, tet_4, tet_5, tet_3_mngr, tet_3_mngr_email, tet_4_mngr, tet_4_mngr_email, tet_5_mngr, tet_5_mngr_email, sprvsry_org_id 
# MAGIC    from 
# MAGIC     ( SELECT DISTINCT empl_id, on_leave, worker, actv_trm, sprvsry_org, job_titl, bsnss_titl, job_profl, job_fmly, wrker_typ, nbr_of_drct_rprt, orig_hrd_dt, cntns_srvc_dt, len_of_srvc_in_yr_frm_cntns_srvc_dt, term_dt, eml_prmry_wrk, locon, locon_typ, cntry_reg, cntry, tet, tet_1, tet_2, tet_3, tet_4, tet_5, tet_3_mngr, tet_3_mngr_email, tet_4_mngr, tet_4_mngr_email, tet_5_mngr, tet_5_mngr_email,sprvsry_org_id, row_number() over (partition by lower(trim(eml_prmry_wrk)) order by aud_load_dts desc)rnk
# MAGIC      FROM corp_us_hub.ref_worker_data_edb_glbl
# MAGIC     ) where rnk = 1 and lower(trim(eml_prmry_wrk)) <> '' and lower(trim(eml_prmry_wrk)) is not null
# MAGIC   ) wd on lower(trim(psklsu.Email)) = lower(trim(wd.eml_prmry_wrk))
# MAGIC   left join corp_us_mart.Ref_worker_sprvsry_org_data_edb_glbl w on trim(w.sprvsry_org_id) = trim(wd.sprvsry_org_id)
# MAGIC   LEFT JOIN eds_us_lake_cdp.cdp_job_log job_log on job_log.Status = 'IN PROGRESS' and job_log.Batch_Run_Id =( substring_index(psklsu.aud_batch_load_wid,'-'||substring_index(psklsu.aud_batch_load_wid,'-',-1),1)) and job_log.Job_Id = (Select job_id from eds_us_lake_cdp.job_metadata where job_name = '050-CDP-CORP-DATA-DIGITAL-LEARNING-PLURALSIGHTSKILLS-USERS-API-INGESTION-LAKE-TO-HUB'
# MAGIC   )
# MAGIC   WHERE cast(unix_timestamp(psklsu.aud_load_dts,'yyyy-MM-dd HH:mm:ss') as timestamp) = (SELECT MAX(cast(unix_timestamp(aud_load_dts,'yyyy-MM-dd HH:mm:ss') as timestamp)) FROM corp_us_lake.Corp_DD_Learning_PluralsightSkills_Users)
# MAGIC   
# MAGIC  ) a
# MAGIC
# MAGIC ) where rn=1"	"MERGE INTO corp_us_hub.Txn_Hub_Corp_DD_Learning_PluralsightSkills_Users_Glbl TGT USING 
# MAGIC corp_us_hub.Txn_Hub_Corp_DD_Learning_PluralsightSkills_Users_stg_Glbl STG
# MAGIC  ON (TGT.Unqe_Hsh_Key = STG.Unqe_Hsh_Key)
# MAGIC  WHEN MATCHED AND (TGT.Data_Hsh_Key <> STG.Data_Hsh_Key)
# MAGIC   THEN UPDATE SET 
# MAGIC    TGT.Additional_Emails=STG.Additional_Emails,
# MAGIC    TGT.First_Name = STG.First_Name,
# MAGIC    TGT.Last_Name=STG.Last_Name,
# MAGIC    TGT.Created_On = STG.Created_On,
# MAGIC    TGT.Note = STG.Note,
# MAGIC    TGT.Team_Names=STG.Team_Names,
# MAGIC    TGT.Is_On_Account = STG.Is_On_Account,
# MAGIC    TGT.Removed_On=STG.Removed_On,
# MAGIC    TGT.Last_Login = STG.Last_Login,
# MAGIC    TGT.Plan_Id=STG.Plan_Id,
# MAGIC    TGT.Plan_User_Id = STG.Plan_User_Id,
# MAGIC    TGT.Product_Ids=STG.Product_Ids,
# MAGIC    TGT.empl_id = STG.empl_id,
# MAGIC    TGT.on_leave = STG.on_leave,
# MAGIC          TGT.worker = STG.worker,
# MAGIC          TGT.actv_trm = STG.actv_trm,
# MAGIC          TGT.sprvsry_org = STG.sprvsry_org,
# MAGIC          TGT.job_titl = STG.job_titl,
# MAGIC          TGT.bsnss_titl = STG.bsnss_titl,
# MAGIC          TGT.job_profl = STG.job_profl,
# MAGIC          TGT.job_fmly = STG.job_fmly,
# MAGIC          TGT.wrker_typ = STG.wrker_typ,
# MAGIC          TGT.nbr_of_drct_rprt = STG.nbr_of_drct_rprt,
# MAGIC          TGT.orig_hrd_dt = STG.orig_hrd_dt,
# MAGIC          TGT.cntns_srvc_dt = STG.cntns_srvc_dt,
# MAGIC          TGT.len_of_srvc_in_yr_frm_cntns_srvc_dt = STG.len_of_srvc_in_yr_frm_cntns_srvc_dt,
# MAGIC          TGT.term_dt = STG.term_dt,
# MAGIC          TGT.eml_prmry_wrk = STG.eml_prmry_wrk,
# MAGIC          TGT.locon = STG.locon,
# MAGIC          TGT.locon_typ = STG.locon_typ,
# MAGIC          TGT.cntry_reg = STG.cntry_reg,
# MAGIC          TGT.cntry = STG.cntry,
# MAGIC          TGT.tet = STG.tet,
# MAGIC          TGT.tet_1 = STG.tet_1,
# MAGIC          TGT.tet_2 = STG.tet_2,
# MAGIC          TGT.tet_3 = STG.tet_3,
# MAGIC          TGT.tet_4 = STG.tet_4,
# MAGIC          TGT.tet_5 = STG.tet_5,
# MAGIC          TGT.tet_3_mngr = STG.tet_3_mngr,
# MAGIC          TGT.tet_3_mngr_email = STG.tet_3_mngr_email,
# MAGIC          TGT.tet_4_mngr = STG.tet_4_mngr,
# MAGIC          TGT.tet_4_mngr_email = STG.tet_4_mngr_email,
# MAGIC          TGT.tet_5_mngr = STG.tet_5_mngr,
# MAGIC          TGT.tet_5_mngr_email = STG.tet_5_mngr_email,
# MAGIC          TGT.Name = STG.Name,
# MAGIC          TGT.Inactive = STG.Inactive,
# MAGIC          TGT.Manager = STG.Manager,
# MAGIC    TGT.Data_Hsh_Key = STG.Data_Hsh_Key,
# MAGIC    TGT.Aud_Ld_Dts = STG.Aud_Ld_Dts,
# MAGIC    TGT.Aud_Ld_Usr_Id = STG.Aud_Ld_Usr_Id,
# MAGIC    TGT.Aud_Ld_Btch_Id = STG.Aud_Ld_Btch_Id,
# MAGIC    TGT.Aud_Ld_Job_Id = STG.Aud_Ld_Job_Id,
# MAGIC    TGT.Aud_File_Nm = STG.Aud_File_Nm,
# MAGIC    TGT.Aud_Src_Sys_Id = STG.Aud_Src_Sys_Id,
# MAGIC    TGT.Aud_Upd_Dts = STG.Aud_Upd_Dts,
# MAGIC    TGT.Aud_Crt_Dts = STG.Aud_Crt_Dts,
# MAGIC    TGT.Aud_Eff_Dts = STG.Aud_Eff_Dts
# MAGIC    
# MAGIC  WHEN NOT MATCHED
# MAGIC    THEN INSERT ( 
# MAGIC                  User_Id,
# MAGIC                     Email, 
# MAGIC                     Additional_Emails,
# MAGIC                     First_Name,
# MAGIC                     Last_Name, 
# MAGIC                     Started_On,   
# MAGIC                     Created_On, 
# MAGIC                     Note,
# MAGIC                     Team_Names, 
# MAGIC                     Is_On_Account, 
# MAGIC                     Removed_On,
# MAGIC                     Last_Login,
# MAGIC                     Plan_Id,
# MAGIC                     Plan_User_Id, 
# MAGIC                     Product_Ids,
# MAGIC                  empl_id,
# MAGIC                  on_leave, 
# MAGIC                  worker,
# MAGIC                  actv_trm, 
# MAGIC                  sprvsry_org, 
# MAGIC                  job_titl,
# MAGIC                  bsnss_titl, 
# MAGIC                  job_profl,
# MAGIC                  job_fmly,
# MAGIC                  wrker_typ, 
# MAGIC                  nbr_of_drct_rprt, 
# MAGIC                  orig_hrd_dt,
# MAGIC                  cntns_srvc_dt, 
# MAGIC                  len_of_srvc_in_yr_frm_cntns_srvc_dt, 
# MAGIC                  term_dt,
# MAGIC                  eml_prmry_wrk, 
# MAGIC                  locon,
# MAGIC                  locon_typ, 
# MAGIC                  cntry_reg,
# MAGIC                  cntry,
# MAGIC                  tet,
# MAGIC                  tet_1,
# MAGIC                  tet_2, 
# MAGIC                  tet_3, 
# MAGIC                  tet_4, 
# MAGIC                  tet_5, 
# MAGIC                  tet_3_mngr,
# MAGIC                  tet_3_mngr_email,
# MAGIC                  tet_4_mngr,
# MAGIC                  tet_4_mngr_email,
# MAGIC                  tet_5_mngr,
# MAGIC                  tet_5_mngr_email,
# MAGIC                  Name, 
# MAGIC                  Inactive, 
# MAGIC                  Manager,
# MAGIC      Unqe_Hsh_Key,
# MAGIC                     Data_Hsh_Key,
# MAGIC                     Ntrl_Hsh_Key,
# MAGIC                     Aud_Ld_Dts,
# MAGIC                     Aud_Ld_Usr_Id,
# MAGIC                     Aud_Ld_Btch_Id,
# MAGIC                     Aud_Ld_Job_Id,
# MAGIC                     Aud_File_Nm,
# MAGIC                     Aud_Src_Sys_Id,
# MAGIC                     Aud_Upd_Dts,
# MAGIC                     Aud_Crt_Dts,
# MAGIC                     Aud_Eff_Dts
# MAGIC      )
# MAGIC      VALUES (
# MAGIC      STG.User_Id,
# MAGIC                     STG.Email, 
# MAGIC                     STG.Additional_Emails,
# MAGIC                     STG.First_Name,
# MAGIC                     STG.Last_Name, 
# MAGIC                     STG.Started_On,   
# MAGIC                     STG.Created_On, 
# MAGIC                     STG.Note,
# MAGIC                     STG.Team_Names, 
# MAGIC                     STG.Is_On_Account, 
# MAGIC                     STG.Removed_On,
# MAGIC                     STG.Last_Login,
# MAGIC                     STG.Plan_Id,
# MAGIC                     STG.Plan_User_Id, 
# MAGIC                     STG.Product_Ids,
# MAGIC                  STG.empl_id,
# MAGIC                  STG.on_leave, 
# MAGIC                  STG.worker,
# MAGIC                  STG.actv_trm, 
# MAGIC                  STG.sprvsry_org, 
# MAGIC                  STG.job_titl,
# MAGIC                  STG.bsnss_titl, 
# MAGIC                  STG.job_profl,
# MAGIC                  STG.job_fmly,
# MAGIC                  STG.wrker_typ, 
# MAGIC                  STG.nbr_of_drct_rprt, 
# MAGIC                  STG.orig_hrd_dt,
# MAGIC                  STG.cntns_srvc_dt, 
# MAGIC                  STG.len_of_srvc_in_yr_frm_cntns_srvc_dt, 
# MAGIC                  STG.term_dt,
# MAGIC                  STG.eml_prmry_wrk, 
# MAGIC                  STG.locon,
# MAGIC                  STG.locon_typ, 
# MAGIC                  STG.cntry_reg,
# MAGIC                  STG.cntry,
# MAGIC                  STG.tet,
# MAGIC                  STG.tet_1,
# MAGIC                  STG.tet_2, 
# MAGIC                  STG.tet_3, 
# MAGIC                  STG.tet_4, 
# MAGIC                  STG.tet_5, 
# MAGIC                  STG.tet_3_mngr,
# MAGIC                  STG.tet_3_mngr_email,
# MAGIC                  STG.tet_4_mngr,
# MAGIC                  STG.tet_4_mngr_email,
# MAGIC                  STG.tet_5_mngr,
# MAGIC                  STG.tet_5_mngr_email,
# MAGIC                  STG.Name, 
# MAGIC                  STG.Inactive, 
# MAGIC                  STG.Manager,
# MAGIC      STG.Unqe_Hsh_Key,
# MAGIC                     STG.Data_Hsh_Key,
# MAGIC                     STG.Ntrl_Hsh_Key,
# MAGIC                     STG.Aud_Ld_Dts,
# MAGIC                     STG.Aud_Ld_Usr_Id,
# MAGIC                     STG.Aud_Ld_Btch_Id,
# MAGIC                     STG.Aud_Ld_Job_Id,
# MAGIC                     STG.Aud_File_Nm,
# MAGIC                     STG.Aud_Src_Sys_Id,
# MAGIC                     STG.Aud_Upd_Dts,
# MAGIC                     STG.Aud_Crt_Dts,
# MAGIC                     STG.Aud_Eff_Dts    
# MAGIC      );"

# COMMAND ----------

from pyspark.sql.functions import when, col

# Set Data_And_Digital_Flag for Quickhelp and Pluralsight
export_file_deduplicated['Data_And_Digital_Flag'] = export_file_deduplicated.apply(
    lambda row: True if row['Source_System'] in ['Quickhelp', 'Pluralsight'] else row['Data_And_Digital_Flag'],
    axis=1
)

# Remove rows for Source_System like CVENT where Session_Name contains "Lunch" or starts with a number
mask = ~(
    export_file_deduplicated['Source_System'].str.contains('CVENT', case=False, na=False) &
    (
        export_file_deduplicated['Session_Name'].str.contains('Lunch', case=False, na=False) |
        export_file_deduplicated['Session_Name'].str.match(r'^\d', na=False)
    )
)
export_file_deduplicated = export_file_deduplicated[mask]

# display(export_file_deduplicated)

# COMMAND ----------

from pyspark.sql.functions import when, col

# column_order = [
#     'Email', 'Start_Date', 'End_Date', 'Percentage_Complete', 'Source_System',
#     'Employee_ID', 'TET', 'TET_1', 'TET_2', 'wrker_typ', 'Registration_Type',
#     'Active_At_End_Date', 'Data_And_Digital_Flag'
# ]
column_order = [
    'Email', 'Session_Name', 'Start_Date', 'End_Date', 'Percentage_Complete', 'Source_System',
    'Employee_ID', 'TET', 'TET_1', 'TET_2', 'wrker_typ', 'Registration_Type',
    'Active_At_End_Date', 'Data_And_Digital_Flag'
]
# export_file_deduplicated = export_file[~export_file['Session_Name'].str.contains(r'[^\x00-\x7F]', na=False)].drop_duplicates()
export_file_deduplicated = export_file.drop_duplicates()
export_file_deduplicated = export_file_deduplicated[column_order]
display(export_file_deduplicated)

spark_df = spark.createDataFrame(export_file_deduplicated)
spark_df = spark_df.withColumn(
    "Data_And_Digital_Flag",
    when(col("Data_And_Digital_Flag") == "true", 1)
    .when(col("Data_And_Digital_Flag") == "false", 0)
    .otherwise(col("Data_And_Digital_Flag"))
)
spark_df.write.format("delta").option("mergeSchema", "true").mode("overwrite").save("s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report")

# COMMAND ----------

df = spark.read.format("delta").load("s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report")
deduped_df = df.dropDuplicates([
    "Data_And_Digital_Flag",
    "Session_Name",
    "Source_System"
])
display(deduped_df.select([
    "Data_And_Digital_Flag",
    "Session_Name",
    "Source_System"
]))

# COMMAND ----------



# COMMAND ----------

## pasar todo a pacific time ** 
# UTC 6 EN MEXICO
# MADDIE UTC 4
# PACIFIC UTC 8



# COMMAND ----------

# MAGIC %sql
# MAGIC TRUNCATE TABLE corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl

# COMMAND ----------

## check december version on historical databricks


# COMMAND ----------

query = """
select Attendees.Email as Email,
		Sessions.Category_Name as Course_Topic,
		Sessions.Title as Course_Name,
		Events.Title as Events_Title,
		Sessions.Start as Date_of_Registration,
		Enrollments.Status as Session_Registration_Status,
        Events.Code as Events_Code
from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_Enrollments_Glbl as Enrollments
left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_sessions_glbl as Sessions on Enrollments.Session_Id = Sessions.Session_Id 
left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_attendees_glbl as Attendees on Enrollments.Attendee_Id = Attendees.Attendee_Id
left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_events_glbl as Events on Enrollments.Event_Id = Events.Event_Id
WHERE Email IN (
'vinay.viswanath@takeda.com',
'carlos.puce@takeda.com',
'peter.kovacs@takeda.com',
'ivan.ratchev@takeda.com',
'Gabriele.Ricci@takeda.com',
'mostafa.elsadek@takeda.com',
'fernando-cesar.perez@takeda.com',
'robert.dankanin@takeda.com',
'gabriela.limas@takeda.com',
'Dennis.Lucas@takeda.com',
'alun.champion@takeda.com',
'eric.ordoukhanian@takeda.com',
'Emily.Rhatican@takeda.com',
'michal.mlynar@takeda.com',
'adrian.martinez1@takeda.com',
'vinay.viswanath@takeda.com',
'adrian.martinez1@takeda.com',
'mostafa.elsadek@takeda.com',
'andreas.kofmel@takeda.com',
'gabriela.limas@takeda.com',
'vinay.viswanath@takeda.com',
'karen-joanna.guerrero@takeda.com',
'kash.diwan@takeda.com',
'victor.villalba@takeda.com',
'karen-joanna.guerrero@takeda.com',
'Emily.Rhatican@takeda.com',
'mostafa.elsadek@takeda.com',
'tomas.janik@takeda.com',
'gabriela.limas@takeda.com',
'gabriela.limas@takeda.com',
'gillian.cook@takeda.com',
'gabriela.limas@takeda.com',
'karen-joanna.guerrero@takeda.com',
'karen-joanna.guerrero@takeda.com',
'Anthony.Testa@takeda.com',
'adrian.martinez1@takeda.com',
'Anthony.Testa@takeda.com',
'karen-joanna.guerrero@takeda.com',
'vinay.viswanath@takeda.com',
'scott.sheahen@takeda.com',
'lisa.jenei@takeda.com',
'tomas.janik@takeda.com',
'karen-joanna.guerrero@takeda.com',
'gabriela.limas@takeda.com',
'fernando-cesar.perez@takeda.com',
'Jason.Marchant@takeda.com',
'vinay.viswanath@takeda.com',
'victor.villalba@takeda.com',
'michal.mlynar@takeda.com',
'naveen-kumar.puppala@takeda.com',
'prathyusha.tanneer@takeda.com',
'prathyusha.tanneer@takeda.com',
'gabriela.limas@takeda.com',
'victor.villalba@takeda.com',
'ankit.majmudar@takeda.com',
'vanraj.naidu@takeda.com',
'adrian.martinez1@takeda.com',
'robert.dankanin@takeda.com',
'karen-joanna.guerrero@takeda.com',
'Narasimman.Jayaraman@takeda.com',
'gabriela.limas@takeda.com',
'vanraj.naidu@takeda.com',
'kash.diwan@takeda.com',
'Timothy.Trow@takeda.com',
'Fernando.Souza@takeda.com',
'reka.jesenska@takeda.com',
'Narasimman.Jayaraman@takeda.com',
'karen-joanna.guerrero@takeda.com',
'prathyusha.tanneer@takeda.com',
'joann.roque@takeda.com',
'Stephen.Aaronson@takeda.com',
'trevor.christie@takeda.com',
'vladimir.pavlik@takeda.com',
'fernando-cesar.perez@takeda.com',
'Fernando.Souza@takeda.com',
'gabriela.limas@takeda.com',
'adrian.martinez1@takeda.com',
'adrian.martinez1@takeda.com',
'ladislav.rado@takeda.com',
'mostafa.elsadek@takeda.com',
'michal.mlynar@takeda.com',
'Narasimman.Jayaraman@takeda.com',
'karen-joanna.guerrero@takeda.com',
'michal.mlynar@takeda.com',
'pavel.hait@takeda.com',
'gabriela.limas@takeda.com',
'michal.mlynar@takeda.com',
'golrou.abdollahi@takeda.com',
'gabriela.limas@takeda.com',
'tomas.janik@takeda.com',
'mostafa.elsadek@takeda.com',
'victor.chiu@takeda.com',
'vanraj.naidu@takeda.com',
'karen-joanna.guerrero@takeda.com',
'robert.dankanin@takeda.com',
'Narasimman.Jayaraman@takeda.com',
'Narasimman.Jayaraman@takeda.com',
'mostafa.elsadek@takeda.com',
'adrian.martinez1@takeda.com',
'gabriela.limas@takeda.com',
'karen-joanna.guerrero@takeda.com',
'mihail.barakoski@takeda.com',
'Jesse.Marder@takeda.com',
'tomas.janik@takeda.com',
'shreyas.s@takeda.com',
'karen-joanna.guerrero@takeda.com',
'trevor.christie@takeda.com',
'karen-joanna.guerrero@takeda.com',
'karen-joanna.guerrero@takeda.com',
'adrian.martinez1@takeda.com',
'adrian.martinez1@takeda.com',
'karen-joanna.guerrero@takeda.com',
'adrian.martinez1@takeda.com',
'michal.mlynar@takeda.com',
'michal.mlynar@takeda.com',
'karen-joanna.guerrero@takeda.com',
'Maciej.Bycina@takeda.com',
'vanraj.naidu@takeda.com',
'anubhav.parashar@takeda.com',
'gonzalo.di-ciancia@takeda.com',
'peter.vanco@takeda.com',
'mostafa.elsadek@takeda.com',
'stephanie.farnworth@takeda.com',
'gabriela.limas@takeda.com',
'tomas.janik@takeda.com',
'michal.mlynar@takeda.com',
'mostafa.elsadek@takeda.com',
'Thomas.Likas@takeda.com',
'gabriela.limas@takeda.com',
'prathyusha.tanneer@takeda.com',
'victor.villalba@takeda.com',
'karen-joanna.guerrero@takeda.com',
'karen-joanna.guerrero@takeda.com',
'Narasimman.Jayaraman@takeda.com',
'karen-joanna.guerrero@takeda.com',
'michal.mlynar@takeda.com',
'tomas.janik@takeda.com',
'Timothy.Trow@takeda.com',
'robert.dankanin@takeda.com',
'robert.dankanin@takeda.com',
'juraj.kovacik@takeda.com',
'gabriela.limas@takeda.com',
'gabriela.limas@takeda.com',
'gabriela.limas@takeda.com',
'roberto.cabero@takeda.com',
'prathyusha.tanneer@takeda.com',
'michal.mlynar@takeda.com',
'juraj.kovacik@takeda.com',
'prathyusha.tanneer@takeda.com',
'ladislav.rado@takeda.com',
'elayne.gordonov@takeda.com',
'michal.mlynar@takeda.com',
'vinay.viswanath@takeda.com',
'Jesse.Marder@takeda.com',
'gabriela.limas@takeda.com',
'mostafa.elsadek@takeda.com',
'Timothy.Trow@takeda.com',
'victor.villalba@takeda.com',
'gabriela.limas@takeda.com',
'Chris.Galiffa@takeda.com',
'karen-joanna.guerrero@takeda.com',
'gabriela.limas@takeda.com',
'gabriela.limas@takeda.com',
'Dennis.Lucas@takeda.com',
'michal.mlynar@takeda.com',
'adrian.martinez1@takeda.com',
'naveen-kumar.puppala@takeda.com',
'kurt.m.stricker@takeda.com',
'robert.dankanin@takeda.com',
'Narasimman.Jayaraman@takeda.com',
'adrian.martinez1@takeda.com',
'gillian.cook@takeda.com',
'Narasimman.Jayaraman@takeda.com',
'juraj.kovacik@takeda.com',
'gabriela.limas@takeda.com',
'adrian.martinez1@takeda.com',
'Timothy.Trow@takeda.com',
'karen-joanna.guerrero@takeda.com',
'juraj.kovacik@takeda.com',
'adrian.martinez1@takeda.com',
'pavel.hait@takeda.com',
'Narasimman.Jayaraman@takeda.com',
'michal.mlynar@takeda.com',
'karen-joanna.guerrero@takeda.com',
'naveen-kumar.puppala@takeda.com',
'shreyas.s@takeda.com',
'michal.mlynar@takeda.com',
'anabela.baloghova@takeda.com',
'adrian.martinez1@takeda.com',
'gabriela.limas@takeda.com',
'adrian.martinez1@takeda.com',
'gabriela.limas@takeda.com',
'adrian.martinez1@takeda.com',
'eric.ordoukhanian@takeda.com',
'gabriela.limas@takeda.com',
'vinay.viswanath@takeda.com',
'Dennis.Lucas@takeda.com',
'ladislav.rado@takeda.com',
'Jason.Marchant@takeda.com',
'vinay.viswanath@takeda.com',
'fernando-cesar.perez@takeda.com'
)
AND Sessions.Start >= '2024-04-01' AND Sessions.Start < '2026-02-01'
"""

df = spark.sql(query)
df.write.format("delta").mode("overwrite").save("s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/cvent_mx_events")

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
# MAGIC Select * except (rn) from 
# MAGIC (
# MAGIC 	SELECT
# MAGIC 	 a.Full_Name
# MAGIC 	,a.Last_Name 
# MAGIC 	,a.First_Name 
# MAGIC 	,a.Email 
# MAGIC 	,a.Date_of_Registration 
# MAGIC 	,a.Session_Registration_Status
# MAGIC 	,a.Course_Topic
# MAGIC 	,a.Course_Name 
# MAGIC 	,a.Events_Title
# MAGIC     ,a.Event_id
# MAGIC     ,a.Events_Code
# MAGIC 	,a.Course_Number 
# MAGIC 	,a.Training_Date 
# MAGIC 	,a.Date_Completed 
# MAGIC 	,a.Regions 
# MAGIC 	,a.Status 
# MAGIC 	,a.Duration_Hrs 
# MAGIC 	,a.Course_Label 
# MAGIC 	,a.Course_Source
# MAGIC 	,a.Percentage_Complete 
# MAGIC 	,a.Data_And_Digital_Topic 
# MAGIC 	,a.Data_And_Digital_Flag 
# MAGIC 	,a.calendar_quarter 
# MAGIC 	,a.Fiscal_Year 
# MAGIC 	,a.Fiscal_Quarter 
# MAGIC 	,a.Fiscal_Quarter_StartDate
# MAGIC 	,a.Calendar_Year 
# MAGIC 	,a.Calendar_Month 
# MAGIC 	,a.empl_id 
# MAGIC 	,a.on_leave 
# MAGIC 	,a.worker 
# MAGIC 	,a.actv_trm 
# MAGIC 	,a.sprvsry_org 
# MAGIC 	,a.job_titl 
# MAGIC 	,a.bsnss_titl 
# MAGIC 	,a.job_profl 
# MAGIC 	,a.job_fmly 
# MAGIC 	,a.wrker_typ 
# MAGIC 	,a.nbr_of_drct_rprt 
# MAGIC 	,a.orig_hrd_dt 
# MAGIC 	,a.cntns_srvc_dt 
# MAGIC 	,a.len_of_srvc_in_yr_frm_cntns_srvc_dt 
# MAGIC 	,a.term_dt 
# MAGIC 	,a.eml_prmry_wrk 
# MAGIC 	,a.locon 
# MAGIC 	,a.locon_typ 
# MAGIC 	,a.cntry_reg 
# MAGIC 	,a.cntry 
# MAGIC 	,a.tet 
# MAGIC 	,a.tet_1 
# MAGIC 	,a.tet_2 
# MAGIC 	,a.tet_3 
# MAGIC 	,a.tet_4 
# MAGIC 	,a.tet_5 
# MAGIC 	,a.tet_3_mngr 
# MAGIC 	,a.tet_3_mngr_email 
# MAGIC 	,a.tet_4_mngr 
# MAGIC 	,a.tet_4_mngr_email 
# MAGIC 	,a.tet_5_mngr 
# MAGIC 	,a.tet_5_mngr_email 
# MAGIC 	,a.Name 
# MAGIC 	,a.Inactive 
# MAGIC 	,a.Manager
# MAGIC 	,MD5(NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999)||current_timestamp())  as Unqe_Hsh_Key,
# MAGIC 	
# MAGIC 	MD5(NVL(a.Full_Name,9999999)||NVL(a.Last_Name,9999999)||NVL(a.First_Name,9999999)||NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Session_Registration_Status,9999999)||NVL(a.Course_Topic,9999999)||NVL(a.Course_Name,9999999)||NVL(a.Events_Title,9999999)||NVL(a.Course_Number,9999999)||NVL(a.Training_Date,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Date_Completed,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Regions,9999999)||NVL(a.Status,9999999)||NVL(a.Duration_Hrs,9999999)||NVL(a.Percentage_Complete,9999999)||Data_And_Digital_Flag) as Data_Hsh_Key,
# MAGIC 	
# MAGIC 	MD5(NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999))  as Ntrl_Hsh_Key,
# MAGIC 	
# MAGIC 	a.Job_Start_Date_Time as  Aud_Ld_Dts
# MAGIC 	,'Tidal_SVC' as Aud_Ld_Usr_Id
# MAGIC 	,a.batch_run_id as Aud_Ld_Btch_Id
# MAGIC 	,a.job_run_id as Aud_Ld_Job_Id
# MAGIC 	,'Cvent_DigitalAcademy_Mart_To_Mart' as Aud_File_Nm
# MAGIC 	,'Cvent_DigitalAcademy' as Aud_Src_Sys_Id
# MAGIC 	,a.Job_Start_Date_Time as Aud_Upd_Dts
# MAGIC 	,a.Job_Start_Date_Time as Aud_Crt_Dts
# MAGIC 	,a.Job_Start_Date_Time as Aud_Eff_Dts
# MAGIC 	,TO_DATE('12/31/9999','MM/dd/yyyy') as Aud_End_Dts
# MAGIC 	,'Y' as Aud_Cur_Ind
# MAGIC 	,Row_Number() Over (partition by (MD5(NVL(a.Email,9999999)||NVL(a.Date_of_Registration,TO_DATE('12/31/9999','MM/dd/yyyy'))||NVL(a.Course_Name,9999999))) order by (Date_Completed) desc) rn
# MAGIC 	from
# MAGIC 	(
# MAGIC 		select
# MAGIC 		Attendees.Full_Name as Full_Name,
# MAGIC 		Attendees.Last_Name as Last_Name,
# MAGIC 		Attendees.First_Name as First_Name,
# MAGIC 		Attendees.Email as Email,
# MAGIC 		Sessions.Start as Date_of_Registration,
# MAGIC 		Enrollments.Status as Session_Registration_Status,
# MAGIC 		Sessions.Category_Name as Course_Topic,
# MAGIC 		Sessions.Title as Course_Name,
# MAGIC 		Events.Title as Events_Title,
# MAGIC         Events.Event_Id as Event_id,
# MAGIC         Events.Code as Events_Code,
# MAGIC 		Sessions.Code as Course_Number,
# MAGIC 		Sessions.Start as Training_Date,
# MAGIC 		Sessions.End as Date_Completed,
# MAGIC 		Sessions.Location_Name as Regions,
# MAGIC 		
# MAGIC 		
# MAGIC 		CASE 
# MAGIC 		WHEN trim(upper(Activities.Activity_Type)) = 'SESSION.CHECKEDIN' THEN 'Attended'
# MAGIC 		WHEN trim(upper(Enrollments.Status)) = 'WAITLISTED' THEN 'Waitlisted'
# MAGIC 		WHEN trim(upper(Enrollments.Status)) = 'CANCELLED' THEN 'Cancelled'
# MAGIC 		WHEN Sessions.End <= from_utc_timestamp(current_timestamp(),-4) and trim(upper(Enrollments.Status)) = 'REGISTERED' THEN 'No Show'
# MAGIC 		ELSE 'Registered'
# MAGIC 		END AS Status,
# MAGIC 		
# MAGIC 		(CASE WHEN (timestampdiff(second,(SUBSTRING_INDEX(Sessions.start, ' ', -1)),(SUBSTRING_INDEX(Sessions.end, ' ', -1)))/3600) <0 then 24 +(timestampdiff(second,(SUBSTRING_INDEX(Sessions.start, ' ', -1)),(SUBSTRING_INDEX(Sessions.end, ' ', -1)))/3600) else (timestampdiff(second,(SUBSTRING_INDEX(Sessions.start, ' ', -1)),(SUBSTRING_INDEX(Sessions.end, ' ', -1)))/3600) end)*(timestampdiff(day,Sessions.Start,Sessions.End)+1) as Duration_Hrs,
# MAGIC 		
# MAGIC 		'Cvent_DigitalAcademy' as Course_Label,
# MAGIC 		'Cvent_DigitalAcademy' as Course_Source,
# MAGIC 		
# MAGIC 		CASE 
# MAGIC 		WHEN trim(upper(Activities.Activity_Type)) = 'SESSION.CHECKEDIN' THEN 100
# MAGIC 		ELSE 0
# MAGIC 		END AS Percentage_Complete,
# MAGIC
# MAGIC 		CASE
# MAGIC 			WHEN upper(trim(Sessions.Title)) LIKE '%BRIEF%' THEN 'false'
# MAGIC 			ELSE 'true'
# MAGIC 		END as Data_And_Digital_Topic,
# MAGIC 		CASE
# MAGIC 			WHEN EXISTS (
# MAGIC 			SELECT
# MAGIC 				1
# MAGIC 			FROM
# MAGIC 				corp_us_hub.Txn_Hub_Corp_DD_Learning_Keywords_Glbl kw
# MAGIC 			WHERE
# MAGIC 				upper(trim(Sessions.Title)) LIKE '%' || kw.Keywords_Included || '%'
# MAGIC 			) THEN 'true'
# MAGIC 			ELSE 'false'
# MAGIC 		END AS Data_And_Digital_Flag,
# MAGIC 		d.quarter as calendar_quarter,
# MAGIC 		d.fiscalyear as Fiscal_Year,
# MAGIC 		d.Fiscalquarter as Fiscal_Quarter,
# MAGIC 		null as Fiscal_Quarter_StartDate,
# MAGIC 		d.year as Calendar_Year,
# MAGIC 		d.month as Calendar_Month,
# MAGIC 		Attendees.empl_id as empl_id,
# MAGIC 		Attendees.on_leave as on_leave,
# MAGIC 		Attendees.worker as worker,
# MAGIC 		Attendees.actv_trm as actv_trm,
# MAGIC 		Attendees.sprvsry_org as sprvsry_org,
# MAGIC 		Attendees.job_titl as job_titl,
# MAGIC 		Attendees.bsnss_titl as bsnss_titl,
# MAGIC 		Attendees.job_profl as job_profl,
# MAGIC 		Attendees.job_fmly as job_fmly,
# MAGIC 		Attendees.wrker_typ as wrker_typ,
# MAGIC 		Attendees.nbr_of_drct_rprt as nbr_of_drct_rprt,
# MAGIC 		Attendees.orig_hrd_dt as orig_hrd_dt,
# MAGIC 		Attendees.cntns_srvc_dt as cntns_srvc_dt,
# MAGIC 		Attendees.len_of_srvc_in_yr_frm_cntns_srvc_dt,
# MAGIC 		Attendees.term_dt as term_dt,
# MAGIC 		Attendees.eml_prmry_wrk as eml_prmry_wrk,
# MAGIC 		Attendees.locon as locon,
# MAGIC 		Attendees.locon_typ as locon_typ,
# MAGIC 		Attendees.cntry_reg as cntry_reg,
# MAGIC 		Attendees.cntry as cntry,
# MAGIC 		Attendees.tet as tet,
# MAGIC 		Attendees.tet_1 as tet_1,
# MAGIC 		Attendees.tet_2 as tet_2,
# MAGIC 		Attendees.tet_3 as tet_3,
# MAGIC 		Attendees.tet_4 as tet_4,
# MAGIC 		Attendees.tet_5 as tet_5,
# MAGIC 		Attendees.tet_3_mngr as tet_3_mngr,
# MAGIC 		Attendees.tet_3_mngr_email as tet_3_mngr_email,
# MAGIC 		Attendees.tet_4_mngr as tet_4_mngr,
# MAGIC 		Attendees.tet_4_mngr_email as tet_4_mngr_email,
# MAGIC 		Attendees.tet_5_mngr as tet_5_mngr,
# MAGIC 		Attendees.tet_5_mngr_email as tet_5_mngr_email,
# MAGIC 		Attendees.Name as Name,
# MAGIC 		Attendees.Inactive as Inactive,
# MAGIC 		Attendees.Manager as Manager,
# MAGIC 		'manual' AS Batch_Run_Id,
# MAGIC 		'manual' AS Job_Run_Id,
# MAGIC 		current_timestamp() AS Job_Start_Date_Time
# MAGIC
# MAGIC 		from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_Enrollments_Glbl as Enrollments
# MAGIC 		
# MAGIC 		left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_sessions_glbl as Sessions on Enrollments.Session_Id = Sessions.Session_Id 
# MAGIC
# MAGIC 		
# MAGIC 		left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_attendees_glbl as Attendees on Enrollments.Attendee_Id = Attendees.Attendee_Id
# MAGIC 		
# MAGIC 		left join corp_us_mart.txn_mrt_corp_dd_learning_cvent_events_glbl as Events on Enrollments.Event_Id = Events.Event_Id
# MAGIC 		
# MAGIC 		left join corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_Activities_Glbl as Activities on Enrollments.Attendee_Id = Activities.Attendee_Id and Enrollments.Session_Id = Activities.Session_Id and Enrollments.Event_Id = Activities.Event_Id
# MAGIC 		
# MAGIC 		left join corp_us_mart.Ref_mrt_Corp_Phil_Date_Glbl d on to_date(Sessions.Start) = d.date
# MAGIC 		
# MAGIC 		-- Left join (select Batch_Run_Id, Job_Run_Id, Job_Start_Date_Time, row_number() over (partition by job_id order by Job_Start_Date_Time desc) rn from eds_us_lake_cdp.cdp_job_log where job_id =(Select job_id from eds_us_lake_cdp.job_metadata where job_name = '020-CDP-CORP-DATA-DIGITAL-LEARNING-CVENT-DIGITALACADEMY-API-INGESTION-MART-TO-MART') and status = 'IN PROGRESS') Job_log on job_log.rn =1
# MAGIC 		
# MAGIC 		-- where upper(trim(Events.Title)) in (select upper(trim(Event_Title)) from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Events_List_Glbl) 
# MAGIC 	)a
# MAGIC 	
# MAGIC ) where rn=1

# COMMAND ----------

# MAGIC %sql
# MAGIC select Course_Name, Course_Label, Data_And_Digital_Flag
# MAGIC from (
# MAGIC   select *,
# MAGIC     row_number() over (
# MAGIC       partition by Course_Name, Course_Label, Data_And_Digital_Flag
# MAGIC       order by Date_of_Registration desc
# MAGIC     ) as rn
# MAGIC   from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
# MAGIC )
# MAGIC where rn = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
# MAGIC
# MAGIC
# MAGIC select Course_Name, Course_Label, Data_And_Digital_Flag
# MAGIC from (
# MAGIC   select *,
# MAGIC     row_number() over (
# MAGIC       partition by Course_Name, Course_Label, Data_And_Digital_Flag
# MAGIC       order by Date_of_Registration desc
# MAGIC     ) as rn
# MAGIC   from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
# MAGIC )
# MAGIC where rn = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- insert into corp_us_hub.Txn_Hub_Corp_DD_Learning_Events_List_Glbl 
# MAGIC Select * from (
# MAGIC select 
# MAGIC  upper(trim(Title)) as Event_Title,
# MAGIC  trim(Event_Code) as Event_Code,
# MAGIC  trim(Event_Status) as Event_Status,
# MAGIC  job_log.Job_Start_Date_Time as  Aud_Ld_Dts,
# MAGIC  'Tidal_SVC' Aud_Ld_Usr_Id,
# MAGIC  job_log.batch_run_id as Aud_Ld_Btch_Id,
# MAGIC  job_log.job_run_id as Aud_Ld_Job_Id,
# MAGIC  evntslst.Aud_File_Nm,
# MAGIC  'Events_List' as Aud_Src_Sys_Id
# MAGIC  
# MAGIC  from corp_us_lake.Corp_DD_Learning_Events_List evntslst
# MAGIC  
# MAGIC  LEFT JOIN eds_us_lake_cdp.cdp_job_log job_log on job_log.Status = 'IN PROGRESS' and job_log.Batch_Run_Id =( substring_index(evntslst.aud_batch_load_wid,'-'||substring_index(evntslst.aud_batch_load_wid,'-',-1),1)) and job_log.Job_Id = (Select job_id from eds_us_lake_cdp.job_metadata where job_name = '040-CDP-CORP-DATA-DIGITAL-LEARNING-EVENTS-LIST-LAKE-TO-HUB'))
# MAGIC  
# MAGIC --  WHERE cast(unix_timestamp(evntslst.aud_load_dts,'dd/MM/yyyy HH:mm') as timestamp) = (SELECT MAX(cast(unix_timestamp(aud_load_dts,'dd/MM/yyyy HH:mm') as timestamp)) FROM corp_us_lake.Corp_DD_Learning_Events_List))

# COMMAND ----------

# MAGIC %sql
# MAGIC RESTORE TABLE corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_Glbl TO VERSION AS OF 100;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH good_events AS (
# MAGIC   SELECT Events_Code FROM corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl where Events_Code in ( "ZXNL53SD5JD", "Y3NXJDSVBBQ", "WWNYYRYTJL5", "WHNMM3N89ZV", "SBNW5N22XVB", "RHNHSBNJB8H", "R9NBY3M74LH", "MDNJZXB5T22", "J4NJTNN5CZN", "H8NMRZ2TQF4", "GBNBK4K2GQ4", "FBNPV2NTBY7", "C3NHHGSKDHS", "4TNNYK7763C", "4MN89VLS2GK", "35N398FHQB5", "2KNHC6QSB9N", "CBNPC9PF9XT",'H2N2PLRVQQF' 'GHN7PLGGZFV' )
# MAGIC ),
# MAGIC drop_keys AS (
# MAGIC   SELECT DISTINCT s.Unqe_Hsh_Key
# MAGIC   FROM corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl s
# MAGIC   LEFT ANTI JOIN good_events g
# MAGIC     ON s.Events_Code = g.Events_Code
# MAGIC   WHERE s.Unqe_Hsh_Key IS NOT NULL
# MAGIC )
# MAGIC DELETE FROM corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_Glbl
# MAGIC WHERE Unqe_Hsh_Key IN (SELECT Unqe_Hsh_Key FROM drop_keys);
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl where Events_Code in ("WHNMM3N89ZV")

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct Unqe_Hsh_Key), count(distinct Ntrl_Hsh_Key), count(distinct Data_Hsh_Key)
# MAGIC from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_Glbl

# COMMAND ----------


L.Ntrl_Hsh_Key=R.Ntrl_Hsh_Key and L.Data_Hsh_Key=R.Data_Hsh_Key

# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC -- INSERT OVERWRITE corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl 
# MAGIC SELECT * FROM corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl where Events_Code in (
# MAGIC "ZXNL53SD5JD",
# MAGIC "Y3NXJDSVBBQ",
# MAGIC "WWNYYRYTJL5",
# MAGIC "WHNMM3N89ZV",
# MAGIC "SBNW5N22XVB",
# MAGIC "RHNHSBNJB8H",
# MAGIC "R9NBY3M74LH",
# MAGIC "MDNJZXB5T22",
# MAGIC "J4NJTNN5CZN",
# MAGIC "H8NMRZ2TQF4",
# MAGIC "GBNBK4K2GQ4",
# MAGIC "FBNPV2NTBY7",
# MAGIC "C3NHHGSKDHS",
# MAGIC "4TNNYK7763C",
# MAGIC "4MN89VLS2GK",
# MAGIC "35N398FHQB5",
# MAGIC "2KNHC6QSB9N",
# MAGIC "CBNPC9PF9XT",'H2N2PLRVQQF'
# MAGIC 'GHN7PLGGZFV'
# MAGIC )
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC ---------------NOT
# MAGIC SELECT * FROM corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl
# MAGIC WHERE 
# MAGIC Source_system like "%Pluralsight%"
# MAGIC and
# MAGIC Percentage_Complete = 100
# MAGIC AND CAST(SUBSTRING(Training_Date, 1, 10) AS DATE) BETWEEN '2025-12-01' AND '2025-12-31'
# MAGIC -- AND CAST(SUBSTRING(Date_Completed, 1,10) AS DATE) BETWEEN '2025-10-01' AND '2025-10-31'
# MAGIC -- AND wrker_typ = 'Employee'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT Course_Name, Source_system, Data_And_Digital_Flag
# MAGIC FROM (
# MAGIC   SELECT *,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC       PARTITION BY Course_Name, Source_system, Data_And_Digital_Flag
# MAGIC       ORDER BY Date_of_Registration DESC
# MAGIC     ) AS rn
# MAGIC   FROM corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl
# MAGIC )
# MAGIC WHERE rn = 1

# COMMAND ----------

# MAGIC %md
# MAGIC Cvent Digital a

# COMMAND ----------


courses = [
    "10 minutes, 1 book: The physiological keys to fatigue and exhaustion",
    "10 minutes, one book: 6 must-have morning activities",
    "10 minutes, one book: Eliminating mental barriers with NLP",
    "10 nano tips to increase your productivity with ChatGPT",
    "15 Secrets Successful People Know about Time Management (getAbstract Summary)",
    "5G & IOT Explained",
    "5G and Edge Computing: Executive Briefing",
    "A New Way to Think: Your Guide to Management Effectiveness (Book Bite)",
    "A Practical Guide to Upskilling Your Organization on AI",
    "A: Parametric statistics",
    "A3 Problem Solving for Continuous Improvement",
    "Access: Macros",
    "Accessible Elearning in Articulate 360",
    "Accessing Your Brain’s Hidden Potential",
    "Ace Your Web Developer Interview",
    "Achieving Employee Resource Group Excellence",
    "Acrobat Pro Essential Training",
    "Active Listening: The Secret to Effective Communication",
    "Adapt and Thrive: Change Management Skills Every Project Manager Needs",
    "Additive Manufacturing for Business",
    "Additive Manufacturing: Materials for 3D Printing",
    "Additive Manufacturing: Materials for 3D Printing (2018)",
    "Additive Manufacturing: Metal 3D Printing",
    "Additive Manufacturing: Optimizing 3D Prints",
    "Additive Manufacturing: Troubleshoot 3D Prints",
    "Admin Essentials for Smart Office Management",
    "Adobe Animate CC for Web Designers",
    "Advance Your Cybersecurity Career",
    "Advanced Manufacturing: Driving the Next Industrial Revolution",
    "Advertising on Instagram",
    "Agile & DevOps: Executive Briefing",
    "Agile at Work: Building Your Agile Team",
    "Agile at Work: Reporting with Agile Charts and Boards",
    "Agile Development Practices",
    "Agile Estimation: Getting Started",
    "Agile Explained",
    "Agile Foundations",
    "Agile Fundamentals",
    "Agile Instructional Design",
    "Agile Practice Course: Leveraging Agile Retrospectives",
    "Agile Product Owner Role: Foundations",
    "Agile Project Leadership",
    "Agile Rebranding",
    "Agile Software Development",
    "Agile Software Development: Creating an Agile Culture",
    "Agile: It's Not Just for Software",
    "AI & Generative AI Explained",
    "AI & Generative AI: Executive Briefing",
    "AI Basic Course: Development of AI and Human Resources for AI Utilization",
    "AI Basic Course: Logical Thinking",
    "AI Challenges and Opportunities for Leadership",
    "AI in Connected Products (AIOT)",
    "AI in Project Management",
    "AI Product Ideation: Principles and Practical Applications",
    "AI Productivity Booster for Work and Career",
    "AI Productivity Hacks to Reimagine Your Workday and Career",
    "AI Tools for Marketers: AI Marketing Foundations",
    "AI-Driven Software Development with OpenAI’s Canvas",
    "AI-Powered Agile: Strategies for Modern Project Managers",
    "AI-Powered Excel: Mastering Built-In Automation Features",
    "Align Sales Operations with Business Strategy",
    "Aligning Your Values with Work, Life, and Everything In Between",
    "All You Have to Do Is Ask: How to Ask for Help When You Need It",
    "Amplify Your Communication Skills with Generative AI",
    "Amplify Your Critical Thinking with Generative AI",
    "An Introvert's Guide to Succeeding in the Workplace",
    "Analytical Thinking to Drive Insights",
    "Analytical Thinking to Evaluate Conclusions",
    "Analyzing and Understanding Technology Trends from a Business Perspective: Executive Briefing",
    "API Economy",
    "API Economy Explained",
    "API Testing and Validation",
    "Appear likeable",
    "Applied Curiosity",
    "Applied Interaction Design: Onboarding Flow",
    "Articulate Storyline Essential Training (2021)",
    "Artificial Intelligence (AI) – Basics",
    "Artificial Intelligence and Application Security",
    "Artificial Intelligence and Business Strategy: Case Studies",
    "Artificial Intelligence and Humanity",
    "Artificial intelligence beyond engineering",
    "Artificial Intelligence Essentials: Responsible AI",
    "Artificial intelligence for human resources",
    "Artificial Intelligence: The Big Picture of AI",
    "Attention Mechanism",
    "Audit and Due Diligence Foundations",
    "Auditing Design Systems for Accessibility",
    "AutoCAD: Advanced Features",
    "Automate Your Workflows with Generative AI",
    "Automation",
    "Automation Explained",
    "Automation: Executive Briefing",
    "AWS Certified AI Practitioner (AIF-C01): Applications of Foundation Models",
    "AWS Certified AI Practitioner (AIF-C01): Fundamentals of AI and ML",
    "AWS Certified AI Practitioner (AIF-C01): Fundamentals of Generative AI",
    "AWS Certified AI Practitioner (AIF-C01): Guidelines for Responsible AI",
    "AWS Certified AI Practitioner (AIF-C01): Security, Compliance, and Governance for AI Solutions",
    "AWS Certified Cloud Practitioner (CLF-C01) Cert Prep: 1 Cloud Concepts",
    "AWS Certified Cloud Practitioner (CLF-C02): Cloud Foundations and Compute",
    "AWS Certified Solutions Architect - Associate (SAA-C03): Certification Essentials",
    "AWS Solutions Architecture Foundations",
    "Azure AI Tips for Developers: Securing Your Data",
    "B2B Sales Strategy: Pre-call Prep for Virtual or In-Person Deals",
    "Basics of Data Visualization Analysis",
    "Basics of time management",
    "Become an AI-Powered People Manager",
    "Becoming a Digital Nomad",
    "Becoming a Product Manager: A Complete Guide",
    "Becoming an Inspiring Mentor",
    "Becoming the Manager that Your Team Wants",
    "Beginner's Guide to Project Management",
    "Being a Good Mentee",
    "Being Positive at Work",
    "Best Practices for Managing Global Projects",
    "Big data: Active listening",
    "Big Data: Executive Briefing",
    "Bill George on Self-Awareness, Authenticity, and Leadership",
    "Blockchain",
    "Blockchain Basics",
    "Blockchain Explained",
    "Blockchain: Executive Briefing",
    "Body Language Secrets for Powerful Presentations",
    "Boost Your Productivity with Microsoft Copilot",
    "Boosting innovation capabilities with artificial intelligence",
    "Brainstorming Tools",
    "Build a team that is at the forefront of AI innovation",
    "Build Your Communication Skills as a Frontline Manager",
    "Building a Better To-Do List",
    "Building a Collaborative Team Culture with AI",
    "Building a Flexible Career",
    "Building a HIPAA Compliance Program",
    "Building Accountability into Your Culture",
    "Building an Adaptability Mindset in the Age of AI",
    "Building Generative AI Applications with Amazon Bedrock",
    "Building Optimism for Performance and Well-Being",
    "Building Resilience (2014)",
    "Building Self-Confidence",
    "Building Statistical Summaries with R",
    "Building Trust",
    "Building Your Innovation Skills",
    "Built-in Machine Learning in the Wolfram Language",
    "Business Benefits Realization Foundations",
    "Business Collaboration in the Modern Workplace",
    "Business English Basics: Small Talk",
    "Business English Basics: Structuring Emails",
    "Business English: TOEIC Test Preparation – Speaking",
    "Careers in Supply Chain and Operations",
    "Case studies of the use of AI in various business areas",
    "CCSK Cert Prep: 4 Data Security for Computing",
    "Cert Prep: Excel Associate - Microsoft Office Specialist for Microsoft 365 Apps",
    "Cert Prep: PowerPoint 2016 Microsoft Office Specialist (77-729)",
    "Cert Prep: Word Expert - Microsoft Office Specialist for Microsoft 365 Apps",
    "Certified Analytics Professional (CAP) Cert Prep: Domains 5–7",
    "Certified Cloud Security Professional (CCSP) Exam Tips",
    "Challenge Your Mindset for Better Mental Performance",
    "Challenges and Opportunities for AI in Leadership",
    "Change Leadership",
    "Change Management for Projects",
    "Change Management Foundations",
    "Change Management Success: The People, Processes, and Communication",
    "Change Management Tips for Individuals",
    "Change Management Tips for Leaders",
    "Change Management with Limited Resources",
    "Change Management: Basics",
    "Change Management: Evaluating Impact and Organizational Readiness",
    "Change Management: Getting Started",
    "Change Management: Plan on a Page",
    "Change Management: Roadmap to Execution",
    "Change Management: Roadmap to Planning",
    "Charlene Li on Digital Leadership",
    "Charting Your Course for Leadership Success",
    "ChatGPT and Generative AI: The Big Picture",
    "ChatGPT and Power BI",
    "ChatGPT Basic Course",
    "ChatGPT: Create GPTs optimized for your business",
    "Choosing the Right Project Management Certification for Your Career",
    "Chris Korn, Digital Character Design",
    "Cisco Certified CyberOps Associate (200-201) Cert Prep: 5 Security Policies and Procedures",
    "Cloud Computing Explained",
    "Cloud Storage Concepts: Services, Cost Control, and Security",
    "Cloud: Executive Briefing",
    "Coaching Your Team to Think and Act Strategically",
    "Cognitive Technologies: The Real Opportunities for Business",
    "Collaboration and Self Management in Agile Environments",
    "Collaboration Principles and Process (2018)",
    "Collaborative Leadership",
    "Combating Burnout with Mindfulness",
    "Common Mistakes Companies Make in Market Research",
    "Communicating about Culturally Sensitive Issues",
    "Communicating Employee Rewards",
    "Communicating with Confidence",
    "Communication Foundations (2018)",
    "Communication in Teamwork",
    "Communication Skills for Modern Management",
    "Communication Tips",
    "Communication Tips to Accelerate Your Career",
    "Communication within Teams",
    "Conducting Research in a Post-Pandemic World",
    "Conflict Resolution Foundations",
    "Connecting Your Work to Your Purpose",
    "Construction Finance Fundamentals",
    "Construction Industry: Safety",
    "Construction Management: Introduction to Lean Construction",
    "Construction Management: Lean Strategies for Improvement",
    "Construction Management: Reading Civil Construction Drawings",
    "Controlling Unconscious Bias",
    "Conversations in Video Editing",
    "Copilot for Project Management: Automate Stakeholder Communications",
    "Copilot in Microsoft Teams: AI-powered collaboration",
    "Copilot in Outlook: Increase productivity",
    "Copilot in PowerPoint: From Prompt to Presentation",
    "Copilot in Teams: AI-Powered Collaboration",
    "Copilot Studio Getting Started",
    "Create a learning culture",
    "Create agents with Copilot Studio",
    "Create an effective influencer marketing strategy",
    "Create and Deliver Standout Technical Presentations",
    "Create calendars with Excel",
    "Creating a Career Plan",
    "Creating a Culture of Continuous Improvement",
    "Creating a Meeting Agenda",
    "Creating a Mograph Title Sequence: 2 Animating in After Effects",
    "Creating and Giving Business Presentations",
    "Creating API Documentation",
    "Creating Business and Industry Analysis for Financial Analysts",
    "Creating Canvas Apps with Power Apps",
    "Creating Change: Diversity and Inclusion in the Tech Industry",
    "Creating Flowcharts for Beginners",
    "Creating Fonts with Fontself, Illustrator, and Photoshop",
    "Creating Psychological Safety for Diverse Teams",
    "Creating Screen Capture Training",
    "Creating Your Personal Brand",
    "Creative Inspirations: Ed Emberley, Children's Book Illustrator",
    "Creative Inspirations: Kit Hinrichs, Graphic Designer",
    "Creative Inspirations: Margo Chase, Graphic Designer",
    "Creative Inspirations: Ze Frank, Comedic Digital Savant",
    "Creativity Boot Camp",
    "Crisis communication in social media",
    "Critical and Analytical Thinking Skills in Data Literacy: Executive Briefing",
    "Critical Thinking",
    "Critical Thinking and Problem Solving",
    "Critical Thinking for Better Judgment and Decision-Making",
    "Critical Thinking for More Effective Communication",
    "Critical Thinking for New Managers",
    "Crowdfunding Campaigns for Independent Film",
    "Crunch Time: How to Be Your Best When It Matters Most (getAbstract Summary)",
    "Curiosity Flywheels: How to Create Great Ideas",
    "Customer Experience (CX) Foundations",
    "Customer Experience (CX) Trends",
    "Customer Insights and Consumer Analytics for Organizations: Concepts",
    "Customer Insights and Consumer Analytics for Organizations: Tools and Analysis",
    "Customer Service: Call Control Strategies",
    "Customer Service: Handling Abusive Customers",
    "Customer Service: Knowledge Management",
    "Cyber Security Essentials: Your Role in Protecting the Company",
    "Cyber Supply Chain Risk Management: Designing, Deploying, and Maintaining Secure Supply Chain Programs",
    "Cybersecurity Careers: Become a Security Engineer",
    "Cybersecurity Careers: Build Your Brand in Cybersecurity",
    "Cybersecurity Foundations",
    "Cybersecurity in the workplace",
    "Cybersecurity risk analysis",
    "Cybersecurity: Key Policies and Resources",
    "Daily Habits for Effective People Management",
    "Data",
    "Data Analytics",
    "Data Analytics Explained",
    "Data Analytics for Students (2020)",
    "Data Governance: Understanding Data Quality and Normalization",
    "Data Literacy: Exploring and Describing Data",
    "Data Management Essential Training",
    "Data Science Foundations: Knowledge Graphs",
    "Data Science Fundamentals: The Basics",
    "Data Science: Executive Briefing",
    "Data Science: The Big Picture",
    "Data Storytelling: Moving Beyond Static Data Visualizations",
    "Data Strategy",
    "Data Visualization",
    "Data Visualization Explained",
    "Data Visualization: Best Practices",
    "Data Visualization: Storytelling",
    "Data: Executive Briefing",
    "Databases: Executive Briefing",
    "Data-Driven Decision-Making for the Real World",
    "Dealing with Microaggression as an Employee",
    "Deep Learning: The Big Picture",
    "Deep Work: Rules for Focused Success in a Distracted World (Blinkist Summary)",
    "De-Escalating Conversations for Customer Service",
    "Delegate Without Feeling Overwhelmed",
    "Delivery Tips for Speaking in Public",
    "Demonstrating the Business Value of Power Automate (PL-900)",
    "Design for Additive Manufacturing: FDM",
    "Design Thinking Explained",
    "Design Thinking: Prototyping (2016)",
    "Designing a Presentation (2021)",
    "Designing and Implementing Effective Cybersecurity Controls",
    "Designing Workplaces for Employee Engagement",
    "Develop Blockbuster Story Ideas That Sell",
    "Develop mental agility",
    "Developing a Critical Thinking Mindset",
    "Developing a Feedback Mindset to Accelerate Your Career",
    "Developing an Agile Mindset: Executive Briefing",
    "Developing Android Apps: My First App",
    "Developing Business Partnerships",
    "Developing Cross-Cultural Intelligence (2016)",
    "Developing Your Creativity as a Leader",
    "DevOps in Hard Places",
    "DevOps Tips",
    "DevOps: The Big Picture",
    "DevSecOps: The Big Picture",
    "Digital Accessibility for the Modern Workplace",
    "Digital Body Language",
    "Digital Transformation",
    "Digital Transformation Foundations",
    "Digital Transformation Tips",
    "Disrupting Yourself",
    "Diversity and Inclusion in a Global Organization",
    "Docker and Kubernetes: The Big Picture",
    "Drawing Foundations: Figure",
    "Drawing Foundations: Fundamentals",
    "Driving Organizational Accountability for Diversity, Equity, Inclusion and Belonging",
    "DSLR Video Tips: Technical Knowledge",
    "Easily Estimate Projects and Products",
    "Eat Their Lunch: Winning Customers Away from the Competition",
    "Economics for Everyone: Housing Markets in Crisis",
    "Efficient Time Management",
    "Elearning Essentials: Instructional Design",
    "Electrical Systems: Communications and Data",
    "Emotional Intelligence Basics",
    "Encoder-Decoder Architecture",
    "Engineering Drawings for Manufacturing",
    "Enhance your communication skills with generative AI",
    "Enterprise Cloud Strategy: Planning",
    "Enterprise Cloud Strategy: The Big Picture",
    "Enterprise Data Modeling: Getting Started",
    "Enterprise Platforms: Executive Briefing",
    "Enterprise Security: Executive Briefing",
    "Ergonomics 101",
    "Essential Spanish in Two Hours with Paul Noble",
    "Ethical Hacking: Vulnerability Analysis",
    "Ethics in Cybersecurity",
    "Ethics in the Age of Generative AI",
    "ETL in Python and SQL",
    "Everything You Need to Know about the AWS Certified AI Practitioner Exam",
    "Exam Preparation: Basic Information Technology Engineer Exam Information Processing",
    "Exam Preparation: Basic Information Technology Engineer Exam Project Management",
    "Excel 2010: Charts",
    "Excel 2013: Trucos",
    "Excel 2016: Formatting",
    "Excel Business Intelligence 2: Data Modeling (365/2019)",
    "Excel curated worksheet functions",
    "Excel Essential Training (Microsoft 365)",
    "Excel Essential Training (Microsoft 365) (2022)",
    "Excel for Beginners: Conditional Formatting",
    "Excel for Beginners: Pivot Tables (365/2019)",
    "Excel in the Real World",
    "Excel Quick Tips",
    "Excel Quick Tips (2023)",
    "Excel Spreadsheet Design: Extreme Makeover",
    "Excel Supply Chain Analysis: Solving Inventory Problems",
    "Excel Supply Chain Analysis: Solving Procurement Problems",
    "Excel Supply Chain Analysis: Solving Transportation Problems",
    "Excel with Copilot: AI-Driven Data Analysis",
    "Excel: Building a 13-Week Cash Flow",
    "Excel: Creating Business Budgets",
    "Excel: Dashboards for beginners",
    "Excel: Data Analysis (365/2019)",
    "Excel: Introduction to Formulas and Functions",
    "Excel: Macros in Depth",
    "Excel: PivotTable Tips",
    "Excel: Power Pivot for Beginners",
    "Excel: Power Pivot（365/2019）",
    "Excel: Power Query for Beginners",
    "Excel: Search Functions Application",
    "Excel: Setting Up a Database (Microsoft 365)",
    "Excel: Tips and Tricks (2023)",
    "Excel: VLOOKUP and XLOOKUP for Beginners",
    "Executing a Program Increment",
    "Executing a Team Iteration",
    "Explore Microsoft 365 Copilot",
    "Explore Power BI with ChatGPT",
    "Extended Reality & the Metaverse Explained",
    "Extended Reality (XR) and the Metaverse: Executive Briefing",
    "External Communication Skills for Leaders",
    "Facilitating Effective Communication with Others",
    "Features and Functions in SAP Materials Planning",
    "Filmmaking Forum: Conversations",
    "Finance for non-finance leaders",
    "Financial Adulting",
    "Financial Analysis: Making Business Projections",
    "Financial Freedom: A Proven Path to All the Money You Will Ever Need",
    "Financial Modeling and Forecasting Financial Statements",
    "Find Your Project Management Style",
    "Finding Your Time Management Style",
    "First Look: Amazon Bedrock",
    "First Look: Azure OpenAI Services",
    "Five Ways to Control Your Time",
    "Forecast Answers to Agile Team Questions",
    "Forecast the #NoEstimates Way",
    "Forecasting for Agile Teams",
    "Fostering Effective Team Collaboration and Communication",
    "Foundations of Machine Learning Engineering",
    "Foundations of Statistics and Probability for Machine Learning",
    "Foundations of the Fourth Industrial Revolution (Industry 4.0)",
    "Free to Focus (Blinkist Summary)",
    "Fundamentals of Agentic AI: Business Implications and Ethical Insights",
    "Fundamentals of Artificial Intelligence (AI): Machine Learning",
    "Fundamentals of Artificial Intelligence: Thinking Machines",
    "Fundamentals of Competitive Social Transformation: Business Sustainability",
    "Fundamentals of Finance: Economic-Financial Terminology",
    "Fundamentals of generative artificial intelligence",
    "Fundamentals of project management",
    "Fundamentals of Statistics: Probability",
    "Fundamentals of Statistics: The Basics",
    "Fundamentals of Teamwork",
    "Gaining Internal Buy-In for Elearning Training",
    "GDPR Compliance: Essential Training",
    "General Security Concepts for CompTIA Security+",
    "Generative AI Applications with Amazon Bedrock",
    "Generative AI for Business Leaders",
    "Generative AI for Improving Feedback",
    "Generative AI Foundations: Generative AI in Action",
    "Generative AI Foundations: Getting Started",
    "Generative AI Foundations: Prompt Engineering",
    "Generative AI in HR",
    "Generative AI: Advanced Thinking Online Search",
    "Generative AI: The Evolution of Thoughtful Online Search",
    "Generative AI: Working with Large Language Models",
    "German – the right way",
    "Get a Job in Marketing",
    "Get Hired and Excel in your Career with Walmart's Chief People Officer",
    "Get It Done: Surprising Lessons from Motivation Science (Book Bite)",
    "Get started with Power BI",
    "Get Started with QuickHelp",
    "Get started with the Microsoft Copilot mobile app",
    "Get started with Word 2019",
    "Get to know LinkedIn",
    "Getting Ahead: How to Advocate for Your Promotion",
    "Getting Started as a LinkedIn Learning Admin",
    "Getting Started as a Project Scheduler",
    "Getting Started on Prompt Engineering with Generative AI",
    "Getting Started with Autonomous Agents in Copilot Studio (No Code Required)",
    "Getting Started with Copilot Pro",
    "Getting Started with Delta Lake on Databricks",
    "Getting Started with Docker",
    "Getting Started with Kubernetes",
    "Getting Started with NGINX",
    "Getting Started with Power BI",
    "Getting Started with Power BI (2023)",
    "Getting Started with the Databricks Lakehouse Platform",
    "Getting Things Done",
    "GitHub Fundamentals",
    "GitHub Issues and Projects for Teams",
    "Global Data Stewardship",
    "Graphic Design Careers: First Steps",
    "Graphic Design Foundations: Ideas, Concepts, and Form",
    "Graphic Design: Logo Design Tricks",
    "Gretchen Rubin on Creating Great Workplace Habits",
    "Hands-On AI: Knowledge Graphs for Generative AI Use Cases",
    "Happiness and Well-Being at Work: Series",
    "Health: Your Best Talent",
    "Hiring an Employee for Managers",
    "Hoshin Planning",
    "How AI Is Transforming Pharma: From R&D to Care Delivery",
    "How Business English Speakers Link Phrases",
    "How Getting Curious Helps You Achieve Everything",
    "How Managers Create a Culture of Belonging",
    "How technology drives sustainability",
    "How to Be a Good Mentee and Mentor",
    "How to Be More Inclusive",
    "How to Boost Your Productivity with AI Tools",
    "How to communicate within the team",
    "How to create easy-to-read reports in Power BI",
    "How to Generate Marketing Leads with AI",
    "How to Get Things Done Ahead of Deadlines",
    "How to Give Feedback People Can Actually Use",
    "How to Have Difficult Conversations",
    "How to Have Productive One-on-One Meetings",
    "How to identify your purpose",
    "How to Make a Persuasive Business Presentation",
    "How to Make Strategic Thinking a Habit",
    "How to manage emotions at work",
    "How to Manage Lean Six Sigma Projects: Part I",
    "How to Manage Lean Six Sigma Projects: Part II",
    "How to Motivate Your Sales Teams",
    "How to Organize Your Time and Your Life",
    "How to Research and Write Using Generative AI Tools",
    "How to Research and Write Using Generative AI Tools (2023)",
    "How to Resolve Conflict and Boost Productivity through Deep Listening",
    "How to Save Face in a Negotiation",
    "How to Speak Smarter When Put on the Spot",
    "How to take care of mental health while working from home",
    "How to Think Strategically",
    "How to Train Your Brain for Maximum Growth",
    "How to use AI to change jobs and careers",
    "How to Use Critical Thinking to Refine Judgment and Decision Making",
    "How to Use Data Visualization to Make Better Decisions—Faster",
    "How to Use Generative AI: Building an AI-First Mindset",
    "How to Use LinkedIn Learning",
    "How to Win Trust and Connect Masterfully",
    "How to Work Smarter, Not Harder: Save Time and Money and Increase Productivity",
    "HR and Digital Transformation",
    "Human Resources and the Future of Work: Upskill, Reskill and Skills of the Future",
    "Human Resources: Using Metrics to Drive HR Strategy",
    "Human-Centered Leadership",
    "Hybrid Project Management: Do What Works",
    "Hyperfocus (Blinkist Summary)",
    "Identifying SaaS Operational Challenges for the Business",
    "Illustrator 2021 Essential Training",
    "Illustrator Draw: Working Mobile",
    "Implement CI/CD and DevOps in Microsoft Fabric",
    "Implementing a Lean Management System",
    "Implementing Change Effectively",
    "Implementing Data Visualizations",
    "Implementing the Metaverse",
    "Importance of Innovation: Executive Briefing",
    "Impromptu Speaking",
    "Improve Business Process Modeling with Generative AI",
    "Improve your TOEIC score with ChatGPT",
    "Improving Engineering Communications in Product Design",
    "Improving Your Conflict Competence",
    "Improving Your Leadership Communications",
    "Improving Your Listening Skills",
    "Improving Your Memory",
    "Improving Your Thinking",
    "Incident Response: Containment, Eradication and Recovery",
    "Inclusive Tech: Breaking Bias in Tech",
    "Industrial Design Foundations",
    "Influence Skills for Leaders and Managers",
    "Information Management: Document Security",
    "Informational Interviewing",
    "Innovation in the Workplace",
    "Innovative Customer Service Techniques",
    "Inside the Mind of an Aspiring Data Scientist",
    "Instructional Design: Adult Learners",
    "Intelligent Automation Foundations",
    "Interactivity in Data Visualizations",
    "Intermediate SQL for Data Scientists (2021)",
    "Internal audits according to ISO 9001",
    "International SEO",
    "Introducing Robotic Process Automation",
    "Introduction to AI",
    "Introduction to Amazon SageMaker",
    "Introduction to Artificial Intelligence",
    "Introduction to Artificial Intelligence (2023)",
    "Introduction to ChatGPT",
    "Introduction to Composite Manufacturing",
    "Introduction to Conversational AI",
    "Introduction to Data",
    "Introduction to Data Analytics 1: The Basics",
    "Introduction to Data Science: Understanding the Basics",
    "Introduction to Data Visualization",
    "Introduction to Disciplined Agile",
    "Introduction to GenAI and LLMs in Cloud Operations",
    "Introduction to Generative Imaging with Artificial Intelligence",
    "Introduction to Geometric Dimensioning and Tolerancing",
    "Introduction to Information Security",
    "Introduction to Information Security within Cloud Computing",
    "Introduction to ISO 9001",
    "Introduction to IT Asset Management (ITAM)",
    "Introduction to Microsoft Copilot",
    "Introduction to Prompt Engineering for Generative AI",
    "Introduction to Quantum Computing",
    "Introduction to Risk Management",
    "Introduction to Salesforce Certified Platform Developer I",
    "Introduction to SAP BI/BW",
    "Introduction to the Microsoft 365 Fundamentals (MS-900) Exam",
    "Introduction to the Splunk Core Certified User Certification",
    "Introduction to the Toyota Production System",
    "Introduction to the use of generative AI for managers",
    "Introduction to Transact-SQL",
    "Introduction to Web Design and Development",
    "Inventory Management Foundations",
    "Investing in Human Skills in the Age of AI",
    "ISACA Certified Information Systems Auditor (CISA) Cert Prep",
    "IT Security: Operations and Incident Response – CompTIA Security+ (SY0-601) Part 9",
    "Japanese, Part 5: Using Casual Speech in Different Contexts",
    "Jira Fundamentals",
    "Job Skills: Learning the Basics",
    "Job Skills: Supply Chain and Operations",
    "Kanban for Agile/Scrum Practitioners",
    "Key Account Management",
    "Kids Photography: Newborns",
    "Kim Lee: Digital and Physical Production and Design",
    "Knowledge Graph Data Engineering for Generative AI Use Cases",
    "Layout and Composition: Marketing Material/Collateral",
    "Lead with Vulnerability without Sacrificing Leadership Effectiveness",
    "Leadership Foundations: Leadership Styles and Models",
    "Leadership Skills for The Future",
    "Leadership through Feedback",
    "Leading In Every Direction",
    "Leading Organizations: Ten Timeless Truths (getAbstract Summary)",
    "Leading Planning and Review Meetings",
    "Leading Productive Meetings",
    "Leading with emotional intelligence",
    "Leading with Innovation",
    "Leading with Innovation in the Age of AI",
    "Leading with Stories",
    "Leading with Values",
    "Lean Administration – More efficiency in the office",
    "Lean and Agile Enterprise Architecture: Getting Started",
    "Lean Foundations",
    "Lean Foundations: 5S",
    "Lean Foundations: Lean Daily Management Systems",
    "Lean Inventory Management",
    "Lean Six Sigma for a Sustainable Future",
    "Lean Six Sigma Foundations",
    "Lean Six Sigma: Analyze, Improve, and Control Tools",
    "Lean Six Sigma: Define and Measure Tools",
    "Lean Technology Strategy: Building High-Performing Teams",
    "Lean Technology Strategy: Running Agile at Scale",
    "Learn Business English in English: Conduct Online Meetings",
    "Learn Business English in English: Create an English Email",
    "Learn Confluence",
    "Learn Databricks GenAI",
    "Learn Excel (Office 365/Microsoft 365)",
    "Learn how to consult with people that lead to problem solving",
    "Learn in 1 Minute: 10 Tricks for Microsoft Copilot",
    "Learn in 1 Minute: The 10 Best ChatGPT Tricks",
    "Learn logo design techniques",
    "Learn Mailchimp",
    "Learn Word 2019",
    "Learning 3D Printing",
    "Learning Adobe Spark Post",
    "Learning Amazon Web Services (AWS) for Developers",
    "Learning Computer Security and Internet Safety",
    "Learning Conversion Copywriting",
    "Learning Data Analytics Part 2: Extending and Applying Core Knowledge",
    "Learning Data Analytics: 1 Foundations",
    "Learning Data Science",
    "Learning Data Visualization",
    "Learning Design Research",
    "Learning Design Thinking",
    "Learning Design Thinking: Lead Change in Your Organization",
    "Learning DocuSign",
    "Learning Excel 2019",
    "Learning Excel Desktop (Microsoft 365)",
    "Learning Excel: Data Analysis",
    "Learning How to Increase Learner Engagement",
    "Learning Industrial Automation",
    "Learning Jira (Cloud Edition)",
    "Learning Jira Software",
    "Learning Microsoft 365 (Office 365)",
    "Learning Microsoft 365 Copilot for Work",
    "Learning Microsoft Project",
    "Learning Microsoft Teams for Education",
    "Learning Minitab",
    "Learning Minitab (2021)",
    "Learning Moodle 3.6",
    "Learning NotebookLM",
    "Learning Outlook Desktop (Microsoft 365) (2020)",
    "Learning PLC Ladder Logic: 1 The Basics",
    "Learning Power BI Desktop",
    "Learning PowerPoint Desktop (Microsoft 365)",
    "Learning Python (2021)",
    "Learning SAP Production Planning",
    "Learning SketchUp Free (2023)",
    "Learning the Truth About Agile Versus Waterfall",
    "Learning to Teach Online",
    "Learning Ubuntu Desktop",
    "Learning Video Production and Editing",
    "Learning Word Desktop (Microsoft 365)",
    "Level Up: Python",
    "Leverage Excel data in Power BI",
    "Leverage Generative AI to Streamline Processes and Increase Efficiency as a Manager",
    "Leveraging Agentic AI in HR",
    "Leveraging Generative AI for Project Management: Strategic Insights and Future Trends",
    "Leveraging Generative AI in Finance and Accounting",
    "Leveraging Neuroscience in the Workplace",
    "Leveraging the Power of Social Intelligence in the Age of AI",
    "LinkedIn AI Academy AI-100: 1 Demystifying AI",
    "Linux Administration with Ansible: Advanced Ansible Automation",
    "Linux: System Maintenance",
    "Listen and Learn from Failure",
    "Listening better",
    "Log, Monitor, and Debug Data Pipelines with Python",
    "Logo Design: Breaking Down the Process",
    "Looking into the Mirror: Using Self-Awareness to Excel at Work",
    "Machine Learning Basics",
    "Machine Learning with Python: Foundations",
    "Machine Learning with Scikit-Learn",
    "Machine Learning: Executive Briefing",
    "macOS Catalina Essential Training",
    "Make the Move to BrainStorm",
    "Making Data into Something You Can See",
    "Making Data-informed Decisions: Executive Briefing",
    "Making Money with Branded Content for Creators",
    "Making Teamwork Work as a Leader",
    "Manage projects in Microsoft 365",
    "Manage your data in Microsoft 365",
    "Managing a Cross-Functional Team",
    "Managing a Graph Database with Amazon Neptune",
    "Managing Burnout",
    "Managing Change on an Agile Project",
    "Managing Data with Microsoft 365",
    "Managing Employee Performance Problems",
    "Managing IT Services with ITIL®: Executive Briefing",
    "Managing Meetings",
    "Managing Multiple Projects",
    "Managing Project Stakeholders",
    "Managing Stress",
    "Managing Stress (2019)",
    "Managing Stress for Positive Change",
    "Managing Teams (2018)",
    "Managing Time-Constrained Projects with Microsoft Project",
    "Managing Up",
    "Managing Your Finances as a Creator",
    "Managing Your Time",
    "Market Research: B2B",
    "Marketing: Copywriting for Social Media",
    "Mastering Complexity: Essential Skills for Project Managers",
    "Mastering Self-Motivation",
    "Measuring Business Performance",
    "Media training: Preparing and succeeding in an interview",
    "Mentorship, Sponsorship, and Lifting Others as You Climb",
    "Meshmixer: Additive Manufacturing Job Preparation",
    "Michelle Kaufmann's Platinum LEED Home Remodel: Start to Finish",
    "Microsoft 365 Copilot Getting Started",
    "Microsoft 365 Copilot reinvents workflows",
    "Microsoft 365 Copilot: Tips for Writing Prompts Well",
    "Microsoft 365 for Administrators: Supporting Users",
    "Microsoft 365 Fundamentals (MS-900) Cert Prep: 2 Core Microsoft 365 Services and Concepts",
    "Microsoft 365: Automate your tasks with Robot Process Automation (RPA)",
    "Microsoft 365: Choose the Right Tool for the Job",
    "Microsoft Azure AI Fundamentals (AI-900): Artificial Intelligence Workloads and Considerations",
    "Microsoft Fabric Basic Concepts and Configuration",
    "Microsoft Loop Basic Course",
    "Microsoft Loop for Beginners",
    "Microsoft Planner Essential Training",
    "Microsoft Planner Quick Tips",
    "Microsoft Power Apps Essential Training: The Basics",
    "Microsoft Power Apps: Using the Dataverse (Formerly the Common Data Service)",
    "Microsoft Power Automate Essential Training",
    "Microsoft Power Automate: Advanced Business Automation",
    "Microsoft Power Automate: Beyond the Basics",
    "Microsoft Power Platform Fundamentals (PL-900) Cert Prep: Core Components",
    "Microsoft Project Management: Choose the Right Tool for the Job",
    "Microsoft Teams and Outlook together: Maximize productivity (Office 365/Microsoft 365)",
    "Microsoft Teams Essential Training",
    "Microsoft Teams Essential Training (2022)",
    "Microsoft Teams for Team Owners",
    "Microsoft Teams Quick Tips",
    "Microsoft Teams: Video Conferencing & Live Events",
    "Microsoft Viva Essential Training (2023)",
    "Mindful Stress Management",
    "Mindful Working: 11 Ways to Improve How You Work",
    "Mindfulness for Beginners",
    "Mindfulness Practices",
    "Mini Tip: 10 Useful Tricks for Data Formatting in Excel",
    "Mistakes to Avoid When Managing Your Time",
    "Monte Carlo Simulation Fundamentals",
    "Multicloud Application Infrastructure as Code with Pulumi",
    "Nano tips for effective work in Microsoft Teams with Florian Sandmann-Reetz",
    "Nano Tips for Effortless Influence with Shadé Zahrai",
    "Nano Tips for Leveraging Technical Prompts Using ChatGPT with Lachezar Arabadzhiev",
    "Nano tips for meetings in Microsoft Teams with Florian Sandmann-Reetz",
    "Nano tips for Outlook with Florian Sandmann-Reetz",
    "Nano tips for PowerPoint with Florian Sandmann-Reetz",
    "Nano tips for repartee: Never again speechless with Vladislav Jachtchenko",
    "Nano tips for rhetoric: How arguments persuade with Vladislav Jachtchenko",
    "Nano tips for the new Outlook with Florian Sandmann-Reetz",
    "Nano Tips for Using ChatGPT for Business with Rachel Woods",
    "Nano Tips for Using Digital Marketing to Grow with Ross Simmonds",
    "Nano Tips to Foster a Growth Mindset and Mental Agility with Shadé Zahrai",
    "Nano Tips to Increase Productivity and Focus with Lillian Daniels",
    "Nano Tips to Sharpen Your Critical Thinking with ShadÃ© Zahrai",
    "Nano Tips to Sharpen Your Critical Thinking with Shadé Zahrai",
    "Nano Tips to Streamline Work Tasks Using Microsoft Copilot with Lachezar Arabadzhiev",
    "Nano tips to support an employee in burnout",
    "Nanotips for chats in Microsoft Teams with Florian Sandmann-Reetz",
    "Navigate High Stakes Challenges like a Leader",
    "Negotiating Your Job Offer and Salary",
    "Network Basics 1: Theory for Practice",
    "Nine Habits of Highly Confident People",
    "Node.js and Express Foundations",
    "Notion: Build a Project Management Dashboard",
    "NumPy Basics",
    "Occupational Safety and Health: Blood-Borne Pathogens",
    "Occupational Safety and Health: Hazard Communication",
    "Occupational Safety and Health: Slips, Trips, and Falls",
    "On the Job Site: Construction",
    "One-Minute Habits for Success",
    "OneNote: Take advantage of Copilot features",
    "OpenAI API for Python Developers",
    "Operational Excellence Foundations",
    "Operations Foundations: Total Productive Maintenance (TPM)",
    "Operations Management Foundations",
    "Operations Management Foundations (2015)",
    "Optimizing the Architect-Contractor Relationship",
    "Outlook Essential Training (Microsoft 365) (2023)",
    "Outlook Quick Tips",
    "Outlook tips for those in a hurry",
    "Outlook: Efficient Email Management (2022)",
    "Outlook: Email management tips (Microsoft 365)",
    "Outlook: Quick Tips",
    "Outlook: Streamline email management with Copilot",
    "Outlook: Time Management with Calendar and Tasks",
    "Outlook: Tips and Tricks",
    "Overcoming obstacles",
    "OWASP Top 10: #3 Injection and #4 Insecure Design",
    "Personality vs. Potential: How to Create and Achieve Meaningful Goals",
    "Persuasive Coaching",
    "Photoshop Basic Course: Photography",
    "Photoshop: Blending Modes",
    "Photoshop: Tips for Professionals",
    "Planning and Managing Enterprise-level Agile Transformations",
    "Planning Basics in SAP",
    "Platforms Explained",
    "PLC Memory Organization",
    "PLC Program Flow and Control Instructions",
    "PLC Sequencer Logic",
    "PLC: Industrial Sensors",
    "Pluralsight Learner: Getting Started",
    "Pluralsight Skills: Admin Onboarding",
    "Power Automate Getting Started",
    "Power Automate Quick Tips",
    "Power BI Data Methods (2019)",
    "Power BI Data Modeling with DAX",
    "Power BI Essential Training (2024)",
    "Power BI for Beginners: Data Analysis",
    "Power BI Fundamentals Talks",
    "Power BI hands-on course",
    "Power BI Quick Tips",
    "Power BI Quick Tips (2020)",
    "Power BI Top Skills",
    "Power BI Tricks",
    "Power BI: Dashboards for beginners",
    "Power Platform Foundations: The Big Picture",
    "PowerPoint Essential Training (Microsoft 365)",
    "PowerPoint Quick Tips",
    "PowerPoint: Audio and Video",
    "PowerPoint: Create slides in Copilot",
    "PowerPoint: From Outline to Presentation",
    "Practical Engineering",
    "Practical GitHub Copilot",
    "Practice Exam 1 for PMI: Project Management Professional (PMP)®",
    "Preparing to Get a Job in Data Analytics",
    "Presentation Tips",
    "Pricing Strategy Explained",
    "Prioritizing Tasks for Maximum Impact",
    "Prioritizing Your Tasks",
    "Problem Solving Across An Organization",
    "Problem-Solving for Founders",
    "Problem-solving techniques",
    "Process Improvement Foundations",
    "Process Mining for Robotic Process Automation",
    "Process Model Analysis",
    "Product Management First Steps",
    "Product Management: Building a Product Roadmap",
    "Product Management: Customer Development",
    "Product Marketing: Competitive Intelligence",
    "Product photography - basiscs",
    "Production Management Foundations",
    "Productivity Fundamentals: Kanban, Outlining, and Mind Mapping",
    "Productivity Tips for Creative Pros",
    "Productivity Tips: Finding Your Productive Mindset",
    "Programming Foundations: Algorithms",
    "Programming Foundations: Beyond the Fundamentals",
    "Programming Foundations: Fundamentals",
    "Programming Fundamentals: Software Testing and Quality Assurance (QA)",
    "Project Canvas: A Simple Framework to Learn Project Management Fundamentals",
    "Project Management for Business Process Improvement",
    "Project Management Foundations: Budgets",
    "Project Management Foundations: Communication",
    "Project Management Foundations: Ethics",
    "Project Management Foundations: Quality",
    "Project Management Foundations: Requirements",
    "Project Management Foundations: Risk",
    "Project Management Foundations: Teams",
    "Project Management Fundamentals",
    "Project Management Fundamentals (2018)",
    "Project Management Fundamentals: Budgeting",
    "Project Management Fundamentals: Risks",
    "Project Management Reinvented for Non-Project Managers",
    "Project Management Simplified",
    "Project Management Tips",
    "Project Management: Government Projects",
    "Project Management: Problem Solving",
    "Project Management: Solving Common Project Problems",
    "Project Management: Technical Projects",
    "Project Manager to Project Motivator: Unlock the Secrets of Strengths-Based Project Management",
    "Projection Mapping Union Station's History",
    "Prompt Engineering with ChatGPT",
    "Prompt Engineering with Gemini",
    "Prompt Engineering: How to Talk to the AIs",
    "Protecting Data for Analysis and Machine Learning",
    "Psychological Safety: Clear Blocks to Innovation, Collaboration, and Risk-Taking",
    "Public Speaking Foundations",
    "Putting ITIL® into Practice: Change Enablement",
    "Python 3: The Big Picture",
    "Python for Non-Programmers",
    "Python Quick Start",
    "Python: Object-Oriented Programming",
    "Quality Analytics Using Minitab",
    "Quality Management for Operational Excellence",
    "Quality standards in customer service",
    "Quantum Computing",
    "Quantum Computing: Executive Briefing",
    "R for Data Science: Analysis and Visualization",
    "Real-world Generative AI: Practical and Pragmatic Applications (Webinar)",
    "Redesigning How We Work in 2021",
    "Reputation Risk Management",
    "Resilience Strategies for Optimal Performance",
    "Responsible AI for Managers",
    "Revenue Enablement: Achieving Your Sales Targets with Scalable Strategies",
    "Reverse Engineering Foundations: Product Design",
    "Review and Manage the SAP MRP List",
    "Rising from Business Analyst to Business Leader",
    "Robotic Process Automation: Getting Started",
    "Sales Gamification",
    "Sales Management Foundations",
    "Sales Strategy: Key Account Growth with AI",
    "Salesforce Development: Fundamentals",
    "Salesforce Sales Representative Cert Prep",
    "Sanyin Siang on Strategic Mentoring",
    "SAP ABAP Programming Best Practices",
    "SAP Accounts Payable Boot Camp",
    "SAP ERP Essential Training",
    "SAP Financials Essential Training",
    "SAP S/4HANA - Basic Reporting Skills",
    "SAP S/4HANA Essential Training",
    "SAP S/4HANA: Beyond the Basics",
    "SAP SuccessFactors Performance and Goals Management",
    "Scaling Agile - Getting Started",
    "Scanimate: The Origins of Computer Motion Graphics",
    "Science-Based Habits for Modern Leadership",
    "Script Writing for Business Videos",
    "Security",
    "Security Controls: CIS Controls",
    "Security Explained",
    "Setting a Vision: How to Gain Clarity on Your Goals",
    "Setting Team and Employee Goals Using SMART Methodology",
    "Setting Up Psychological Safety in One-on-One Meetings",
    "SharePoint 2019: Trucos",
    "Sharepoint Online Essential Training: Beyond the Basics",
    "SharePoint Quick Tips",
    "Sharing Effective Visual Forecasts",
    "Sharon Ross: Character Designer for 2D Animation",
    "Simple Manager Tools that Cure the Under-Management Epidemic",
    "Simplified project management",
    "Six Sigma Basics",
    "Six Sigma Foundations",
    "Six Sigma: Black Belt",
    "Six Sigma: Green Belt",
    "Six Sigma: The Green Belt",
    "Six Skills to Develop Cultural Agility",
    "Sketch: Prototyping an Image Carousel",
    "Skills for Leading the Future of Work",
    "Sky Yogi: Relax and Stretch for a Better Flight",
    "Sleep Is Your Superpower",
    "Small Talk for Non-Native English Speakers",
    "Social Media Stories: Creative Strategies and Tips",
    "Software Development",
    "Software Development Explained",
    "Soon Yu on Creating Timeless Brands",
    "Spanish for Absolute Beginners",
    "Speaking Confidently and Effectively",
    "Stakeholder Management for Leaders and Managers",
    "Start a Business Online",
    "Start Young for Your Best Retirement",
    "Starting a Memorable Conversation",
    "Statistics Foundations 3: Using Data Sets",
    "Stay Lean with Kanban",
    "Staying Sharp: How to Keep Growing in Your Tech Career",
    "Story and Character Development for Animation",
    "Storytelling for engineering project communication",
    "Strategic Agility",
    "Strategic Focus for Managers",
    "Strategically Leading Lean Six Sigma Programs",
    "Strategy: A History (getAbstract Summary)",
    "Streamline your work with ChatGPT",
    "Streamline your work with Microsoft Copilot",
    "Streamlining Your Work with Microsoft Copilot",
    "Summarizing Data and Deducing Probabilities",
    "Supervised Learning Essential Training",
    "Supply Chain and Operations Management Tips",
    "Supply Chain Basics for Everyone",
    "Supply Chain Foundations: Analytics",
    "Supply Chain Foundations: Managing the Process",
    "Surveying Blockchain Technologies for Enterprise",
    "Sustainability & Technology: Executive Briefing",
    "Sustainability Explained",
    "Sustainability Fundamentals: The Basics",
    "Sway Essential Training",
    "Swift 6 Essential Training",
    "Systems Engineering with SysML",
    "Systems Thinking",
    "Tableau Supply Chain Dashboarding",
    "Teaching with Technology",
    "Teams: Streamline chats and meetings with Copilot",
    "Teamwork Essentials: Stand Out as a Valuable Team Member",
    "Teamwork Foundations",
    "Teamwork Foundations (with Audio Descriptions)",
    "Tech Career Skills: Effective Technical Communication",
    "Tech Ethics: Executive Briefing",
    "Tech on the Go: Avoiding Over-Engineering",
    "Tech Sense",
    "Tech Trends",
    "Techniques for Problem Solving",
    "Technology at a Glance: Ethics in AI",
    "Test Automation Foundations",
    "The 10 Essentials of Influence and Persuasion",
    "The 3-Minute Rule: Say Less to Get More",
    "The AI Developers Toolkit",
    "The AI-Driven Financial Analyst",
    "The Art of Impossible (Blinkist Summary)",
    "The Business Value of Action on Climate and Sustainability",
    "The Creative Spark: Nick Onken, Travel and Lifestyle Photographer",
    "The Data Analytics of Diversity, Inclusion, and Well-being",
    "The Data Science of Healthcare, Medicine, and Public Health",
    "The Foundations of NLP",
    "The Foundations of Six Sigma",
    "The foundations of the supply chain",
    "The Fundamentals of Effective Internal Communication",
    "The Future of AI for Finance and Accounting",
    "The Future of Work: The Necessary Skills of Your Future Workforce",
    "The Future of Workplace Learning: AI-Powered Personalization for Skills Development",
    "The Human Resources Hero",
    "The Leader’s Guide to Mindfulness (getAbstract Summary)",
    "The Motivation Code: Discover the Hidden Forces That Drive Your Best Work",
    "The Power of Lists to Get Stuff Done",
    "The Power of Questions to Stimulate Critical Thinking and Curiosity",
    "The Role of Leaders in Digital Transformation",
    "The Three Pillars of Effective Communication",
    "The Top 10 Project Management Mistakes—and How to Avoid Them",
    "The training minute: Designing and facilitating training courses",
    "The Value of Employee Resource Groups",
    "Think Again: The Art of Mental Flexibility (Book Bite)",
    "Think Faster, Talk Smarter: Master Impromptu Speaking",
    "Thinking Creatively",
    "Three Steps to Mental Well Being at Work",
    "Three Thought-Provoking Questions to Ask in Your Next Presentation",
    "Three Tips for Managing Egos and Difficult Emotions",
    "Thriving @ Work: Leveraging the Connection between Well-Being and Productivity",
    "Time Management for Busy People",
    "Time Management for Greater Meaning and Happiness",
    "Time Management for Managers",
    "Time Management Fundamentals",
    "Time Management Tips",
    "Time Management Tips: Communication",
    "Time Management Tips: Following Through",
    "Time Management Tips: Teamwork",
    "Time management with Outlook 2016",
    "Time Series Analysis and Forecasting with GPT-4o",
    "Tips to Boost Your Analytical Thinking",
    "Top 10 Apps for Enhanced Productivity",
    "Top 10 Skills for AI Engineer/AI Ops Engineers",
    "Top Ten AI Prompts",
    "Top Tips for Crafting Pitches that Inspire Action",
    "TQ Brain Hacks Series 1: Be Brain Friendly",
    "Train the Trainer",
    "Train Your Brain to Lead with Trust",
    "Train Your Brain to Unwind Stress and Anxiety Habits",
    "Train your critical thinking with generative AI",
    "Training Models with Amazon SageMaker",
    "Training Your Mind to Focus and Handle Distractions Better",
    "Transform Your Days with Strategic Time Blocking",
    "Transforming Business with AI Agents: Autonomous Efficiency and Decision-Making",
    "Transitioning from Scrum to Kanban",
    "Transitioning from Waterfall to Agile Project Management",
    "Transitioning Out of Your Job",
    "Travel Photography: Venice",
    "Twelve Myths about Data Science",
    "Understanding Adaptive Planning and Agile Requirements Definition Practices",
    "Understanding Agile Risk Management, Metrics, Stakeholder Management, and Agile Contracts",
    "Understanding and Prioritizing Data Privacy",
    "Understanding Augmented and Virtual Reality: An Introduction",
    "Understanding AWS and its Global Infrastructure",
    "Understanding Enterprise-level Agile Implementation and Agile Frameworks",
    "Understanding Hybrid Agile Project Management",
    "Understanding Lean and Value-driven Delivery",
    "Understanding Personal Protective Equipment (PPE)",
    "Understanding Statistical Models and Mathematical Models",
    "Understanding the Corporate Sustainability Reporting Directive (CSRD)",
    "Unity Medical Visualization: 03 Deployment and Usability",
    "Unleashing Social Intelligence in the Age of AI",
    "Unreal: CAD Data Visualization",
    "Up and Running with Azure Databricks",
    "Use AI to create a culture of team collaboration",
    "Use ChatGPT to learn English",
    "Use Your Strengths for Impact and Influence at Work",
    "Useful tips for Microsoft Teams",
    "User Experience Insights with Chris Nodder",
    "Using AI for Executive Sales Presentations",
    "Using AI in Research Projects",
    "Using Emotions to Leverage and Accelerate Change: A Guide for Leaders",
    "Using Microsoft Teams and Outlook Together: Maximizing Productivity (2020)",
    "Using Mindfulness to Help with Goal Setting",
    "Using Questions to Foster Critical Thinking and Curiosity",
    "Using Style Guides to Bridge Design and Development",
    "UX Research: An Audience Segmentation Case Study",
    "Value Stream Mapping in Visio",
    "Vault Architecture Fundamentals for Vault Associate (003)",
    "Video Post Productivity",
    "Visual Storytelling in PowerPoint",
    "Vulnerability Analysis: Common Vulnerabilities and Exploits",
    "Vulnerability Analysis: Vulnerability Lifecycle",
    "Web Motion: Animate a CSS Sprite Sheet",
    "Weekly ChatGPT Series",
    "What Business Leaders Need to Know about Web3 (+ Metaverse)",
    "What is AR/VR?",
    "What is Business Analysis?",
    "What Is Change Management?",
    "What is ChatGPT?",
    "What Is Disciplined Agile?",
    "What Is Generative AI?",
    "What Is Microsoft Copilot? An Overview of Microsoft’s AI Tools",
    "What is PM theory?",
    "What Is Program Management?",
    "What Is Programming?",
    "What Is SAFe: Scaled Agile for Enterprises",
    "What Is the Metaverse?",
    "What Project Managers Need to Know about Business Analysis",
    "Wildlife Photography: Nature Preserve",
    "Windows 10 Essential Training",
    "Windows 11 AI: Leveraging the Bundled Apps",
    "Windows 11 Essential Training (2021)",
    "Windows 11 Essential Training (2022)",
    "Windows 11 Essential Training (2023)",
    "Windows 8: Networking and Security",
    "Windows PowerShell Desired State Configuration",
    "Women in STEM",
    "Women Transforming Tech: Building Your Brand",
    "Word Essential Training (Microsoft 365) (2021)",
    "Word tips for those in a hurry",
    "Word: Create and edit documents in Copilot",
    "WordPress Advanced Course",
    "Work Smarter, Think Sharper, Live Better: 15 Tips for Igniting Your Potential",
    "Work with computers and mobile devices",
    "Working with Creatives",
    "Work-Life Blend: The New Work-Life Balance",
    "Writing Case Studies",
    "Writing Formal Business Letters and Emails",
    "Writing Great Content with Gen AI That Doesn't Sound Fake",
    "Writing White Papers",
    "You Need a Career Development Plan",
    "Your First After Effects Project",
    "Your Top AI Questions Answered: AI Literacy for Everyone",
    "Zoom Quick Tips"
]

# COMMAND ----------

df = spark.sql("SELECT Course_Name, Source_system, Data_And_Digital_Flag FROM corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl")
filtered_df = df.filter(df["Course_Name"].isin(courses)).dropDuplicates(["Course_Name", "Source_system", "Data_And_Digital_Flag"])
display(filtered_df)