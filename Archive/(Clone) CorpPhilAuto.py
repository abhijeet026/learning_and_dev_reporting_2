# Databricks notebook source
# {"job_name":"030-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ACTIVITYREPORTS-API-INGESTION-PREPROCESSING","batch_name":"CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ACTIVITYREPORTS-API-INGESTION","user_id":"sxb4435","sns_topic_arn":"arn:aws:sns:us-east-1:432372222409:CDP-US-Corporate-BU-Data-Digital-Learning","custom_notebook_path":"/Workspace/Repos/CORP-DDT-Learning/ddt-learning-CORP-DDT-Learning-Platforms/LinkedInLearning_API_Data_Extraction_Script","custom_notebook_param":"s3_bucket::tpc-aws-ted-prd-edpp-raw-corp-us-east-1,archive_location::corp_us_raw/DDTLearningAnalyticsHub/archive/LinkedInLearning/,folder_location::corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_ActivityReports/,entity_name::LinkedInLearning,linkedinlearning_secrets_arn::arn:aws:secretsmanager:us-east-1:432372222409:secret:CORP_DATA_DIGITAL_LINKEDIN_LEARNING_SECRETMANAGER-r3TROq,translation_hub_secrets_arn::arn:aws:secretsmanager:us-east-1:432372222409:secret:CORP-DATA-DIGITAL-TAKEDA-TRANSLATOR-HUB-SECRETMANAGER-DMuwFh,endpoint_name::activityreports,batch_name::CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ACTIVITYREPORTS-API-INGESTION,App_Id::CORP-DATA-DIGITAL,job_name::030-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ACTIVITYREPORTS-API-INGESTION-PREPROCESSING,sns_topic_arn::arn:aws:sns:us-east-1:432372222409:CDP-US-Corporate-BU-Data-Digital-Learning,user_id::diosel-enid.sanchez@takeda.com,isvideo:: ''False'',is_true:: ''False''"}'

# '{"job_name":"030-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION-PREPROCESSING","batch_name":"CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION","user_id":"sxb4435","sns_topic_arn":"arn:aws:sns:us-east-1:432372222409:CDP-US-Corporate-BU-Data-Digital-Learning","custom_notebook_path":"/Workspace/Repos/CORP-DDT-Learning/ddt-learning-CORP-DDT-Learning-Platforms/LinkedInLearning_API_Data_Extraction_Script","custom_notebook_param":"s3_bucket::tpc-aws-ted-prd-edpp-raw-corp-us-east-1,archive_location::corp_us_raw/DDTLearningAnalyticsHub/archive/LinkedInLearning/,folder_location::corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_Assets/,entity_name::LinkedInLearning,linkedinlearning_secrets_arn::arn:aws:secretsmanager:us-east-1:432372222409:secret:CORP_DATA_DIGITAL_LINKEDIN_LEARNING_SECRETMANAGER-r3TROq,translation_hub_secrets_arn::arn:aws:secretsmanager:us-east-1:432372222409:secret:CORP-DATA-DIGITAL-TAKEDA-TRANSLATOR-HUB-SECRETMANAGER-DMuwFh,endpoint_name::Assets,batch_name::CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION,App_Id::CORP-DATA-DIGITAL,sns_topic_arn::arn:aws:sns:us-east-1:432372222409:CDP-US-Corporate-BU-Data-Digital-Learning,user_id::diosel-enid.sanchez@takeda.com,isvideo::''False'',is_true::''False''"}'

# COMMAND ----------

# MAGIC %sql
# MAGIC     
# MAGIC -- UPDATE eds_us_lake_cdp.job_metadata
# MAGIC -- SET Notebook_Params = '{"job_name":"030-CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION-PREPROCESSING","batch_name":"CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION","user_id":"sxb4435","sns_topic_arn":"arn:aws:sns:us-east-1:432372222409:CDP-US-Corporate-BU-Data-Digital-Learning","custom_notebook_path":"/Workspace/Users/diosel-enid.sanchez@takeda.com/ddt-learning-corp-ddt-learning-platforms/LinkedInLearning_API_Data_Extraction_Script","custom_notebook_param":"s3_bucket::tpc-aws-ted-prd-edpp-raw-corp-us-east-1,archive_location::corp_us_raw/DDTLearningAnalyticsHub/archive/LinkedInLearning/,folder_location::corp_us_raw/DDTLearningAnalyticsHub/LinkedInLearning/LinkedInLearning_Assets/,entity_name::LinkedInLearning,linkedinlearning_secrets_arn::arn:aws:secretsmanager:us-east-1:432372222409:secret:CORP_DATA_DIGITAL_LINKEDIN_LEARNING_SECRETMANAGER-r3TROq,translation_hub_secrets_arn::arn:aws:secretsmanager:us-east-1:432372222409:secret:CORP-DATA-DIGITAL-TAKEDA-TRANSLATOR-HUB-SECRETMANAGER-DMuwFh,endpoint_name::Assets,batch_name::CDP-CORP-DATA-DIGITAL-LEARNING-LINKEDINLEARNING-ASSETS-API-INGESTION,App_Id::CORP-DATA-DIGITAL,sns_topic_arn::arn:aws:sns:us-east-1:432372222409:CDP-US-Corporate-BU-Data-Digital-Learning,user_id::diosel-enid.sanchez@takeda.com,isvideo::''False'',is_true::''False''"}',
# MAGIC -- Updated_Date_Time = current_timestamp()
# MAGIC -- WHERE job_id = '98878'

# COMMAND ----------

# %sql
# CREATE OR REPLACE VIEW corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl AS
# (
#   select Aud_Src_Sys_Id Source_system,Email,Course_Name,Course_Number,  Training_Date, 
#     case when (Duration_Hrs<>0 and Duration_Hrs is not null and Percentage_Complete<>0 and Percentage_Complete is not null) 
#       then cast((Duration_Hrs*100)/Percentage_Complete as decimal(10,2)) else 0 end Content_Duration_Hrs, 
#     Duration_Hrs Hrs_Completed,Course_Label,Course_Source,Date_of_Registration,Date_Completed,  Status, Percentage_Complete, 
#     Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,
#     Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,
#     orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,
#     case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,
#     case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg 
#       else case when (cntry is not null and trim(cntry)<>'') then cntry 
#         else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,
#     case when (cntry is not null and trim(cntry)<>'') then cntry 
#       else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,
#     tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,
#     Name,Inactive,Manager,TET as BU_Function 
#   from corp_us_mart.Txn_Mrt_Corp_DD_Learning_ACloudGuru_Glbl
#   union
#   select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date, Duration_Hrs Content_Duration_Hrs, 
#     case when (Duration_Hrs is not null) then Duration_Hrs else 0 end Hrs_Completed, Course_Label,Course_Source,
#     Date_of_Registration,Date_Completed, Status, Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,
#     calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,
#     worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,
#     len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,
#     case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,
#     case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg 
#       else case when (cntry is not null and trim(cntry)<>'') then cntry 
#         else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,
#     case when (cntry is not null and trim(cntry)<>'') then cntry 
#       else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,
#     tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,
#     Name,Inactive,Manager,TET as BU_Function 
#   from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl 
#   where Email is not null and Aud_Cur_Ind ='Y'
#   union
#   select Aud_Src_Sys_Id,Email,Course_Name,Course_Number,  Training_Date, Duration_Hrs Content_Duration_Hrs, 0 Hrs_Completed,
#     Course_Label,Course_Source,Date_of_Registration,  Date_Completed, Status, Percentage_Complete, Data_And_Digital_Topic,
#     Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,
#     empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,
#     cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,
#     case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,
#     case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg 
#       else case when (cntry is not null and trim(cntry)<>'') then cntry 
#         else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,
#     case when (cntry is not null and trim(cntry)<>'') then cntry 
#       else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,
#     tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,
#     Name,Inactive,Manager,TET as BU_Function 
#   from corp_us_mart.Txn_Mrt_Corp_DD_Learning_ExecOnline_Glbl
#   union
#   select Aud_Src_Sys_Id,Email,Course_Name_English,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs, Hrs_Completed,
#     Course_Label,Course_Source,Date_of_Registration, Completed_At Date_Completed, Status, Percentage_Complete, 
#     Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,
#     Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,
#     wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,
#     case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,
#     case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg 
#       else case when (cntry is not null and trim(cntry)<>'') then cntry 
#         else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,
#     case when (cntry is not null and trim(cntry)<>'') then cntry 
#       else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,
#     tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,
#     Name,Inactive,Manager,TET as BU_Function 
#   from corp_us_mart.Txn_Mrt_Corp_DD_Learning_LinkedInLearning_ActivityReports_Glbl 
#   where upper(trim(Content_type)) <> upper(trim('VIDEO'))
#   union
#   select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,Total_Hours Hrs_Completed,
#     Course_Label, Course_Source,Training_Date Date_of_Registration, Date_Completed,Status, Percentage_Complete, 
#     Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,
#     Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,
#     wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,
#     case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,
#     case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg 
#       else case when (cntry is not null and trim(cntry)<>'') then cntry 
#         else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,
#     case when (cntry is not null and trim(cntry)<>'') then cntry 
#       else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,
#     tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,
#     Name,Inactive,Manager,TET 
#   from corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightSkills_Content_Progress_Glbl
#   union
#   select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,Total_Hours Hrs_Completed,
#     Course_Label, Course_Source,Training_Date Date_of_Registration, Date_Completed,Status, Percentage_Complete, 
#     Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,
#     Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,
#     wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,
#     case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,
#     case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg 
#       else case when (cntry is not null and trim(cntry)<>'') then cntry 
#         else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,
#     case when (cntry is not null and trim(cntry)<>'') then cntry 
#       else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,
#     tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,
#     Name,Inactive,Manager,TET 
#   from corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightTQ_Content_Progress_Glbl
#   union
#   select Aud_Src_Sys_Id,Email,Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,
#     case when (Date_Completed is not null and Duration_Hrs is not null) then Duration_Hrs else 0 end Hrs_Completed, 
#     Course_Label, Course_Source,Date_of_Registration, Date_Completed,Status, Percentage_Complete, Data_And_Digital_Topic,
#     Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,
#     empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,
#     cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,
#     case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,
#     case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg 
#       else case when (cntry is not null and trim(cntry)<>'') then cntry 
#         else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,
#     case when (cntry is not null and trim(cntry)<>'') then cntry 
#       else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,
#     tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,
#     Name,Inactive,Manager,TET as BU_Function 
#   from corp_us_mart.Txn_Mrt_Corp_DD_Learning_QuickHelp_Glbl 
#   where lower(trim(type)) not in ('event')
#   union
#   select 'QuickHelpEvents' Aud_Src_Sys_Id,Email,Course_Name,'QHE' Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs,
#     case when (Date_Completed is not null and Duration_Hrs is not null) then Duration_Hrs else 0 end Hrs_Completed, 
#     Course_Label, Course_Source,Date_of_Registration, Date_Completed,Status, Percentage_Complete, Data_And_Digital_Topic,
#     Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,
#     empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,
#     cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,eml_prmry_wrk,
#     case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,
#     case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg 
#       else case when (cntry is not null and trim(cntry)<>'') then cntry 
#         else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,
#     case when (cntry is not null and trim(cntry)<>'') then cntry 
#       else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,
#     tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,
#     Name,Inactive,Manager,TET as BU_Function 
#   from corp_us_mart.Txn_Mrt_Corp_DD_Learning_QuickHelp_Glbl 
#   where lower(trim(type)) in ('event')
#   union
#   select Aud_Src_Sys_Id,Email,Course_Name_English Course_Name,Course_Number, Training_Date,Duration_Hrs Content_Duration_Hrs, 
#     Hrs_Completed , Course_Label, Course_Source,Date_of_Registration, Course_first_completion_date Date_Completed, Status, 
#     Percentage_Complete, Data_And_Digital_Topic,Data_And_Digital_Flag,calendar_quarter,Fiscal_Year,Fiscal_Quarter,
#     Fiscal_Quarter_StartDate,Calendar_Year,Calendar_Month,empl_id,on_leave,worker,actv_trm,sprvsry_org,job_titl,bsnss_titl,
#     job_profl,job_fmly,wrker_typ,nbr_of_drct_rprt,orig_hrd_dt,cntns_srvc_dt,len_of_srvc_in_yr_frm_cntns_srvc_dt,term_dt,
#     eml_prmry_wrk,case when (locon is not null and trim(locon)<>'') then locon else 'NA' end locon,locon_typ,
#     case when (cntry_reg is not null and trim(cntry_reg) <> '') then cntry_reg 
#       else case when (cntry is not null and trim(cntry)<>'') then cntry 
#         else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end end cntry_reg,
#     case when (cntry is not null and trim(cntry)<>'') then cntry 
#       else case when (locon is not null and trim(locon)<>'') then locon else 'NA' end end cntry,
#     tet,tet_1,tet_2,tet_3,tet_4,tet_5,tet_3_mngr,tet_3_mngr_email,tet_4_mngr,tet_4_mngr_email,tet_5_mngr,tet_5_mngr_email,
#     Name,Inactive,Manager,TET as BU_Function 
#   from corp_us_mart.Txn_Mrt_Corp_DD_Learning_Udemy_Glbl
# )

# COMMAND ----------

# %sql
# CREATE OR REPLACE VIEW corp_us_mart.txn_mrt_corp_ddt_learning_dashboard_vw_glbl AS
# (
# Select distinct 
# vw.Source_system,
# vw.Email,
# vw.Course_Name,
# vw.Course_Number,
# vw.Training_Date,
# vw.Content_Duration_Hrs as Content_Duration_Hrs_orig,
# concat(FLOOR(vw.Content_Duration_Hrs),':',FLOOR((vw.Content_Duration_Hrs - FLOOR(vw.Content_Duration_Hrs)) * 60), ':', FLOOR(((vw.Content_Duration_Hrs - FLOOR(vw.Content_Duration_Hrs)) * 60 - FLOOR((vw.Content_Duration_Hrs - FLOOR(vw.Content_Duration_Hrs)) * 60)) * 60)) AS Content_Duration_Hrs,
# vw.Hrs_Completed as Hrs_Completed_orig,
# concat(FLOOR(vw.Hrs_Completed),':',FLOOR((vw.Hrs_Completed - FLOOR(vw.Hrs_Completed)) * 60), ':', FLOOR(((vw.Hrs_Completed - FLOOR(vw.Hrs_Completed)) * 60 - FLOOR((vw.Hrs_Completed - FLOOR(vw.Hrs_Completed)) * 60)) * 60)) AS Hrs_Completed,
# vw.Course_Label,
# vw.Course_Source,
# vw.Date_of_Registration,
# vw.Date_Completed,
# vw.Status,
# vw.Percentage_Complete,
# vw.Data_And_Digital_Topic,
# vw.Data_And_Digital_Flag,
# vw.calendar_quarter,
# vw.Fiscal_Year,
# vw.Fiscal_Quarter,
# vw.Fiscal_Quarter_StartDate,
# vw.Calendar_Year,
# vw.Calendar_Month,
# vw.empl_id,
# vw.on_leave,
# vw.worker,
# vw.actv_trm,
# vw.sprvsry_org,
# vw.job_titl,
# vw.bsnss_titl,
# vw.job_profl,
# vw.job_fmly,
# vw.wrker_typ,
# vw.nbr_of_drct_rprt,
# vw.orig_hrd_dt,
# vw.cntns_srvc_dt,
# vw.len_of_srvc_in_yr_frm_cntns_srvc_dt,
# vw.term_dt,
# vw.eml_prmry_wrk,
# vw.locon,
# vw.locon_typ,
# vw.cntry_reg,
# vw.cntry,
# vw.tet,
# vw.tet_1,
# vw.tet_2,
# vw.tet_3,
# vw.tet_4,
# vw.tet_5,
# vw.tet_3_mngr,
# vw.tet_3_mngr_email,
# vw.tet_4_mngr,
# vw.tet_4_mngr_email,
# vw.tet_5_mngr,
# vw.tet_5_mngr_email,
# vw.Name,
# vw.Inactive,
# vw.Manager,
# vw.BU_Function,
# df.program Digital_Fluency_Program,
# df.Digital_Fluency_Topic,
# dr.Global_DDT_Role,
# dr.Job_Family DDT_Role_Job_Family
# from corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl vw
# left join corp_us_mart.Ref_mart_Corp_DD_Learning_DDT_Digital_Fluency_Program_Course_Mpng_vw_glbl  df
# on vw.course_name = df.course_name
# left join corp_us_mart.ref_Mrt_Corp_DD_Learning_DDT_role_based_learning_jrny_mpng_vw_glbl  dr
# on vw.course_name = dr.course_name
# where Date_of_Registration >= DATEADD(YEAR, -2, CURRENT_DATE()) and Date_of_Registration <= CURRENT_DATE()
# )

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
# MAGIC SET Data_And_Digital_Flag = 0
# MAGIC WHERE Data_And_Digital_Flag = "false"

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
# MAGIC SET Data_And_Digital_Flag = 1
# MAGIC WHERE Events_Code IN (
# MAGIC   "ZXNL53SD5JD",
# MAGIC   "Y3NXJDSVBBQ",
# MAGIC   "WWNYYRYTJL5",
# MAGIC   "WHNMM3N89ZV",
# MAGIC   "SBNW5N22XVB",
# MAGIC   "RHNHSBNJB8H",
# MAGIC   "R9NBY3M74LH",
# MAGIC   "MDNJZXB5T22",
# MAGIC   "J4NJTNN5CZN",
# MAGIC   "H8NMRZ2TQF4",
# MAGIC   "GBNBK4K2GQ4",
# MAGIC   "FBNPV2NTBY7",
# MAGIC   "C3NHHGSKDHS",
# MAGIC   "4TNNYK7763C",
# MAGIC   "4MN89VLS2GK",
# MAGIC   "35N398FHQB5",
# MAGIC   "2KNHC6QSB9N",
# MAGIC   "CBNPC9PF9XT",
# MAGIC   "H2N2PLRVQQF",
# MAGIC   "GHN7PLGGZFV"
# MAGIC )

# COMMAND ----------

# DBTITLE 1,Install deep-translator and langdetect (free)
# MAGIC %pip install deep-translator langdetect --quiet
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Translate Course_Name to English and MERGE (free - runs only when NULLs exist)
import pandas as pd
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from deep_translator import GoogleTranslator

cache_path = "s3://tpc-aws-ted-prd-edpp-lake-corp-us-east-1/corp_us_lake/DDTLearningAnalyticsHub/course_name_translation_cache"

# ── Check: are there any NULL Course_Name_English values? ──────────────
null_count = spark.sql("""
    SELECT COUNT(*) AS cnt
     FROM corp_us_mart.Txn_Mrt_Corp_DD_Learning_LinkedInLearning_ActivityReports_Glbl
    WHERE Course_Name_English IS NULL AND Course_Name != "" AND Course_Name is not null
""").collect()[0]['cnt']

if null_count == 0:
    print("✅ No NULL Course_Name_English values found — skipping translation.")
else:
    print(f"⚠️ Found {null_count} rows with NULL Course_Name_English — starting translation...")

    # ── Step 1: Get distinct course names needing translation ────────────
    courses_df = spark.sql("""
        SELECT DISTINCT Course_Name
        FROM corp_us_mart.Txn_Mrt_Corp_DD_Learning_LinkedInLearning_ActivityReports_Glbl
        WHERE Course_Name_English IS NULL
          AND Course_Name IS NOT NULL AND TRIM(Course_Name) != ''
    """).toPandas()
    print(f"Distinct course names to process: {len(courses_df)}")

    # ── Step 2: Split ASCII (English) vs non-ASCII (needs translation) ──
    courses_df['needs_translation'] = courses_df['Course_Name'].apply(
        lambda t: bool(re.search(r'[^\x00-\x7F]', t)))

    ascii_df     = courses_df[~courses_df['needs_translation']].copy()
    non_ascii_df = courses_df[ courses_df['needs_translation']].copy()
    print(f"ASCII-only (English): {len(ascii_df)}  → copy as-is")
    print(f"Non-ASCII (translate): {len(non_ascii_df)}  → Google Translate (free)")

    ascii_df['Course_Name_English_New'] = ascii_df['Course_Name']

    # ── Step 3: Translate non-ASCII in parallel (free, 20 threads) ─────
    def translate_one(name):
        try:
            translated = GoogleTranslator(source='auto', target='en').translate(name)
            return {'Course_Name': name, 'Course_Name_English_New': translated or name}
        except Exception:
            return {'Course_Name': name, 'Course_Name_English_New': name}

    translated_rows = []
    names = non_ascii_df['Course_Name'].tolist()
    if names:
        with ThreadPoolExecutor(max_workers=20) as executor:
            futures = {executor.submit(translate_one, n): n for n in names}
            for i, future in enumerate(as_completed(futures), 1):
                translated_rows.append(future.result())
                if i % 500 == 0 or i == len(names):
                    print(f"  Progress: {i}/{len(names)} done")

    translated_pdf = pd.DataFrame(translated_rows) if translated_rows else pd.DataFrame(
        columns=['Course_Name', 'Course_Name_English_New'])

    # ── Step 4: Combine, cache to S3, and MERGE into source table ─────
    translations_pdf = pd.concat([
        ascii_df[['Course_Name', 'Course_Name_English_New']],
        translated_pdf[['Course_Name', 'Course_Name_English_New']]
    ], ignore_index=True)
    print(f"Total translation mappings: {len(translations_pdf)}")

    spark.createDataFrame(translations_pdf).write.format("delta") \
        .mode("overwrite").option("overwriteSchema", "true").save(cache_path)
    print(f"Cache saved to: {cache_path}")

    translations_sdf = spark.read.format("delta").load(cache_path)
    translations_sdf.createOrReplaceTempView("course_translations")

    result = spark.sql("""
        MERGE INTO corp_us_mart.Txn_Mrt_Corp_DD_Learning_LinkedInLearning_ActivityReports_Glbl AS target
        USING course_translations AS source
        ON target.Course_Name = source.Course_Name
           AND target.Course_Name_English IS NULL
        WHEN MATCHED THEN
          UPDATE SET target.Course_Name_English = source.Course_Name_English_New
    """)
    display(result)
    print("✅ Course_Name_English updated successfully!")

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

table_name = "corp_us_mart.Txn_Mrt_Corp_DD_Learning_LinkedInLearning_ActivityReports_Glbl"

delta_table = DeltaTable.forName(spark, table_name)

delta_table.update(
    condition=F.lower(F.col("Course_Name")).rlike(r"excel|agentic|\bai\b"),
    set={
        "Data_And_Digital_Flag": F.lit(True)
    }
)

# COMMAND ----------

# DBTITLE 1,Cell 1
from datetime import datetime

import pandas as pd
import numpy as np

from pyspark.sql.functions import when, col
from delta.tables import DeltaTable


# ============================================================
# 1. DATE PARAMETERS
# ============================================================

current_date = pd.Timestamp.now()

# Fiscal year starts April 1
fiscal_year_start = pd.Timestamp(
    year=current_date.year if current_date.month >= 4 else current_date.year - 1,
    month=4,
    day=1
)

# Last day of previous month
fiscal_year_end = current_date.replace(day=1).normalize() - pd.Timedelta(days=1)

fiscal_year_start_str = fiscal_year_start.strftime('%Y-%m-%d')
fiscal_year_end_str = fiscal_year_end.strftime('%Y-%m-%d')

print("Fiscal year start:", fiscal_year_start_str)
print("Fiscal year end:", fiscal_year_end_str)


# ============================================================
# 2. READ SOURCE ONCE
#    IMPORTANT: NO DATE FILTER HERE
# ============================================================

db_all = spark.sql("""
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
    Data_And_Digital_Flag,
    job_titl AS Nombre_del_Puesto,
    worker AS Nombre_Completo_del_Empleado,
    Content_Duration_Hrs,
    cntry_reg AS Country_Region

FROM 
    corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl

WHERE
    wrker_typ = 'Employee'
    AND Percentage_Complete = 100
""")


# ============================================================
# 3. CONVERT TO PANDAS ONCE
# ============================================================

base_df = db_all.toPandas()

base_df = base_df.dropna(subset=['wrker_typ'])

base_df['Start_Date'] = pd.to_datetime(
    base_df['Start_Date'],
    errors='coerce'
)

base_df['End_Date'] = pd.to_datetime(
    base_df['End_Date'],
    errors='coerce'
)

base_df['Percentage_Complete'] = (
    base_df['Percentage_Complete']
    .astype(int)
)


# ============================================================
# 4. COMMON TRANSFORMATIONS
#    THESE APPLY TO BOTH FY AND HISTORICAL DATA
# ============================================================

base_df['Registration_Type'] = np.where(
    base_df['TET'] == "Data, Digital & Technology",
    "DD&T",
    "Non-DD&T"
)


# ------------------------------------------------------------
# Employee active at training End Date
# ------------------------------------------------------------

base_df['term_dt'] = pd.to_datetime(
    base_df['term_dt'],
    errors='coerce'
)

base_df['End_Month'] = (
    base_df['End_Date']
    .dt.to_period('M')
    .dt.to_timestamp('M')
)

base_df['Active_At_End_Date'] = np.where(
    base_df['term_dt'].isna()
    |
    (base_df['term_dt'] > base_df['End_Month']),
    1,
    0
)

base_df = base_df.drop(
    columns=['End_Month']
)


# ------------------------------------------------------------
# Initial Data & Digital source logic
# ------------------------------------------------------------

base_df['Data_And_Digital_Flag'] = np.where(
    base_df['Source_System'].isin([
        'Quickhelp',
        'Pluralsight'
    ]),
    True,
    base_df['Data_And_Digital_Flag']
)


# ============================================================
# 5. REMOVE UNWANTED CVENT EVENTS
# ============================================================

mask = ~(
    base_df['Source_System']
    .str.contains(
        'CVENT',
        case=False,
        na=False
    )
    &
    (
        base_df['Session_Name']
        .str.contains(
            'Lunch',
            case=False,
            na=False
        )
        |
        base_df['Session_Name']
        .str.match(
            r'^\d',
            na=False
        )
        |
        base_df['Session_Name']
        .str.match(
            'Welcome',
            case=False,
            na=False
        )
        |
        base_df['Session_Name']
        .str.contains(
            'dinner',
            case=False,
            na=False
        )
        |
        base_df['Session_Name']
        .str.contains(
            'CRA',
            case=False,
            na=False
        )
        |
        base_df['Session_Name']
        .str.contains(
            'Investigator',
            case=False,
            na=False
        )
    )
)

base_df = base_df[mask].copy()


# ============================================================
# 6. EMPLOYEE ID
# ============================================================

base_df['Employee_ID'] = (
    pd.to_numeric(
        base_df['Employee_ID'],
        errors='coerce'
    )
    .astype('Int64')
    .astype(str)
)


# ============================================================
# 7. CREATE THE TWO MAIN DATASETS
# ============================================================


# ------------------------------------------------------------
# DATASET 1:
# ALL HISTORICAL DATA — NO DATE FILTER
# ------------------------------------------------------------

df_all = base_df.copy()


# ------------------------------------------------------------
# DATASET 2:
# CURRENT FISCAL YEAR
#
# This reproduces the date conditions from your original SQL:
# Training_Date AND Date_Completed must both fall inside FY
# ------------------------------------------------------------

fy_mask = (
    base_df['Start_Date'].between(
        fiscal_year_start,
        fiscal_year_end
    )
    &
    base_df['End_Date'].between(
        fiscal_year_start,
        fiscal_year_end
    )
)

df = base_df[fy_mask].copy()


# ============================================================
# 8. DC3 DATASET
#
# IMPORTANT:
# This branches from "df", therefore DC3 continues to use
# CURRENT FISCAL YEAR data, exactly like your original notebook.
# ============================================================

worker_df = (
    spark
    .table("corp_us_hub.ref_worker_data_edb_glbl")
    .select(
        "worker",
        "empl_id"
    )
)

worker_pd = worker_df.toPandas()

worker_pd['empl_id'] = (
    pd.to_numeric(
        worker_pd['empl_id'],
        errors='coerce'
    )
    .astype('Int64')
    .astype(str)
)


dc3_df = df.merge(
    worker_pd,
    left_on="Employee_ID",
    right_on="empl_id",
    how="left"
).copy()


# Mexico City only
dc3_df = dc3_df[
    dc3_df['Country_Region'] == 'Ciudad de Mexico'
].copy()


# ============================================================
# 9. HELPER FUNCTION FOR MAIN REPORTS
#
# We use the same transformation for:
#   df      -> FY report
#   df_all  -> all-history report
# ============================================================

column_order = [
    'Email',
    'Session_Name',
    'Start_Date',
    'End_Date',
    'Percentage_Complete',
    'Source_System',
    'Employee_ID',
    'TET',
    'TET_1',
    'TET_2',
    'wrker_typ',
    'Registration_Type',
    'Active_At_End_Date',
    'Data_And_Digital_Flag'
]


def prepare_main_report(input_df):

    output_df = input_df.copy()

    # Format dates
    output_df['Start_Date'] = (
        pd.to_datetime(
            output_df['Start_Date'],
            errors='coerce'
        )
        .dt.strftime('%Y-%m-%d')
    )

    output_df['End_Date'] = (
        pd.to_datetime(
            output_df['End_Date'],
            errors='coerce'
        )
        .dt.strftime('%Y-%m-%d')
    )

    # Strip non-ASCII only for main reports
    output_df['Session_Name'] = (
        output_df['Session_Name']
        .str.replace(
            r'[^\x00-\x7F]',
            '',
            regex=True
        )
    )

    # Remove duplicates
    output_df = output_df.drop_duplicates()

    # Final columns
    output_df = output_df[column_order]

    return output_df


# ============================================================
# 10. PREPARE FY AND HISTORICAL REPORTS
# ============================================================

df = prepare_main_report(df)

df_all = prepare_main_report(df_all)


# ============================================================
# 11. CONVERT BOTH MAIN REPORTS TO SPARK
# ============================================================

spark_df = spark.createDataFrame(df)

spark_df_all = spark.createDataFrame(df_all)


# ============================================================
# 12. FUNCTION FOR FINAL DATA & DIGITAL FLAG
# ============================================================

digital_sources = [
    "QuickHelp",
    "PluralsightSkills",
    "PluralsightTQ",
    "QuickHelpEvents",
    "QuickHelpPollAssessment",
    "QuickHelpPDF",
    "QuickHelpEmbeddedVideo",
    "QuickHelpGradedAssessment",
    "Udemy"
]


def apply_digital_flag(spark_dataframe):

    spark_dataframe = spark_dataframe.withColumn(
        "Data_And_Digital_Flag",
        when(
            col("Data_And_Digital_Flag") == True,
            1
        )
        .when(
            col("Data_And_Digital_Flag") == False,
            0
        )
        .otherwise(
            col("Data_And_Digital_Flag")
        )
    )

    spark_dataframe = spark_dataframe.withColumn(
        "Data_And_Digital_Flag",
        when(
            col("Source_System").isin(digital_sources),
            1
        )
        .otherwise(
            col("Data_And_Digital_Flag")
        )
    )

    return spark_dataframe


spark_df = apply_digital_flag(spark_df)

spark_df_all = apply_digital_flag(spark_df_all)


# ============================================================
# 13. SAVE DATASET 1
# CURRENT FISCAL YEAR
# ============================================================

fy_path = (
    "s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/"
    "corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/"
    "mrt_corp_dd_learning_consolidated_data_glbl_report"
)

(
    spark_df.write
    .format("delta")
    .option("overwriteSchema", "true")
    .mode("overwrite")
    .save(fy_path)
)


# ============================================================
# 14. SAVE DATASET 2
# ALL HISTORICAL DATA — NO DATE FILTER
# ============================================================

all_history_path = (
    "s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/"
    "corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/"
    "mrt_corp_dd_learning_consolidated_data_glbl_report_all_history"
)

(
    spark_df_all.write
    .format("delta")
    .option("overwriteSchema", "true")
    .mode("overwrite")
    .save(all_history_path)
)


# ============================================================
# 15. DC3 TRANSFORMATIONS
# ============================================================

# Employee only
dc3_df = dc3_df[
    dc3_df['wrker_typ'] == 'Employee'
].copy()


# TET must contain both Data and Digital
dc3_df = dc3_df[
    dc3_df['TET'].str.contains(
        'Data',
        case=False,
        na=False
    )
    &
    dc3_df['TET'].str.contains(
        'Digital',
        case=False,
        na=False
    )
].copy()


# Remove null duration
dc3_df = dc3_df.dropna(
    subset=['Content_Duration_Hrs']
).copy()


# ============================================================
# 16. DURATION FORMAT
# Decimal hours -> "Xh Ym"
# ============================================================

def hours_to_hm(h):

    total_min = int(round(h * 60))

    return (
        f"{total_min // 60}h "
        f"{total_min % 60}m"
    )


# ============================================================
# 17. BUILD DC3 OUTPUT
# ============================================================

dc3_df['Email Id'] = dc3_df['Email']

dc3_df['Razon Social'] = (
    "Takeda Innovation Solutions Mexico"
)

dc3_df['Nombre Completo del Empleado'] = (
    dc3_df['worker']
)

dc3_df['Número del Empleado'] = (
    dc3_df['Employee_ID']
)

dc3_df['Nombre del Puesto'] = (
    dc3_df['Nombre_del_Puesto']
)

dc3_df['Nombre del Curso'] = (
    dc3_df['Session_Name']
)

dc3_df['Duración'] = (
    dc3_df['Content_Duration_Hrs']
    .apply(hours_to_hm)
)

dc3_df['Fecha de inicio'] = (
    pd.to_datetime(
        dc3_df['Start_Date'],
        errors='coerce'
    )
    .dt.strftime('%d/%m/%Y')
)

dc3_df['Fecha de Termino'] = (
    pd.to_datetime(
        dc3_df['End_Date'],
        errors='coerce'
    )
    .dt.strftime('%d/%m/%Y')
)

dc3_df['Área temática del curso'] = (
    '8000 Uso de tecnologías de la información y comunicación'
)

dc3_df['Plataforma de Capacitación'] = np.where(
    dc3_df['Source_System']
    .str.contains(
        'CVENT',
        case=False,
        na=False
    ),
    'Instructor/Led Course',
    dc3_df['Source_System']
)

dc3_df['Plataforma Digital'] = (
    dc3_df['Source_System']
)

dc3_df['Nombre del Instructor'] = (
    'Elizabeth García'
)


# ============================================================
# 18. FINAL DC3 COLUMNS
# ============================================================

final_columns_dc3 = [
    'Email Id',
    'Número del Empleado',
    'Nombre Completo del Empleado',
    'Nombre del Puesto',
    'Razon Social',
    'Nombre del Curso',
    'Duración',
    'Fecha de inicio',
    'Fecha de Termino',
    'Área temática del curso',
    'Plataforma de Capacitación',
    'Nombre del Instructor',
    'Plataforma Digital'
]

dc3_df = dc3_df[
    final_columns_dc3
]

dc3_df.info()


# ============================================================
# 19. SAVE DATASET 3
# DC3 MEXICO
# ============================================================

dc3_path = (
    "s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/"
    "corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/"
    "mrt_corp_dd_learning_consolidated_data_glbl_report_dc3_mexico"
)

(
    spark.createDataFrame(dc3_df)
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .option("delta.columnMapping.mode", "name")
    .option("delta.minReaderVersion", "2")
    .option("delta.minWriterVersion", "5")
    .save(dc3_path)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE VIEW corp_us_mart.vw_mrt_corp_dd_learning_consolidated_data_glbl_report_formated
# MAGIC AS
# MAGIC
# MAGIC WITH base AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         *,
# MAGIC         CAST(Start_Date AS DATE) AS Start_Date_Cast,
# MAGIC         CAST(End_Date AS DATE) AS End_Date_Cast
# MAGIC
# MAGIC     FROM delta.`s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report_all_history`
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC deduplicated AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         *,
# MAGIC
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY
# MAGIC                 Session_Name,
# MAGIC                 Email,
# MAGIC                 End_Date_Cast,
# MAGIC                 Source_System
# MAGIC
# MAGIC             ORDER BY
# MAGIC                 Start_Date_Cast DESC NULLS LAST
# MAGIC         ) AS rn
# MAGIC
# MAGIC     FROM base
# MAGIC ),
# MAGIC
# MAGIC with_fiscal_year AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         *,
# MAGIC
# MAGIC         CASE
# MAGIC             WHEN MONTH(Start_Date_Cast) >= 4
# MAGIC                 THEN YEAR(Start_Date_Cast)
# MAGIC             ELSE YEAR(Start_Date_Cast) - 1
# MAGIC         END AS Fiscal_Year_Number
# MAGIC
# MAGIC     FROM deduplicated
# MAGIC
# MAGIC     WHERE rn = 1
# MAGIC ),
# MAGIC
# MAGIC final AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         *,
# MAGIC
# MAGIC         -- Fiscal Year
# MAGIC         CONCAT(
# MAGIC             'FY',
# MAGIC             CAST(Fiscal_Year_Number AS STRING)
# MAGIC         ) AS Fiscal_Year,
# MAGIC
# MAGIC         -- Month name
# MAGIC         DATE_FORMAT(
# MAGIC             Start_Date_Cast,
# MAGIC             'MMM'
# MAGIC         ) AS Fiscal_Month,
# MAGIC
# MAGIC         -- Calendar year of Start Date
# MAGIC         YEAR(
# MAGIC             Start_Date_Cast
# MAGIC         ) AS Start_Year,
# MAGIC
# MAGIC         -- Calendar month number: Jan = 1 ... Dec = 12
# MAGIC         MONTH(
# MAGIC             Start_Date_Cast
# MAGIC         ) AS Month_Number
# MAGIC
# MAGIC     FROM with_fiscal_year
# MAGIC
# MAGIC     WHERE Fiscal_Year_Number > 2023
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     * EXCEPT (
# MAGIC         rn,
# MAGIC         Fiscal_Year_Number,
# MAGIC         Start_Date,
# MAGIC         End_Date,
# MAGIC         Start_Date_Cast,
# MAGIC         End_Date_Cast
# MAGIC     ),
# MAGIC
# MAGIC     Start_Date_Cast AS Start_Date,
# MAGIC     End_Date_Cast AS End_Date
# MAGIC
# MAGIC FROM final;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     *,
# MAGIC     YEAR(Start_Date) AS Start_Year,
# MAGIC     MONTH(Start_Date) AS Month_Number
# MAGIC FROM corp_us_mart.vw_mrt_corp_dd_learning_consolidated_data_glbl_report_formated
# MAGIC
# MAGIC     WHERE Start_Date >= "2025-01-01" and 
# MAGIC     Start_Date <= "2025-12-31"
# MAGIC     ORDER BY
# MAGIC     YEAR(Start_Date),
# MAGIC     MONTH(Start_Date),
# MAGIC     Start_Date;

# COMMAND ----------

# saved bckp s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report_2025FYbckp

# COMMAND ----------

# dc3 - debe de contener usuarios activos e inactivos, filtrado por año natural, mandar el delta
#corp-phil, no debe de contener usuarios inactivos en ningún mes , filtrado por año fiscal

# COMMAND ----------

# df_read = spark.read.format("delta").load("s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report")
# display(df_read)