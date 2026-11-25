# Databricks notebook source
from datetime import datetime, timedelta
from pyspark.sql import *
from pyspark.sql.functions import *
import json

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

    batch_name = dbutils.widgets.get('batch_name')
    App_Id = dbutils.widgets.get('App_Id')

    step_control_log("batch_name is :"+batch_name)
    step_control_log("App_Id is: "+App_Id)

    print("batch_name is :"+batch_name)
    print("App_Id is: "+App_Id)


except Exception as e:
    step_control_log("Error while reading the notebook parameters:" + str(e))
    raise e

# COMMAND ----------

try:
#Retrieving Manager and employee Details from workday table and collecting all direct subordinate of each manager as a list

    workday_src_sql = """
    with wd
(
SELECT DISTINCT empl_id, worker, actv_trm, wrker_typ, mngment_lvl, eml_prmry_wrk,sprvsry_org_id
from 
	(	SELECT DISTINCT empl_id, worker, actv_trm, wrker_typ, mngment_lvl, eml_prmry_wrk,sprvsry_org_id, row_number() over (partition by eml_prmry_wrk  order by aud_load_dts desc )rnk
		FROM corp_us_hub.ref_worker_data_edb_glbl
	) where rnk = 1
)

select distinct em.manager, em.manager_id, wd1.eml_prmry_wrk manager_eml_prmry_wrk, em.empl_id, em.worker,em.eml_prmry_wrk empl_eml_prmry_wrk, em.actv_trm empl_actv_trm, em.wrker_typ, em.mngment_lvl empl_mngment_lvl, em.sprvsry_org_id empl_sprvsry_org_id
from
(select wd.empl_id, wd.worker, wd.actv_trm, wd.wrker_typ, wd.mngment_lvl, wd.eml_prmry_wrk, w.sprvsry_org_id, w.manager, w.manager_id
from wd 
left join corp_us_mart.Ref_worker_sprvsry_org_data_edb_glbl w  
on trim(wd.sprvsry_org_id) = trim(w.sprvsry_org_id)
) em
left join wd wd1 on wd1.empl_id = em.manager_id
"""
    
    source_df_raw = spark.sql(workday_src_sql).where("lower(trim(manager_eml_prmry_wrk))!=lower(trim(empl_eml_prmry_wrk))")
    source_df = source_df_raw.select("manager_eml_prmry_wrk","empl_eml_prmry_wrk").groupby('manager_eml_prmry_wrk').agg(collect_list('empl_eml_prmry_wrk').alias("direct_subords")).persist()

    print("source_df created")

    step_control_log("Manager and their direct suboridnates details collected in a list")
    print("Manager and their direct suboridnates details collected in a list")

    #Converting the Manager and Direct subordinates list as Dictionary
    manager_dict = dict([(manager[0],manager[1]) for manager in source_df.collect()])
    step_control_log("Manager and their direct suboridnates list converted to a dictionary")
    print("Manager and their direct suboridnates list converted to a dictionary")

    #Retrieving the Keys to get manager list to iterate through
    manager_keys_list = manager_dict.keys()
    step_control_log("Unique Managers list created for iteration")
    print("Unique Managers list created for iteration")

    #Empty List to store the Employee Hierarchy which will be populated by employee_hierarchy method
    employee_hierarchy_list = []
except Exception as e:
    raise e 

# COMMAND ----------

'''
------------------------------------------------------------------------------------
Method to Retrieve the Employee Hierarchy(Subordinates) Recursively for employee
------------------------------------------------------------------------------------
Input Parameters:
    manager_id - Employee Id of the manager for whom the subordinates are computed
    employee_id - Employee_Id that will be recursively used to fetch the subordinates. 
                Note: For First Level Manager_id and Employee_Id will be the same
    level - Level of hierarchy. Defaulted to 1 for first run
------------------------------------------------------------------------------------
Output Parameters: None
    Note: Employee_Hierarchy_List will be appended
------------------------------------------------------------------------------------
'''
def employee_hierarchy(manager_eml_prmry_wrk,empl_eml_prmry_wrk,level):
    try:
        global employee_hierarchy_list

        if empl_eml_prmry_wrk in manager_keys_list:
            direct_emp = [(manager_eml_prmry_wrk,str(employee),level) for employee in manager_dict[empl_eml_prmry_wrk]]
            employee_hierarchy_list = employee_hierarchy_list+direct_emp
            for employee in direct_emp:
                if level >20: #Level hierarchy limited to 20 to break the loop
                    break
                else:
                    employee_hierarchy(manager_eml_prmry_wrk,employee[1],level+1)

    except Exception as e:
        raise e
    

# COMMAND ----------

#Getting Manager Hierarchy for each manager and appending the employee_hierarchy_list and storing the result to target delta table using truncate and load strategy

try:

    count = 0
    step_control_log("Getting Manager Hierarchy for each manager and appending the employee_hierarchy_list")
    print("Getting Manager Hierarchy for each manager and appending the employee_hierarchy_list")
    for manager in manager_keys_list:
        count+=1
        employee_hierarchy(manager,manager,1)
        print("Hierarchy retrieved for manager: count - ",count)
    
    #Converting emp_hierarchy_list to Dataframe
    step_control_log("Converting empl_hierarchy_list to dataframe")
    print("Converting empl_hierarchy_list to dataframe")
    hrchy_df = spark.createDataFrame(employee_hierarchy_list,schema=["manager_eml_prmry_wrk","empl_eml_prmry_wrk","level"])
    #hrchy_df = hrchy_df.withColumn("level", hrchy_df["level"].cast("integer"))

    source_df_raw.createOrReplaceTempView("source_raw_vw")
    hrchy_df.createOrReplaceTempView("hrchy_df_vw")

    conDF = spark.sql("select distinct e.manager_eml_prmry_wrk, cast(r.empl_id as string) empl_id, r.worker, e.empl_eml_prmry_wrk, r.empl_actv_trm, r.wrker_typ, r.empl_mngment_lvl, r.empl_sprvsry_org_id, cast(e.level as string) manager_empl_reltn_lvl from hrchy_df_vw e, source_raw_vw r where upper(trim(e.empl_eml_prmry_wrk)) == upper(trim(r.empl_eml_prmry_wrk))")

    conDF.createOrReplaceTempView("con_df_vw")

    tgtDF = spark.sql("select distinct cast(m.manager_id as string) manager_id, m.worker manager, e.manager_eml_prmry_wrk, e.empl_id, e.worker, e.empl_eml_prmry_wrk, e.empl_actv_trm, e.wrker_typ, e.empl_mngment_lvl, e.empl_sprvsry_org_id, e.manager_empl_reltn_lvl, current_timestamp() aud_ld_dts, '1' as Aud_Ld_Btch_Id, '1' as Aud_Ld_Job_Id from con_df_vw e , source_raw_vw m where upper(trim(e.manager_eml_prmry_wrk)) == upper(trim(m.empl_eml_prmry_wrk))")

    
    step_control_log("Truncating target table before data load")
    print("Truncating target table before data load")
    trunc_tbl_sql = """ Delete from corp_us_mart.ref_corp_dd_manager_subordinates_hrchy_glbl"""
    trunc_sql = spark.sql(trunc_tbl_sql)
    
    step_control_log("Writing data from dataframe to target delta table")
    print("Writing data from dataframe to target delta table")
    tgtDF.write.format("delta") \
        .mode("overwrite") \
        .saveAsTable("corp_us_mart.ref_corp_dd_manager_subordinates_hrchy_glbl")
	
    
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