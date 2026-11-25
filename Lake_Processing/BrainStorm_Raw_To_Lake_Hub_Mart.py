# Databricks notebook source
# MAGIC %md
# MAGIC # BrainStorm - Raw → Lake → Hub → Mart
# MAGIC
# MAGIC Moves the BrainStorm API data landed by `API_Extraction/BrainStorm_API_Data_Extraction_Script` through the
# MAGIC Databricks data layers, following the same conventions as the other learning sources:
# MAGIC
# MAGIC | Layer | Object | Load strategy |
# MAGIC |---|---|---|
# MAGIC | Raw | `corp_us_raw.corp_dd_learning_<entity>` (external Parquet table over the S3 landing folder) | Registered / refreshed |
# MAGIC | Lake | `corp_us_lake.corp_dd_learning_<entity>` (all raw columns + audit) | Append; each extraction run loaded once |
# MAGIC | Hub stage | `corp_us_hub.Txn_Hub_Corp_DD_Learning_BrainStorm_Stg_Glbl` | Overwrite: latest version per activity, typed, Workday + calendar + D&D flag |
# MAGIC | Hub | `corp_us_hub.Txn_Hub_Corp_DD_Learning_BrainStorm_Glbl` | SCD2 history on `Ntrl_Hsh_Key` / `Data_Hsh_Key` (`Aud_Cur_Ind`) |
# MAGIC | Mart | `corp_us_mart.Txn_Mrt_Corp_DD_Learning_BrainStorm_Glbl` | Overwrite with current hub rows, consolidated-view column layout |
# MAGIC
# MAGIC Hub and mart are built for the learner-activity entity (`BrainStorm`). `BrainStormUsers` / `BrainStormCourses`
# MAGIC are loaded to raw and lake only. Runs standalone, from the CDP framework, or automatically at the end of the
# MAGIC extraction notebook (`trigger_layer_processing=true`).

# COMMAND ----------

import json
from datetime import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F

# COMMAND ----------

#Maintains The Each Step Of The Main Pipeline Execution Used For Logging (Optional)
message = ''
def step_control_log(log):
    global message
    print(log)
    message += "\n" + log.replace("'", "")

# COMMAND ----------

#Default Dictionary To Be Returned To The CDP Wrapper Notebook
return_dict = {
              "source_layer": "RAW",
              "target_layer": "",
              "source_object_location": "",
              "source_object_name": "",
              "target_object_location": "",
              "target_object_name": "",
              "source_count": 0,
              "target_count": 0,
              "error_msg": "No Error",
              "message": ""
            }

# COMMAND ----------

# DBTITLE 1,Configuration
ACTIVITY_ENTITY = "BrainStorm"
SOURCE_SYSTEM = "BrainStorm"

HUB_STG_TABLE = "corp_us_hub.Txn_Hub_Corp_DD_Learning_BrainStorm_Stg_Glbl"
HUB_TABLE = "corp_us_hub.Txn_Hub_Corp_DD_Learning_BrainStorm_Glbl"
MART_TABLE = "corp_us_mart.Txn_Mrt_Corp_DD_Learning_BrainStorm_Glbl"

WORKER_TABLE = "corp_us_hub.ref_worker_data_edb_glbl"
SUPERVISORY_ORG_TABLE = "corp_us_mart.Ref_worker_sprvsry_org_data_edb_glbl"
DATE_TABLE = "corp_us_mart.Ref_mrt_Corp_Phil_Date_Glbl"
KEYWORDS_TABLE = "corp_us_hub.Txn_Hub_Corp_DD_Learning_Keywords_Glbl"

# Values the extraction notebook uses for fields it could not find (treated as NULL from the hub onwards)
PLACEHOLDER_VALUES = ["", "UNKNOWN", "NULL", "NONE", "NAN", "N/A"]

WORKDAY_COLUMNS = [
    "empl_id", "on_leave", "worker", "actv_trm", "sprvsry_org", "job_titl", "bsnss_titl", "job_profl", "job_fmly",
    "wrker_typ", "nbr_of_drct_rprt", "orig_hrd_dt", "cntns_srvc_dt", "len_of_srvc_in_yr_frm_cntns_srvc_dt", "term_dt",
    "eml_prmry_wrk", "locon", "locon_typ", "cntry_reg", "cntry", "tet", "tet_1", "tet_2", "tet_3", "tet_4", "tet_5",
    "tet_3_mngr", "tet_3_mngr_email", "tet_4_mngr", "tet_4_mngr_email", "tet_5_mngr", "tet_5_mngr_email",
]

# COMMAND ----------

"""notebook parameters"""
try:
    dbutils.widgets.text("s3_bucket", "DUMMY-S3-RAW-BUCKET")
    dbutils.widgets.text("folder_location", "corp_us_raw/DDTLearningAnalyticsHub/BrainStorm/BrainStorm/")
    dbutils.widgets.text("entity_name", ACTIVITY_ENTITY)
    dbutils.widgets.text("batch_name", "CDP-CORP-DATA-DIGITAL-LEARNING-BRAINSTORM-RAW-LAKE-HUB-MART")
    dbutils.widgets.text("App_Id", "CORP-DATA-DIGITAL")
    dbutils.widgets.text("layers", "raw,lake,hub,mart")
    # ASSUMPTION: BrainStorm "Duration" unit is unknown - divided by this to get hours (60 if minutes)
    dbutils.widgets.text("duration_to_hours_divisor", "1")

    s3_bucket = dbutils.widgets.get("s3_bucket").strip()
    folder_location = dbutils.widgets.get("folder_location").strip()
    folder_location = folder_location if folder_location.endswith("/") else folder_location + "/"
    entity_name = dbutils.widgets.get("entity_name").strip()
    batch_name = dbutils.widgets.get("batch_name").strip()
    app_id = dbutils.widgets.get("App_Id").strip()
    layers = [l.strip().lower() for l in dbutils.widgets.get("layers").split(",") if l.strip()]
    duration_divisor = float(dbutils.widgets.get("duration_to_hours_divisor"))

    raw_location = f"s3://{s3_bucket}/{folder_location}"
    raw_table = f"corp_us_raw.corp_dd_learning_{entity_name.lower()}"
    lake_table = f"corp_us_lake.corp_dd_learning_{entity_name.lower()}"

    unknown_layers = set(layers) - {"raw", "lake", "hub", "mart"}
    if unknown_layers:
        raise ValueError(f"Unknown layers {sorted(unknown_layers)} - expected any of raw, lake, hub, mart")
    if "DUMMY" in s3_bucket:
        raise ValueError(f"s3_bucket is still a dummy placeholder ({s3_bucket}) - pass the real raw bucket.")

    step_control_log(f"entity_name: {entity_name} | layers: {layers}")
    step_control_log(f"raw location: {raw_location}")
    step_control_log(f"raw table: {raw_table} | lake table: {lake_table}")

except Exception as e:
    step_control_log("Error while reading the notebook parameters:" + str(e))
    raise e

# COMMAND ----------

# DBTITLE 1,Helpers
def table_exists(name):
    try:
        return spark.catalog.tableExists(name)
    except Exception:
        return False

def clean_str(column):
    s = F.trim(column.cast("string"))
    placeholder = s.isNull() | F.upper(s).isin(PLACEHOLDER_VALUES) | F.upper(s).startswith("DUMMY_")
    return F.when(placeholder, F.lit(None).cast("string")).otherwise(s)

def col_or_null(df, name):
    lookup = {c.lower(): c for c in df.columns}
    return clean_str(F.col(f"`{lookup[name.lower()]}`")) if name.lower() in lookup else F.lit(None).cast("string")

def to_decimal_safe(column, scale=2):
    s = F.regexp_replace(column, r"[%,\s]", "")
    return F.when(s.rlike(r"^-?[0-9]+(\.[0-9]+)?$"), s.cast(f"decimal(18,{scale})"))

def to_timestamp_safe(column):
    """Parse ISO dates/timestamps, US dates and epoch millis without failing under ANSI mode."""
    token = F.regexp_replace(column, "Z$", "")
    return F.coalesce(
        F.when(column.rlike(r"^[0-9]{12,13}$"), F.timestamp_seconds((column.cast("long") / 1000).cast("long"))),
        F.try_to_timestamp(token, F.lit("yyyy-MM-dd'T'HH:mm:ss")),
        F.try_to_timestamp(token, F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp(F.split(token, "[ T]").getItem(0), F.lit("yyyy-MM-dd")),
        F.try_to_timestamp(F.split(token, " ").getItem(0), F.lit("M/d/yyyy")),
    )

def overwrite_table(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)

def append_table(df, name):
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(name)

# COMMAND ----------

# DBTITLE 1,Raw layer
def load_raw():
    """Register the raw external table over the S3 landing folder and return the landed rows."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {raw_table} USING PARQUET LOCATION '{raw_location}'")
    spark.sql(f"REFRESH TABLE {raw_table}")
    # Read the files directly so columns added to the extractor's mapping are never hidden by the table schema
    return spark.read.parquet(raw_location)

# COMMAND ----------

# DBTITLE 1,Lake layer
def load_lake(raw_df):
    """Append landed rows to the lake history table. Each extraction run (aud_load_dts + aud_file_nm) loads once."""
    run_keys = ["aud_load_dts", "aud_file_nm"]
    missing = [c for c in run_keys if c not in raw_df.columns]
    if missing:
        raise ValueError(f"Raw data is missing audit columns {missing} - was it written by the BrainStorm extractor?")

    new_rows = raw_df
    if table_exists(lake_table):
        loaded_runs = spark.table(lake_table).select(*run_keys).distinct()
        new_rows = raw_df.join(loaded_runs, run_keys, "left_anti")

    new_rows = new_rows.withColumn("lake_load_dts", F.current_timestamp()).cache()
    count = new_rows.count()
    if count:
        append_table(new_rows, lake_table)
    new_rows.unpersist()
    return count

# COMMAND ----------

# DBTITLE 1,Hub layer
def build_hub_stage(aud_batch_load_wid):
    """Latest version of each BrainStorm activity from the lake, typed and enriched (Workday, calendar, D&D flag)."""
    lake = spark.table(lake_table)

    email = F.lower(col_or_null(lake, "Email"))
    natural_key = F.coalesce(
        col_or_null(lake, "Activity_Id"),
        F.concat_ws("||", email, F.coalesce(col_or_null(lake, "Course_Id"), F.lower(col_or_null(lake, "Course_Name"))),
                    col_or_null(lake, "Date_Started")),
    )
    latest = Window.partitionBy("_natural_key").orderBy(
        F.col("aud_load_dts").desc_nulls_last(), F.col("lake_load_dts").desc_nulls_last())
    lake = (lake.withColumn("_natural_key", natural_key)
                .withColumn("_rn", F.row_number().over(latest))
                .filter("_rn = 1"))

    pct = to_decimal_safe(col_or_null(lake, "Percentage_Complete"))
    duration = (to_decimal_safe(col_or_null(lake, "Duration"), 4) / F.lit(duration_divisor)).cast("decimal(18,2)")
    completed_at = to_timestamp_safe(col_or_null(lake, "Date_Completed"))
    is_completed = completed_at.isNotNull() | F.coalesce(pct >= 100, F.lit(False))
    started_at = to_timestamp_safe(col_or_null(lake, "Date_Started"))

    src = lake.select(
        F.col("_natural_key").alias("Natural_Key"),
        col_or_null(lake, "Activity_Id").alias("Activity_Id"),
        col_or_null(lake, "User_Id").alias("User_Id"),
        F.nullif(F.concat_ws(" ", col_or_null(lake, "First_Name"), col_or_null(lake, "Last_Name")), F.lit("")).alias("Full_Name"),
        email.alias("Email"),
        col_or_null(lake, "Department").alias("Department"),
        col_or_null(lake, "Job_Title").alias("Source_Job_Title"),
        col_or_null(lake, "Country").alias("Source_Country"),
        col_or_null(lake, "Course_Id").alias("Course_Number"),
        col_or_null(lake, "Course_Name").alias("Course_Name"),
        col_or_null(lake, "Content_Type").alias("Course_Label"),
        col_or_null(lake, "Category_Name").alias("Course_Category"),
        F.lit(SOURCE_SYSTEM).alias("Course_Source"),
        duration.alias("Duration_Hrs"),
        F.when(is_completed, duration).otherwise(F.lit(0).cast("decimal(18,2)")).alias("Hrs_Completed"),
        started_at.alias("Date_of_Registration"),
        started_at.alias("Training_Date"),
        completed_at.alias("Date_Completed"),
        pct.alias("Percentage_Complete"),
        F.coalesce(col_or_null(lake, "Status"),
                   F.when(is_completed, "Completed").when(started_at.isNotNull(), "In Progress").otherwise("Registered")
                   ).alias("Status"),
        col_or_null(lake, "Url").alias("Url"),
        F.col("aud_file_nm").alias("Aud_File_Nm"),
        F.col("aud_load_dts").cast("string").alias("Aud_Src_Load_Dts"),
    ).filter(F.col("Email").isNotNull() & F.col("Course_Name").isNotNull())
    src.createOrReplaceTempView("bs_src")

    worker_cols = ", ".join(WORKDAY_COLUMNS)
    if table_exists(KEYWORDS_TABLE):
        spark.sql(f"""
            SELECT DISTINCT s.Natural_Key FROM bs_src s
            JOIN {KEYWORDS_TABLE} kw ON upper(trim(s.Course_Name)) LIKE '%' || upper(trim(kw.Keywords_Included)) || '%'
            WHERE kw.Keywords_Included IS NOT NULL AND trim(kw.Keywords_Included) <> ''
        """).createOrReplaceTempView("bs_dd_match")
    else:
        step_control_log(f"WARNING {KEYWORDS_TABLE} not found - Data_And_Digital_Flag set to false")
        spark.createDataFrame([], "Natural_Key string").createOrReplaceTempView("bs_dd_match")

    date_join = (f"LEFT JOIN {DATE_TABLE} d ON to_date(s.Date_of_Registration) = d.date"
                 if table_exists(DATE_TABLE) else
                 "LEFT JOIN (SELECT CAST(NULL AS DATE) date, NULL quarter, NULL fiscalyear, NULL Fiscalquarter, NULL year, NULL month) d ON 1 = 0")
    org_join = (f"LEFT JOIN {SUPERVISORY_ORG_TABLE} w ON trim(w.sprvsry_org_id) = trim(wd.sprvsry_org_id)"
                if table_exists(SUPERVISORY_ORG_TABLE) else
                "LEFT JOIN (SELECT NULL sprvsry_org_id, NULL Name, NULL Inactive, NULL Manager) w ON 1 = 0")

    stage = spark.sql(f"""
        SELECT
            s.*,
            'true' AS Data_And_Digital_Topic,
            CASE WHEN m.Natural_Key IS NOT NULL THEN 'true' ELSE 'false' END AS Data_And_Digital_Flag,
            d.quarter AS calendar_quarter,
            d.fiscalyear AS Fiscal_Year,
            d.Fiscalquarter AS Fiscal_Quarter,
            CAST(NULL AS STRING) AS Fiscal_Quarter_StartDate,
            d.year AS Calendar_Year,
            d.month AS Calendar_Month,
            {", ".join(f"wd.{c}" for c in WORKDAY_COLUMNS)},
            w.Name AS Name,
            w.Inactive AS Inactive,
            w.Manager AS Manager
        FROM bs_src s
        LEFT JOIN bs_dd_match m ON m.Natural_Key = s.Natural_Key
        LEFT JOIN (
            SELECT {worker_cols}, sprvsry_org_id FROM (
                SELECT {worker_cols}, sprvsry_org_id,
                       row_number() OVER (PARTITION BY lower(trim(eml_prmry_wrk)) ORDER BY aud_load_dts DESC) rnk
                FROM {WORKER_TABLE}
                WHERE eml_prmry_wrk IS NOT NULL AND trim(eml_prmry_wrk) <> ''
            ) WHERE rnk = 1
        ) wd ON s.Email = lower(trim(wd.eml_prmry_wrk))
        {org_join}
        {date_join}
    """)

    data_columns = [c for c in stage.columns if c not in ("Natural_Key", "Aud_File_Nm", "Aud_Src_Load_Dts")]
    ntrl = F.md5(F.col("Natural_Key"))
    data = F.md5(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in data_columns]))
    now = F.current_timestamp()
    return (stage
            .withColumn("Ntrl_Hsh_Key", ntrl)
            .withColumn("Data_Hsh_Key", data)
            .withColumn("Unqe_Hsh_Key", F.md5(F.concat_ws("||", ntrl, data)))
            .withColumn("Aud_Ld_Dts", now)
            .withColumn("Aud_Ld_Usr_Id", F.lit("Tidal_SVC"))
            .withColumn("Aud_Ld_Btch_Id", F.lit(str(aud_batch_load_wid)))
            .withColumn("Aud_Ld_Job_Id", F.lit(batch_name))
            .withColumn("Aud_Src_Sys_Id", F.lit(SOURCE_SYSTEM))
            .withColumn("Aud_Upd_Dts", now)
            .withColumn("Aud_Crt_Dts", now)
            .withColumn("Aud_Eff_Dts", now)
            .withColumn("Aud_End_Dts", F.to_date(F.lit("9999-12-31")))
            .withColumn("Aud_Cur_Ind", F.lit("Y")))

def load_hub(stage_df):
    """SCD2 merge of the stage into the hub: changed rows are expired (Aud_Cur_Ind='N') and new versions inserted."""
    if not table_exists(HUB_TABLE):
        overwrite_table(stage_df, HUB_TABLE)
        return {"inserted": stage_df.count(), "expired": 0, "unchanged": 0}

    hub = spark.table(HUB_TABLE)
    current = hub.filter(F.col("Aud_Cur_Ind") == "Y")
    history = hub.filter(F.col("Aud_Cur_Ind") != "Y")

    stage_keys = stage_df.select("Ntrl_Hsh_Key", F.col("Data_Hsh_Key").alias("_new_data_hash"))
    changed = (current.join(stage_keys, "Ntrl_Hsh_Key", "inner")
                      .filter(F.col("Data_Hsh_Key") != F.col("_new_data_hash"))
                      .select("Ntrl_Hsh_Key").distinct())

    expired = (current.join(changed, "Ntrl_Hsh_Key", "left_semi")
                      .withColumn("Aud_Cur_Ind", F.lit("N"))
                      .withColumn("Aud_End_Dts", F.current_date())
                      .withColumn("Aud_Upd_Dts", F.current_timestamp()))
    unchanged = current.join(changed, "Ntrl_Hsh_Key", "left_anti")
    inserts = stage_df.join(current.select("Ntrl_Hsh_Key", "Data_Hsh_Key"), ["Ntrl_Hsh_Key", "Data_Hsh_Key"], "left_anti")

    result = (history.unionByName(expired, allowMissingColumns=True)
                     .unionByName(unchanged, allowMissingColumns=True)
                     .unionByName(inserts, allowMissingColumns=True)).cache()
    stats = {"inserted": inserts.count(), "expired": expired.count(), "unchanged": unchanged.count()}
    result.count()
    overwrite_table(result, HUB_TABLE)
    result.unpersist()
    return stats

# COMMAND ----------

# DBTITLE 1,Mart layer
MART_COLUMNS = [
    "Aud_Src_Sys_Id", "Email", "Full_Name", "User_Id", "Course_Name", "Course_Number", "Course_Label",
    "Course_Category", "Course_Source", "Training_Date", "Duration_Hrs", "Hrs_Completed", "Date_of_Registration",
    "Date_Completed", "Status", "Percentage_Complete", "Url", "Data_And_Digital_Topic", "Data_And_Digital_Flag",
    "calendar_quarter", "Fiscal_Year", "Fiscal_Quarter", "Fiscal_Quarter_StartDate", "Calendar_Year", "Calendar_Month",
    *WORKDAY_COLUMNS, "Name", "Inactive", "Manager",
    "Unqe_Hsh_Key", "Ntrl_Hsh_Key", "Data_Hsh_Key", "Aud_File_Nm", "Aud_Ld_Dts", "Aud_Ld_Btch_Id", "Aud_Ld_Job_Id",
    "Aud_Upd_Dts", "Aud_Eff_Dts", "Aud_End_Dts", "Aud_Cur_Ind",
]

def load_mart():
    """Current hub rows in the column layout used by the other Txn_Mrt_Corp_DD_Learning_* tables."""
    mart = (spark.table(HUB_TABLE)
                 .filter(F.col("Aud_Cur_Ind") == "Y")
                 .withColumn("Course_Name_English", F.col("Course_Name"))
                 .select(*MART_COLUMNS, "Course_Name_English"))
    overwrite_table(mart, MART_TABLE)
    return spark.table(MART_TABLE).count()

# COMMAND ----------

def get_batch_load_wid():
    try:
        row = spark.sql(f"""
            SELECT Batch_Run_Id FROM eds_us_lake_cdp.cdp_batch_log
            WHERE Batch_Status = 'IN PROGRESS' AND Batch_Id IN (
                SELECT batch_id FROM eds_us_lake_cdp.batch_metadata WHERE batch_name = '{batch_name}' AND app_id = '{app_id}')
        """).first()
        return row[0] if row else "manual"
    except Exception:
        return "manual"

def main():
    is_activity = entity_name == ACTIVITY_ENTITY
    return_dict.update({"source_object_location": raw_location, "source_object_name": raw_table})

    if "raw" in layers or "lake" in layers:
        raw_df = load_raw().cache()
        raw_count = raw_df.count()
        return_dict.update({"source_count": raw_count, "target_layer": "RAW",
                            "target_object_name": raw_table, "target_object_location": raw_location})
        step_control_log(f"Raw: {raw_count} rows in landing folder")

        if "lake" in layers:
            lake_count = load_lake(raw_df)
            step_control_log(f"Lake: {lake_count} new rows appended to {lake_table}"
                             + (" (run already loaded)" if raw_count and not lake_count else ""))
            return_dict.update({"target_layer": "LAKE", "target_object_name": lake_table, "target_count": lake_count})
        raw_df.unpersist()

    if not is_activity:
        if {"hub", "mart"} & set(layers):
            step_control_log(f"Hub/mart are only built for entity '{ACTIVITY_ENTITY}' - skipped for '{entity_name}'")
        return

    if "hub" in layers:
        if not table_exists(lake_table):
            raise ValueError(f"{lake_table} does not exist - run the lake layer first.")
        stage = build_hub_stage(get_batch_load_wid())
        overwrite_table(stage, HUB_STG_TABLE)
        stage = spark.table(HUB_STG_TABLE)
        stage_count = stage.count()
        step_control_log(f"Hub stage: {stage_count} rows written to {HUB_STG_TABLE}")
        unmatched = stage.filter(F.col("empl_id").isNull()).count()
        if stage_count and unmatched:
            step_control_log(f"WARNING {unmatched} of {stage_count} rows did not match a Workday employee by email")

        stats = load_hub(stage)
        step_control_log(f"Hub: {stats} -> {HUB_TABLE}")
        return_dict.update({"target_layer": "HUB", "target_object_name": HUB_TABLE, "target_count": stage_count})

    if "mart" in layers:
        if not table_exists(HUB_TABLE):
            raise ValueError(f"{HUB_TABLE} does not exist - run the hub layer first.")
        mart_count = load_mart()
        step_control_log(f"Mart: {mart_count} current rows written to {MART_TABLE}")
        return_dict.update({"target_layer": "MART", "target_object_name": MART_TABLE,
                            "target_object_location": MART_TABLE, "target_count": mart_count})

# COMMAND ----------

try:
    main()

except Exception as e:
    #Any Error In The User's Code Will Execute This Block And Updating The Default error_msg Value In The Dictionary
    print(e)
    step_control_log("Exception came, the error is :" + str(e))
    return_dict.update({"error_msg": str(e)})

finally:
    #The Notebook Exit Command Will Exit Once The User's Code Is Executed And It Returns The User-Updated Dictionary In String Format
    return_dict.update({"message": message})
    dbutils.notebook.exit(json.dumps(return_dict))
