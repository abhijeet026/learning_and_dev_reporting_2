# Databricks notebook source
# MAGIC %md
# MAGIC # Executive AI Reporting Pipeline
# MAGIC
# MAGIC Builds the Power BI model for the **Executive AI Learning dashboard**: AI learning adoption across all
# MAGIC employees, sourced from LinkedIn Learning, Pluralsight (Skills + TQ), Udemy and BrainStorm, enriched with
# MAGIC Workday org data and the manager hierarchy.
# MAGIC
# MAGIC **Steps:** keywords → dim_employee → dim_date → fact → dim_course → aggregates → Power BI views → quality checks.
# MAGIC
# MAGIC Follows the CDP wrapper contract (widgets in, `return_dict` out via `dbutils.notebook.exit`), so it can be
# MAGIC registered in the CDP framework or scheduled with `Jobs/Exec_AI_Reporting_Job.json`. See `README.md`.

# COMMAND ----------

# MAGIC %run ./Includes/Exec_AI_Config

# COMMAND ----------

# MAGIC %run ./Includes/Exec_AI_Functions

# COMMAND ----------

import json
from datetime import datetime

# COMMAND ----------

#Maintains The Each Step Of The Main Pipeline Execution Used For Logging (Optional)
message = ''
def step_control_log(log):
    global message
    line = f"{datetime.utcnow().strftime('%H:%M:%S')} {log}"
    print(line)
    message += "\n" + line.replace("'", "")

# COMMAND ----------

#Default Dictionary To Be Returned To The CDP Wrapper Notebook
return_dict = {
              "source_layer": "MART",
              "target_layer": "MART",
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

"""notebook parameters"""
try:
    dbutils.widgets.text("target_schema", DEFAULT_TARGET_SCHEMA)
    dbutils.widgets.text("env_short", "auto")
    dbutils.widgets.text("brainstorm_archive_path", "auto")
    dbutils.widgets.dropdown("seed_keywords", "true", ["true", "false"])
    dbutils.widgets.dropdown("fail_on_dq_error", "true", ["true", "false"])
    dbutils.widgets.text("batch_name", "CDP-CORP-DATA-DIGITAL-LEARNING-EXEC-AI-REPORTING")
    dbutils.widgets.text("App_Id", "CORP-DATA-DIGITAL")

    target_schema = dbutils.widgets.get("target_schema").strip()
    env_short = dbutils.widgets.get("env_short").strip().lower()
    env_short = detect_env_short() if env_short in ("", "auto") else env_short
    brainstorm_archive_path = dbutils.widgets.get("brainstorm_archive_path").strip()
    if brainstorm_archive_path in ("", "auto"):
        brainstorm_archive_path = EXEC_AI_SOURCES["brainstorm_archive_path_template"].format(env_short=env_short)
    seed_keywords = dbutils.widgets.get("seed_keywords") == "true"
    fail_on_dq_error = dbutils.widgets.get("fail_on_dq_error") == "true"
    batch_name = dbutils.widgets.get("batch_name")
    app_id = dbutils.widgets.get("App_Id")

    targets = exec_ai_targets(target_schema)

    step_control_log(f"target_schema: {target_schema} | env_short: {env_short}")
    step_control_log(f"brainstorm_archive_path: {brainstorm_archive_path}")
    step_control_log(f"batch_name: {batch_name} | App_Id: {app_id}")

except Exception as e:
    step_control_log("Error while reading the notebook parameters:" + str(e))
    raise e

# COMMAND ----------

def main():
    # 1. AI keyword reference table
    if seed_keywords:
        inserted = seed_ai_keywords(spark, targets["keywords"], AI_KEYWORD_SEED)
        step_control_log(f"Keywords table {targets['keywords']}: {inserted} new seed keywords inserted")
    keywords = load_active_keywords(spark, targets["keywords"])
    topic_patterns, combined_pattern = build_ai_patterns(keywords)
    step_control_log(f"{len(keywords)} active AI keywords across {len(topic_patterns)} topics")

    # 2. Employee dimension (Workday current snapshot + supervisory-org manager)
    write_table(build_dim_employee(spark, EXEC_AI_SOURCES["worker"], EXEC_AI_SOURCES["supervisory_org"]),
                targets["dim_employee"])
    dim_employee = spark.table(targets["dim_employee"])
    step_control_log(f"dim_employee written: {dim_employee.count()} rows")

    # 3. Date dimension
    write_table(build_dim_date(spark, CALENDAR_START_DATE, FISCAL_YEAR_START_MONTH), targets["dim_date"])
    step_control_log(f"dim_date written: {spark.table(targets['dim_date']).count()} rows")

    # 4. Learning fact
    frames, source_counts, skipped = read_all_sources(
        spark, EXEC_AI_SOURCES, SOURCE_LABELS, brainstorm_archive_path, BRAINSTORM_DURATION_TO_HOURS_DIVISOR)
    step_control_log(f"Source row counts: {source_counts}")
    for label, reason in skipped.items():
        step_control_log(f"WARNING source skipped - {label}: {reason}")
    if not frames:
        raise ValueError("No learning source could be read - nothing to build.")

    write_table(build_learning_fact(frames, dim_employee, topic_patterns, combined_pattern, FISCAL_YEAR_START_MONTH),
                targets["fact"])
    fact = spark.table(targets["fact"])
    fact_count = fact.count()
    step_control_log(f"fact written: {fact_count} rows")

    # 5. Course dimension + aggregates
    write_table(build_dim_course(fact), targets["dim_course"])
    write_table(build_kpi_monthly(fact, dim_employee), targets["kpi_monthly"])
    write_table(build_org_adoption(fact, dim_employee, FISCAL_YEAR_START_MONTH), targets["org_adoption"])
    step_control_log("dim_course, kpi_monthly and org_adoption written")

    # 6. Power BI views
    views = create_powerbi_views(spark, targets, EXEC_AI_SOURCES["manager_hierarchy"])
    step_control_log(f"{len(views)} Power BI views created")
    if targets["views"]["bridge_manager"] not in views:
        step_control_log("WARNING manager hierarchy table not found - manager drill-down views not created")

    # 7. Data quality
    errors, warnings, metrics = run_quality_checks(fact, source_counts, skipped)
    step_control_log(f"DQ metrics: {json.dumps(metrics, default=str)}")
    for w in warnings:
        step_control_log(f"DQ WARNING: {w}")
    for e in errors:
        step_control_log(f"DQ ERROR: {e}")

    return_dict.update({
        "source_object_location": ", ".join(sorted(source_counts)),
        "source_object_name": "LinkedIn Learning, Pluralsight, Udemy, BrainStorm, Workday",
        "target_object_location": target_schema,
        "target_object_name": targets["fact"],
        "source_count": sum(source_counts.values()),
        "target_count": fact_count,
    })

    if errors and fail_on_dq_error:
        raise ValueError("Data quality checks failed: " + "; ".join(errors))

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
