# Databricks notebook source
# MAGIC %md
# MAGIC # Executive AI Reporting - Configuration
# MAGIC
# MAGIC Central configuration for the Executive AI Reporting pipeline: source tables, target tables/views,
# MAGIC fiscal calendar settings and the seed list of AI keywords used to classify courses.
# MAGIC
# MAGIC Loaded by `Exec_AI_Reporting_Pipeline` via `%run ./Includes/Exec_AI_Config`.
# MAGIC Values marked **ASSUMPTION** must be confirmed before production use.

# COMMAND ----------

from urllib.parse import urlparse

# COMMAND ----------

# DBTITLE 1,Source tables (already populated by the existing ingestion pipelines)
EXEC_AI_SOURCES = {
    "linkedin": "corp_us_mart.Txn_Mrt_Corp_DD_Learning_LinkedInLearning_ActivityReports_Glbl",
    "pluralsight": {
        "PluralsightSkills": "corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightSkills_Content_Progress_Glbl",
        "PluralsightTQ": "corp_us_mart.Txn_Mrt_Corp_DD_Learning_PluralsightTQ_Content_Progress_Glbl",
    },
    "udemy": "corp_us_mart.Txn_Mrt_Corp_DD_Learning_Udemy_Glbl",
    # BrainStorm has no lake/mart table yet. If the lake table exists it is used; otherwise the archived
    # raw Parquet files written by API_Extraction/BrainStorm_API_Data_Extraction_Script are read.
    "brainstorm_lake_table": "corp_us_lake.corp_dd_learning_brainstorm",
    "brainstorm_archive_file_glob": "BrainStorm_API_Internal_*.parquet",
    # ASSUMPTION: raw bucket follows the prod naming pattern with the environment short code substituted.
    "brainstorm_archive_path_template": "s3://tpc-aws-ted-{env_short}-edpp-raw-corp-us-east-1/corp_us_raw/DDTLearningAnalyticsHub/archive/BrainStorm/",
    # Workday / org delta tables
    "worker": "corp_us_hub.ref_worker_data_edb_glbl",
    "supervisory_org": "corp_us_mart.Ref_worker_sprvsry_org_data_edb_glbl",
    "manager_hierarchy": "corp_us_mart.ref_corp_dd_manager_subordinates_hrchy_glbl",
}

# Source-system labels written to the fact table (aligned with Aud_Src_Sys_Id values used elsewhere)
SOURCE_LABELS = {
    "linkedin": "LinkedIn Learning",
    "udemy": "Udemy",
    "brainstorm": "BrainStorm",
}

# ASSUMPTION: BrainStorm "Duration" unit is unknown - value is divided by this to get hours (60.0 if minutes).
BRAINSTORM_DURATION_TO_HOURS_DIVISOR = 1.0

# COMMAND ----------

# DBTITLE 1,Target objects (created/overwritten by the pipeline)
def exec_ai_targets(schema):
    """Fully-qualified names of every table and Power BI view the pipeline owns."""
    return {
        "keywords": f"{schema}.ref_mrt_corp_dd_exec_ai_keywords_glbl",
        "dim_employee": f"{schema}.ref_mrt_corp_dd_exec_ai_dim_employee_glbl",
        "dim_date": f"{schema}.ref_mrt_corp_dd_exec_ai_dim_date_glbl",
        "dim_course": f"{schema}.ref_mrt_corp_dd_exec_ai_dim_course_glbl",
        "fact": f"{schema}.txn_mrt_corp_dd_exec_ai_learning_fact_glbl",
        "kpi_monthly": f"{schema}.agg_mrt_corp_dd_exec_ai_kpi_monthly_glbl",
        "org_adoption": f"{schema}.agg_mrt_corp_dd_exec_ai_org_adoption_glbl",
        "views": {
            "fact": f"{schema}.vw_mrt_corp_dd_exec_ai_learning_fact_glbl",
            "dim_employee": f"{schema}.vw_mrt_corp_dd_exec_ai_dim_employee_glbl",
            "dim_date": f"{schema}.vw_mrt_corp_dd_exec_ai_dim_date_glbl",
            "dim_course": f"{schema}.vw_mrt_corp_dd_exec_ai_dim_course_glbl",
            "dim_manager": f"{schema}.vw_mrt_corp_dd_exec_ai_dim_manager_glbl",
            "bridge_manager": f"{schema}.vw_mrt_corp_dd_exec_ai_bridge_manager_hrchy_glbl",
            "kpi_monthly": f"{schema}.vw_mrt_corp_dd_exec_ai_kpi_monthly_glbl",
            "org_adoption": f"{schema}.vw_mrt_corp_dd_exec_ai_org_adoption_glbl",
        },
    }

DEFAULT_TARGET_SCHEMA = "corp_us_mart"

# COMMAND ----------

# DBTITLE 1,Calendar settings
FISCAL_YEAR_START_MONTH = 4          # Takeda fiscal year starts 1 April (FY2025 = Apr-2025 .. Mar-2026)
CALENDAR_START_DATE = "2021-04-01"   # Earliest date generated in the date dimension

# COMMAND ----------

# DBTITLE 1,AI keyword seed (business-editable copy lives in the keywords table)
# (keyword, ai_topic, priority). Lower priority wins when a course matches several topics.
# Matching is case-insensitive on whole words/phrases. The pipeline only INSERTS missing keywords,
# so edits/deactivations made directly in the keywords table are preserved between runs.
AI_KEYWORD_SEED = [
    ("generative ai", "Generative AI & LLMs", 1),
    ("genai", "Generative AI & LLMs", 1),
    ("gen ai", "Generative AI & LLMs", 1),
    ("chatgpt", "Generative AI & LLMs", 1),
    ("openai", "Generative AI & LLMs", 1),
    ("gpt", "Generative AI & LLMs", 1),
    ("copilot", "Generative AI & LLMs", 1),
    ("llm", "Generative AI & LLMs", 1),
    ("llms", "Generative AI & LLMs", 1),
    ("large language model", "Generative AI & LLMs", 1),
    ("large language models", "Generative AI & LLMs", 1),
    ("prompt engineering", "Generative AI & LLMs", 1),
    ("prompting", "Generative AI & LLMs", 1),
    ("agentic", "Generative AI & LLMs", 1),
    ("ai agent", "Generative AI & LLMs", 1),
    ("ai agents", "Generative AI & LLMs", 1),
    ("machine learning", "Machine Learning & Data Science", 2),
    ("deep learning", "Machine Learning & Data Science", 2),
    ("neural network", "Machine Learning & Data Science", 2),
    ("neural networks", "Machine Learning & Data Science", 2),
    ("natural language processing", "Machine Learning & Data Science", 2),
    ("nlp", "Machine Learning & Data Science", 2),
    ("computer vision", "Machine Learning & Data Science", 2),
    ("mlops", "Machine Learning & Data Science", 2),
    ("data science", "Machine Learning & Data Science", 2),
    ("responsible ai", "AI Foundations & Responsible AI", 3),
    ("ai ethics", "AI Foundations & Responsible AI", 3),
    ("artificial intelligence", "AI Foundations & Responsible AI", 3),
    ("ai", "AI Foundations & Responsible AI", 3),
]

# COMMAND ----------

# DBTITLE 1,Environment detection
def detect_env_short(default="dev"):
    """Return the workspace environment short code (e.g. 'prd', 'tst', 'dev') from the workspace URL.

    Mirrors Includes/Get_Env.extract_databricks_info but returns the raw short code used in bucket names.
    """
    try:
        workspace_name = spark.conf.get("spark.databricks.workspaceUrl").split('.')[0]
        workspace_info = urlparse(workspace_name).path.split('-')[1]
        return workspace_info[2:].lower() if len(workspace_info) >= 4 else default
    except Exception:
        return default
