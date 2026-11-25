# Databricks notebook source
# MAGIC %md
# MAGIC # Executive AI Reporting - Functions
# MAGIC
# MAGIC Transformation library for the Executive AI Reporting pipeline. Loaded by `Exec_AI_Reporting_Pipeline`
# MAGIC via `%run ./Includes/Exec_AI_Functions` (after `Exec_AI_Config`).
# MAGIC
# MAGIC | Layer | Function | Output |
# MAGIC |---|---|---|
# MAGIC | Reference | `seed_ai_keywords`, `load_active_keywords`, `build_ai_patterns` | AI keyword table + regex patterns |
# MAGIC | Sources | `read_linkedin`, `read_pluralsight`, `read_udemy`, `read_brainstorm` | Conformed learning rows |
# MAGIC | Dimensions | `build_dim_employee`, `build_dim_date`, `build_dim_course` | Star-schema dimensions |
# MAGIC | Fact | `build_learning_fact` | One row per learner x course enrolment, AI-classified |
# MAGIC | Aggregates | `build_kpi_monthly`, `build_org_adoption` | Pre-computed executive KPIs |
# MAGIC | Serving | `create_powerbi_views` | `vw_mrt_corp_dd_exec_ai_*` views for Power BI |
# MAGIC | Quality | `run_quality_checks` | Errors / warnings / metrics |

# COMMAND ----------

import re
from datetime import date, timedelta
from functools import reduce

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, IntegerType, StringType, StructField, StructType

# Overridable for local testing (e.g. "parquet"); production uses Delta.
TABLE_FORMAT = "delta"

# Values treated as "no data" in source columns (includes the BrainStorm extractor's UNKNOWN/DUMMY_ fillers)
NULL_TOKENS = ["", "UNKNOWN", "NULL", "NONE", "NAN", "N/A"]

CONFORMED_COLUMNS = [
    "source_system", "email", "source_empl_id", "course_id", "course_name", "course_category",
    "course_duration_hrs", "hours_completed", "registration_date", "completion_date",
    "percentage_complete", "source_dd_flag", "source_loaded_at",
]

# COMMAND ----------

# DBTITLE 1,Generic helpers
def table_exists(spark, name):
    try:
        return spark.catalog.tableExists(name)
    except Exception:
        return False

def col_or_null(df, *names):
    """Coalesce of the named columns that exist in df (case-insensitive), as strings; NULL if none exist."""
    lookup = {c.lower(): c for c in df.columns}
    existing = [F.col(f"`{lookup[n.lower()]}`").cast("string") for n in names if n.lower() in lookup]
    if not existing:
        return F.lit(None).cast("string")
    return existing[0] if len(existing) == 1 else F.coalesce(*existing)

def clean_str(c):
    """Trim and null-out placeholder values (blank, UNKNOWN, NULL, N/A, DUMMY_*)."""
    s = F.trim(c.cast("string"))
    is_placeholder = s.isNull() | F.upper(s).isin(NULL_TOKENS) | F.upper(s).startswith("DUMMY_")
    return F.when(is_placeholder, F.lit(None).cast("string")).otherwise(s)

def to_double_safe(c):
    """Parse numbers like '85', '85.5', '85%', '1,234' without failing under ANSI mode."""
    s = F.regexp_replace(clean_str(c), r"[%,\s]", "")
    return F.when(s.rlike(r"^-?[0-9]+(\.[0-9]+)?$"), s.cast("double")).otherwise(F.lit(None).cast("double"))

def to_date_safe(c):
    """Parse ISO / US / slash dates, timestamps and epoch-millis strings into a DATE (NULL if unparseable)."""
    s = clean_str(c)
    token = F.split(s, "[ T]").getItem(0)
    return F.to_date(F.coalesce(
        F.when(s.rlike(r"^[0-9]{12,13}$"), F.timestamp_seconds((s.cast("long") / 1000).cast("long"))),
        F.try_to_timestamp(token, F.lit("yyyy-MM-dd")),
        F.try_to_timestamp(token, F.lit("M/d/yyyy")),
        F.try_to_timestamp(token, F.lit("yyyy/M/d")),
    ))

def fiscal_year_start(as_of, start_month):
    """First day of the fiscal year containing as_of."""
    year = as_of.year if as_of.month >= start_month else as_of.year - 1
    return date(year, start_month, 1)

def fiscal_year_number_col(date_col, start_month):
    return F.when(F.month(date_col) >= start_month, F.year(date_col)).otherwise(F.year(date_col) - 1)

def write_table(df, name):
    df.write.format(TABLE_FORMAT).mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)

# COMMAND ----------

# DBTITLE 1,AI keyword reference + classification
def seed_ai_keywords(spark, table, seed):
    """Create the keyword table if needed and insert any seed keywords not already present.

    Existing rows (including business edits such as is_active = false) are never updated.
    """
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            keyword STRING, ai_topic STRING, priority INT, is_active BOOLEAN, created_dts TIMESTAMP
        ) USING {TABLE_FORMAT}
    """)
    schema = StructType([
        StructField("keyword", StringType()), StructField("ai_topic", StringType()),
        StructField("priority", IntegerType()), StructField("is_active", BooleanType()),
    ])
    seed_df = spark.createDataFrame([(k.strip().lower(), t, int(p), True) for k, t, p in seed], schema)
    existing = spark.table(table).select(F.lower(F.trim("keyword")).alias("keyword"))
    new_rows = seed_df.join(existing, "keyword", "left_anti").withColumn("created_dts", F.current_timestamp())
    inserted = new_rows.count()
    if inserted:
        new_rows.select("keyword", "ai_topic", "priority", "is_active", "created_dts").write.insertInto(table)
    return inserted

def load_active_keywords(spark, table):
    rows = spark.table(table).filter(F.coalesce(F.col("is_active"), F.lit(True))).collect()
    return [(r["keyword"], r["ai_topic"], r["priority"]) for r in rows]

def build_ai_patterns(keywords):
    """Build one case-insensitive whole-word regex per AI topic (ordered by priority) plus a combined regex.

    Returns ([(topic, pattern), ...], combined_pattern). Patterns are valid for both Python `re` and Java/Spark.
    """
    topics = {}
    for keyword, topic, priority in keywords:
        keyword = (keyword or "").strip().lower()
        if not keyword or not topic:
            continue
        priority = 99 if priority is None else int(priority)
        entry = topics.setdefault(topic, {"priority": priority, "keywords": set()})
        entry["priority"] = min(entry["priority"], priority)
        entry["keywords"].add(keyword)

    def to_regex(words):
        alternatives = sorted(
            (r"\s+".join(re.escape(part) for part in w.split()) for w in words), key=len, reverse=True
        )
        return r"(?i)(?<![a-z0-9])(" + "|".join(alternatives) + r")(?![a-z0-9])"

    ordered = sorted(topics.items(), key=lambda kv: (kv[1]["priority"], kv[0]))
    topic_patterns = [(topic, to_regex(entry["keywords"])) for topic, entry in ordered]
    all_words = set().union(*(entry["keywords"] for entry in topics.values())) if topics else set()
    combined = to_regex(all_words) if all_words else None
    return topic_patterns, combined

def classify_ai(df, text_col, topic_patterns, combined_pattern):
    """Add ai_topic, is_ai_course and ai_keyword_matched columns based on text_col."""
    text = F.coalesce(F.col(text_col), F.lit(""))
    if not topic_patterns:
        return (df.withColumn("ai_topic", F.lit(None).cast("string"))
                  .withColumn("is_ai_course", F.lit(False))
                  .withColumn("ai_keyword_matched", F.lit(None).cast("string")))

    topic_expr = None
    for topic, pattern in topic_patterns:
        topic_expr = (F.when(text.rlike(pattern), F.lit(topic)) if topic_expr is None
                      else topic_expr.when(text.rlike(pattern), F.lit(topic)))
    matched = F.lower(F.regexp_extract(text, combined_pattern, 1))
    return (df.withColumn("ai_topic", topic_expr)
              .withColumn("is_ai_course", F.col("ai_topic").isNotNull())
              .withColumn("ai_keyword_matched", F.when(matched == "", F.lit(None)).otherwise(matched)))

# COMMAND ----------

# DBTITLE 1,Source readers (conform every platform to the same columns)
def _conform(df, source_system, email, empl_id, course_id, course_name, category, duration_hrs,
             hours_completed, registration, completion, pct, dd_flag, loaded_at):
    source_col = source_system if not isinstance(source_system, str) else F.lit(source_system)
    return df.select(
        source_col.alias("source_system"),
        F.lower(clean_str(email)).alias("email"),
        clean_str(empl_id).alias("source_empl_id"),
        clean_str(course_id).alias("course_id"),
        clean_str(course_name).alias("course_name"),
        clean_str(category).alias("course_category"),
        to_double_safe(duration_hrs).alias("course_duration_hrs"),
        to_double_safe(hours_completed).alias("hours_completed"),
        to_date_safe(registration).alias("registration_date"),
        to_date_safe(completion).alias("completion_date"),
        to_double_safe(pct).alias("percentage_complete"),
        clean_str(dd_flag).alias("source_dd_flag"),
        clean_str(loaded_at).alias("source_loaded_at"),
    )

def read_linkedin(spark, table, label):
    df = spark.table(table)
    if "content_type" in [c.lower() for c in df.columns]:
        # Same rule as the consolidated learning view: individual videos are excluded
        df = df.filter(F.upper(F.trim(col_or_null(df, "Content_type"))) != "VIDEO")
    return _conform(
        df, label, col_or_null(df, "Email"), col_or_null(df, "empl_id"), col_or_null(df, "Course_Number"),
        F.coalesce(clean_str(col_or_null(df, "Course_Name_English")), clean_str(col_or_null(df, "Course_Name"))),
        col_or_null(df, "Course_Label"), col_or_null(df, "Duration_Hrs"), col_or_null(df, "Hrs_Completed"),
        col_or_null(df, "Date_of_Registration", "Training_Date"), col_or_null(df, "Completed_At", "Date_Completed"),
        col_or_null(df, "Percentage_Complete"), col_or_null(df, "Data_And_Digital_Flag"),
        col_or_null(df, "Aud_Load_Dts"),
    )

def read_pluralsight(spark, table, label):
    df = spark.table(table)
    return _conform(
        df, label, col_or_null(df, "Email"), col_or_null(df, "empl_id"), col_or_null(df, "Course_Number"),
        col_or_null(df, "Course_Name"), col_or_null(df, "Course_Label"), col_or_null(df, "Duration_Hrs"),
        col_or_null(df, "Total_Hours", "Hrs_Completed"), col_or_null(df, "Training_Date", "Date_of_Registration"),
        col_or_null(df, "Date_Completed"), col_or_null(df, "Percentage_Complete"),
        col_or_null(df, "Data_And_Digital_Flag"), col_or_null(df, "Aud_Load_Dts"),
    )

def read_udemy(spark, table, label):
    df = spark.table(table)
    return _conform(
        df, label, col_or_null(df, "Email"), col_or_null(df, "empl_id"), col_or_null(df, "Course_Number"),
        F.coalesce(clean_str(col_or_null(df, "Course_Name_English")), clean_str(col_or_null(df, "Course_Name"))),
        col_or_null(df, "Course_Label"), col_or_null(df, "Duration_Hrs"), col_or_null(df, "Hrs_Completed"),
        col_or_null(df, "Date_of_Registration", "Training_Date"),
        col_or_null(df, "Course_first_completion_date", "Date_Completed"),
        col_or_null(df, "Percentage_Complete"), col_or_null(df, "Data_And_Digital_Flag"),
        col_or_null(df, "Aud_Load_Dts"),
    )

def read_brainstorm(spark, lake_table, archive_path, file_glob, label, duration_divisor):
    """Read BrainStorm learner activity from the lake table, or from archived raw Parquet if no table exists.

    The raw landing file only holds the latest incremental window, so the archive (every run) is read and
    de-duplicated to the latest version of each activity.
    """
    if table_exists(spark, lake_table):
        df = spark.table(lake_table)
    else:
        path = archive_path if archive_path.endswith("/") else archive_path + "/"
        df = spark.read.parquet(path + file_glob)

    activity_key = F.coalesce(
        clean_str(col_or_null(df, "Activity_Id")),
        F.concat_ws("||", F.lower(clean_str(col_or_null(df, "Email"))), clean_str(col_or_null(df, "Course_Id")),
                    clean_str(col_or_null(df, "Course_Name")), clean_str(col_or_null(df, "Date_Started")),
                    clean_str(col_or_null(df, "Date_Completed"))),
    )
    latest = Window.partitionBy("_activity_key").orderBy(col_or_null(df, "aud_load_dts").desc_nulls_last())
    df = (df.withColumn("_activity_key", activity_key)
            .withColumn("_rn", F.row_number().over(latest))
            .filter("_rn = 1"))

    duration_hrs = to_double_safe(col_or_null(df, "Duration")) / F.lit(float(duration_divisor))
    pct = to_double_safe(col_or_null(df, "Percentage_Complete"))
    completed = to_date_safe(col_or_null(df, "Date_Completed")).isNotNull() | (pct >= 100)
    return _conform(
        df, label, col_or_null(df, "Email"), F.lit(None), col_or_null(df, "Course_Id"),
        col_or_null(df, "Course_Name"), col_or_null(df, "Category_Name"), duration_hrs,
        F.when(completed, duration_hrs), col_or_null(df, "Date_Started"), col_or_null(df, "Date_Completed"),
        pct, F.lit(None), col_or_null(df, "aud_load_dts"),
    )

def read_all_sources(spark, sources, labels, brainstorm_archive_path, brainstorm_duration_divisor):
    """Read every configured source. Missing/unreadable sources are skipped and reported, not fatal."""
    frames, counts, skipped = [], {}, {}

    readers = [(labels["linkedin"], lambda: read_linkedin(spark, sources["linkedin"], labels["linkedin"]))]
    for label, table in sources["pluralsight"].items():
        readers.append((label, lambda t=table, l=label: read_pluralsight(spark, t, l)))
    readers.append((labels["udemy"], lambda: read_udemy(spark, sources["udemy"], labels["udemy"])))
    readers.append((labels["brainstorm"], lambda: read_brainstorm(
        spark, sources["brainstorm_lake_table"], brainstorm_archive_path, sources["brainstorm_archive_file_glob"],
        labels["brainstorm"], brainstorm_duration_divisor)))

    for label, reader in readers:
        try:
            df = reader()
            counts[label] = df.count()
            frames.append(df)
        except Exception as e:
            skipped[label] = str(e).splitlines()[0][:300]
    return frames, counts, skipped

# COMMAND ----------

# DBTITLE 1,Dimensions
def build_dim_employee(spark, worker_table, supervisory_org_table):
    """Current Workday snapshot: one row per work email (latest load), with org attributes and manager."""
    w = spark.table(worker_table)
    w = w.withColumn("_email", F.lower(F.trim(col_or_null(w, "eml_prmry_wrk"))))
    w = w.filter(F.col("_email").isNotNull() & (F.col("_email") != ""))
    latest = Window.partitionBy("_email").orderBy(col_or_null(w, "aud_load_dts").desc_nulls_last())
    w = w.withColumn("_rn", F.row_number().over(latest)).filter("_rn = 1")

    tet = F.coalesce(clean_str(col_or_null(w, "tet")), F.lit("Unassigned"))
    emp = w.select(
        F.col("_email").alias("email"),
        clean_str(col_or_null(w, "empl_id")).alias("empl_id"),
        clean_str(col_or_null(w, "worker")).alias("employee_name"),
        clean_str(col_or_null(w, "wrker_typ")).alias("worker_type"),
        clean_str(col_or_null(w, "actv_trm")).alias("active_status"),
        to_date_safe(col_or_null(w, "term_dt")).alias("termination_date"),
        clean_str(col_or_null(w, "mngment_lvl")).alias("management_level"),
        clean_str(col_or_null(w, "job_titl")).alias("job_title"),
        clean_str(col_or_null(w, "job_fmly")).alias("job_family"),
        tet.alias("tet"),
        F.coalesce(clean_str(col_or_null(w, "tet_1")), F.lit("Unassigned")).alias("tet_1"),
        F.coalesce(clean_str(col_or_null(w, "tet_2")), F.lit("Unassigned")).alias("tet_2"),
        F.coalesce(clean_str(col_or_null(w, "tet_3")), F.lit("Unassigned")).alias("tet_3"),
        F.coalesce(clean_str(col_or_null(w, "cntry_reg")), clean_str(col_or_null(w, "cntry")),
                   clean_str(col_or_null(w, "locon")), F.lit("NA")).alias("country_region"),
        F.coalesce(clean_str(col_or_null(w, "cntry")), clean_str(col_or_null(w, "locon")), F.lit("NA")).alias("country"),
        F.trim(col_or_null(w, "sprvsry_org_id")).alias("sprvsry_org_id"),
        F.when(tet == "Data, Digital & Technology", "DD&T").otherwise("Non-DD&T").alias("registration_type"),
    )
    emp = (emp.withColumn("is_employee", F.coalesce(F.lower(F.col("worker_type")) == "employee", F.lit(False)))
              .withColumn("is_active", F.col("termination_date").isNull() | (F.col("termination_date") > F.current_date())))

    if table_exists(spark, supervisory_org_table):
        org = spark.table(supervisory_org_table)
        org = (org.select(F.trim(col_or_null(org, "sprvsry_org_id")).alias("sprvsry_org_id"),
                          clean_str(col_or_null(org, "Manager")).alias("manager_name"),
                          clean_str(col_or_null(org, "manager_id")).alias("manager_id"))
                  .dropDuplicates(["sprvsry_org_id"]))
        emp = emp.join(org, "sprvsry_org_id", "left")
    else:
        emp = emp.withColumn("manager_name", F.lit(None).cast("string")).withColumn("manager_id", F.lit(None).cast("string"))

    return emp.withColumn("aud_load_dts", F.current_timestamp())

def build_dim_date(spark, start_date, fy_start_month, as_of=None):
    """Daily calendar from start_date to the end of the next fiscal year, with fiscal attributes."""
    as_of = as_of or date.today()
    current_fy_start = fiscal_year_start(as_of, fy_start_month)
    end_date = date(current_fy_start.year + 2, fy_start_month, 1) - timedelta(days=1)
    current_fy_number = current_fy_start.year

    d = spark.sql(f"SELECT explode(sequence(to_date('{start_date}'), to_date('{end_date.isoformat()}'), interval 1 day)) AS date")
    fy_number = fiscal_year_number_col(F.col("date"), fy_start_month)
    fiscal_month = ((F.month("date") - fy_start_month + 12) % 12) + 1
    return (d.withColumn("calendar_year", F.year("date"))
             .withColumn("month_number", F.month("date"))
             .withColumn("month_name", F.date_format("date", "MMM"))
             .withColumn("year_month", F.date_format("date", "yyyy-MM"))
             .withColumn("year_month_sort", F.year("date") * 100 + F.month("date"))
             .withColumn("fiscal_year_number", fy_number)
             .withColumn("fiscal_year", F.concat(F.lit("FY"), fy_number.cast("string")))
             .withColumn("fiscal_month_number", fiscal_month)
             .withColumn("fiscal_quarter", F.concat(F.lit("Q"), (F.floor((fiscal_month - 1) / 3) + 1).cast("string")))
             .withColumn("is_current_fy", fy_number == F.lit(current_fy_number))
             .withColumn("is_fytd", (fy_number == F.lit(current_fy_number)) & (F.col("date") <= F.lit(as_of))))

def build_dim_course(fact):
    return (fact.groupBy("course_key")
                .agg(F.max("source_system").alias("source_system"),
                     F.max("course_id").alias("course_id"),
                     F.max("course_name").alias("course_name"),
                     F.max("course_category").alias("course_category"),
                     F.max("ai_topic").alias("ai_topic"),
                     F.max("is_ai_course").alias("is_ai_course"),
                     F.max("ai_keyword_matched").alias("ai_keyword_matched"),
                     F.max("course_duration_hrs").alias("course_duration_hrs"))
                .withColumn("aud_load_dts", F.current_timestamp()))

# COMMAND ----------

# DBTITLE 1,Fact
def build_learning_fact(source_frames, dim_employee, topic_patterns, combined_pattern, fy_start_month):
    """Union conformed sources, de-duplicate, AI-classify and link to Workday. One row per enrolment."""
    union = reduce(lambda a, b: a.unionByName(b), source_frames)
    union = union.filter(F.col("email").isNotNull() & F.col("course_name").isNotNull())

    course_ref = F.coalesce(F.col("course_id"), F.lower(F.col("course_name")))
    union = (union
             .withColumn("course_key", F.sha2(F.concat_ws("||", F.col("source_system"), course_ref), 256))
             .withColumn("record_key", F.sha2(F.concat_ws(
                 "||", F.col("source_system"), F.col("email"), course_ref,
                 F.coalesce(F.col("registration_date").cast("string"), F.lit(""))), 256)))

    best = Window.partitionBy("record_key").orderBy(
        F.col("completion_date").desc_nulls_last(), F.col("percentage_complete").desc_nulls_last(),
        F.col("hours_completed").desc_nulls_last(), F.col("source_loaded_at").desc_nulls_last())
    fact = union.withColumn("_rn", F.row_number().over(best)).filter("_rn = 1").drop("_rn")

    is_completed = F.col("completion_date").isNotNull() | F.coalesce(F.col("percentage_complete") >= 100, F.lit(False))
    activity_date = F.coalesce(F.col("completion_date"), F.col("registration_date"))
    fy_number = fiscal_year_number_col(F.col("activity_date"), fy_start_month)
    fact = (fact
            .withColumn("is_completed", is_completed)
            .withColumn("activity_date", activity_date)
            .withColumn("fiscal_year_number", fy_number)
            .withColumn("fiscal_year", F.when(fy_number.isNotNull(), F.concat(F.lit("FY"), fy_number.cast("string"))))
            .withColumn("year_month", F.date_format("activity_date", "yyyy-MM"))
            .withColumn("learning_hours", F.coalesce(
                F.col("hours_completed"), F.when(F.col("is_completed"), F.col("course_duration_hrs")), F.lit(0.0)))
            .withColumn("_ai_text", F.concat_ws(" ", F.col("course_name"), F.col("course_category"))))
    fact = classify_ai(fact, "_ai_text", topic_patterns, combined_pattern).drop("_ai_text")

    emp = dim_employee.select(F.col("email"), F.col("empl_id").alias("_wd_empl_id"))
    fact = (fact.join(emp, "email", "left")
                .withColumn("is_workday_matched", F.col("_wd_empl_id").isNotNull())
                .withColumn("empl_id", F.coalesce(F.col("_wd_empl_id"), F.col("source_empl_id"))))

    return fact.select(
        "record_key", "source_system", "email", "empl_id", "is_workday_matched", "course_key", "course_id",
        "course_name", "course_category", "ai_topic", "is_ai_course", "ai_keyword_matched", "registration_date",
        "completion_date", "activity_date", "fiscal_year", "fiscal_year_number", "year_month",
        "percentage_complete", "is_completed", "course_duration_hrs", "learning_hours", "source_dd_flag",
        F.current_timestamp().alias("aud_load_dts"),
    )

# COMMAND ----------

# DBTITLE 1,Aggregates
ORG_COLUMNS = ["tet", "tet_1", "country_region"]

def _with_org(fact, dim_employee):
    emp = dim_employee.select("email", *ORG_COLUMNS)
    joined = fact.join(emp, "email", "left")
    for c in ORG_COLUMNS:
        joined = joined.withColumn(c, F.coalesce(F.col(c), F.lit("Not in Workday")))
    return joined

def build_kpi_monthly(fact, dim_employee):
    """Monthly AI learning KPIs by fiscal month, platform, TET, TET-1 and country/region."""
    ai = F.col("is_ai_course")
    done = ai & F.col("is_completed")
    return (_with_org(fact.filter(F.col("activity_date").isNotNull()), dim_employee)
            .groupBy("fiscal_year", "fiscal_year_number", "year_month", "source_system", *ORG_COLUMNS)
            .agg(F.countDistinct("email").alias("learners_all"),
                 F.countDistinct(F.when(ai, F.col("email"))).alias("ai_learners"),
                 F.countDistinct(F.when(done, F.col("email"))).alias("ai_completers"),
                 F.sum(F.when(ai, 1).otherwise(0)).alias("ai_enrollments"),
                 F.sum(F.when(done, 1).otherwise(0)).alias("ai_completions"),
                 F.round(F.sum(F.when(ai, F.col("learning_hours")).otherwise(0.0)), 2).alias("ai_learning_hours"),
                 F.round(F.sum("learning_hours"), 2).alias("total_learning_hours"))
            .withColumn("aud_load_dts", F.current_timestamp()))

def build_org_adoption(fact, dim_employee, fy_start_month, as_of=None):
    """Fiscal-year-to-date AI adoption of the current active employee population by TET / TET-1 / region."""
    as_of = as_of or date.today()
    fy_start = fiscal_year_start(as_of, fy_start_month)
    population = dim_employee.filter(F.col("is_active") & F.col("is_employee")).select("email", *ORG_COLUMNS)

    headcount = population.groupBy(*ORG_COLUMNS).agg(F.countDistinct("email").alias("active_headcount"))
    per_learner = (fact.filter(F.col("is_ai_course") & F.col("activity_date").between(F.lit(fy_start), F.lit(as_of)))
                       .groupBy("email")
                       .agg(F.max(F.col("is_completed").cast("int")).alias("_completed"),
                            F.sum("learning_hours").alias("_hours")))
    learners = (population.join(per_learner, "email", "inner")
                          .groupBy(*ORG_COLUMNS)
                          .agg(F.countDistinct("email").alias("ai_learners_fytd"),
                               F.sum("_completed").alias("ai_completers_fytd"),
                               F.round(F.sum("_hours"), 2).alias("ai_learning_hours_fytd")))

    fy_label = f"FY{fy_start.year}"
    return (headcount.join(learners, ORG_COLUMNS, "left")
                     .fillna(0, subset=["ai_learners_fytd", "ai_completers_fytd", "ai_learning_hours_fytd"])
                     .withColumn("ai_adoption_pct", F.round(F.col("ai_learners_fytd") / F.col("active_headcount"), 4))
                     .withColumn("ai_completion_pct", F.round(F.col("ai_completers_fytd") / F.col("active_headcount"), 4))
                     .withColumn("fiscal_year", F.lit(fy_label))
                     .withColumn("as_of_date", F.lit(as_of))
                     .withColumn("aud_load_dts", F.current_timestamp()))

# COMMAND ----------

# DBTITLE 1,Power BI serving views
def create_powerbi_views(spark, targets, manager_hierarchy_table):
    """(Re)create the views Power BI connects to. Returns list of views created."""
    views = targets["views"]
    created = []
    for key in ["fact", "dim_employee", "dim_date", "dim_course", "kpi_monthly", "org_adoption"]:
        spark.sql(f"CREATE OR REPLACE VIEW {views[key]} AS SELECT * FROM {targets[key]}")
        created.append(views[key])

    if table_exists(spark, manager_hierarchy_table):
        # Every manager -> all direct/indirect subordinates, plus a level-0 self row so "my org" includes the manager
        spark.sql(f"""
            CREATE OR REPLACE VIEW {views['bridge_manager']} AS
            SELECT DISTINCT lower(trim(manager_eml_prmry_wrk)) AS manager_email,
                            lower(trim(empl_eml_prmry_wrk))    AS employee_email,
                            CAST(manager_empl_reltn_lvl AS INT) AS hierarchy_level
            FROM {manager_hierarchy_table}
            WHERE manager_eml_prmry_wrk IS NOT NULL AND empl_eml_prmry_wrk IS NOT NULL
            UNION
            SELECT DISTINCT lower(trim(manager_eml_prmry_wrk)), lower(trim(manager_eml_prmry_wrk)), 0
            FROM {manager_hierarchy_table}
            WHERE manager_eml_prmry_wrk IS NOT NULL
        """)
        spark.sql(f"""
            CREATE OR REPLACE VIEW {views['dim_manager']} AS
            SELECT lower(trim(manager_eml_prmry_wrk)) AS manager_email,
                   max(manager)                       AS manager_name,
                   max(CAST(manager_id AS STRING))    AS manager_id
            FROM {manager_hierarchy_table}
            WHERE manager_eml_prmry_wrk IS NOT NULL
            GROUP BY lower(trim(manager_eml_prmry_wrk))
        """)
        created += [views["bridge_manager"], views["dim_manager"]]
    return created

# COMMAND ----------

# DBTITLE 1,Data quality
def run_quality_checks(fact, source_counts, skipped_sources, min_workday_match_rate=0.8):
    """Return (errors, warnings, metrics). Errors should fail the run; warnings are logged only."""
    errors, warnings, metrics = [], [], {}
    total = fact.count()
    metrics["fact_rows"] = total
    if total == 0:
        errors.append("Fact table is empty - no learning records from any source.")
        return errors, warnings, metrics

    duplicates = total - fact.select("record_key").distinct().count()
    metrics["duplicate_record_keys"] = duplicates
    if duplicates:
        errors.append(f"{duplicates} duplicate record_key values in fact table.")

    stats = fact.agg(
        F.sum(F.col("is_workday_matched").cast("int")).alias("matched"),
        F.sum(F.col("is_ai_course").cast("int")).alias("ai_rows"),
        F.sum(F.col("activity_date").isNull().cast("int")).alias("no_date"),
    ).first()
    metrics["workday_match_rate"] = round((stats["matched"] or 0) / total, 4)
    metrics["ai_course_row_share"] = round((stats["ai_rows"] or 0) / total, 4)
    metrics["rows_without_activity_date"] = stats["no_date"] or 0
    metrics["source_counts"] = source_counts

    if metrics["workday_match_rate"] < min_workday_match_rate:
        warnings.append(f"Only {metrics['workday_match_rate']:.1%} of learning rows matched a Workday employee.")
    if not stats["ai_rows"]:
        warnings.append("No AI courses were identified - check the keywords table.")
    for label, reason in skipped_sources.items():
        warnings.append(f"Source '{label}' skipped: {reason}")
    for label, count in source_counts.items():
        if count == 0:
            warnings.append(f"Source '{label}' returned 0 rows.")
    return errors, warnings, metrics
