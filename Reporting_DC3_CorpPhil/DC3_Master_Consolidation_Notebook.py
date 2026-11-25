# Databricks notebook source
# MAGIC %md
# MAGIC # DC3 Master Consolidation Notebook
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window


# COMMAND ----------

historic_path = "s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/DC3_Historic_Reports/mrt_corp_dd_learning_dc3_historic_report_unified/"

mexico_path = "s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report_dc3_mexico"

sharepoint_path = "s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CVENT_SP/mrt_corp_dd_learning_dc3curp_sharepoint_report/"

pdf_path = "s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/pdf_tracking/"

output_path = "s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report_dc3_mexico_historical_complete"


# COMMAND ----------

# DBTITLE 1,Load sources and build master
df_historic = spark.read.format("delta").load(historic_path)
df_mexico = spark.read.format("delta").load(mexico_path)
df_sp = spark.read.format("delta").load(sharepoint_path)
df_pdf = spark.read.format("delta").load(pdf_path)

# ============================================================
# HELPERS
# ============================================================

def normalize_text(c):
    return F.trim(
        F.regexp_replace(
            F.lower(F.col(c)),
            r"\s+",
            " "
        )
    )


def normalize_date(c):

    parsed = F.coalesce(
        F.try_to_timestamp(F.col(c), F.lit("yyyy/MM/dd")),
        F.try_to_timestamp(F.col(c), F.lit("yyyy-MM-dd")),
        F.try_to_timestamp(F.col(c), F.lit("dd/MM/yyyy")),
        F.try_to_timestamp(F.col(c), F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp(F.col(c), F.lit("yyyy/MM/dd HH:mm:ss"))
    )

    return F.date_format(parsed, "yyyy/MM/dd")


# ============================================================
# STEP 1
# HISTORIC --> EMAIL USING CURP
# ============================================================

df_email_lookup = (
    df_sp
    .select(
        F.lower(F.trim(F.col("curp"))).alias("curp_join"),
        F.lower(
            F.trim(
                F.col("email_-_primary_work")
            )
        ).alias("email_sp")
    )
    .dropDuplicates(["curp_join"])
)

df_historic_std = (
    df_historic
    .withColumn(
        "curp_join",
        F.lower(F.trim(F.col("CURP")))
    )
    .join(
        F.broadcast(df_email_lookup),
        on="curp_join",
        how="left"
    )
    .withColumn(
        "Email Id",
        F.col("email_sp")
    )
    .drop(
        "email_sp",
        "curp_join"
    )
    .withColumn(
        "source_priority",
        F.lit(2)
    )
)
# ============================================================
# STEP 2
# MEXICO SOURCE
# ============================================================

df_mexico_std = (
    df_mexico
    .withColumn(
        "source_priority",
        F.lit(1)
    )
)

# ============================================================
# STEP 3
# BUSINESS KEY
# ============================================================

for df_name in ["df_historic_std", "df_mexico_std"]:

    locals()[df_name] = (
        locals()[df_name]
        .withColumn(
            "business_key",
            F.concat_ws(
                "|",
                F.trim(F.col("Número del Empleado")),
                normalize_text("Nombre del Curso"),
                normalize_date("Fecha de inicio")
            )
        )
    )

# ============================================================
# STEP 4
# UNION
# ============================================================

df_union = (
    df_mexico_std
    .unionByName(
        df_historic_std,
        allowMissingColumns=True
    )
)

# ============================================================
# STEP 5
# DEDUPLICATION
# Prefer:
# 1) Email present
# 2) Plataforma Digital present
# 3) Mexico source
# ============================================================

window_key = Window.partitionBy(
    "business_key"
).orderBy(
    F.when(
        F.col("Email Id").isNotNull(),
        0
    ).otherwise(1),

    F.when(
        F.col("Plataforma Digital").isNotNull(),
        0
    ).otherwise(1),

    F.col("source_priority")
)

df_master = (
    df_union
    .withColumn(
        "rn",
        F.row_number().over(window_key)
    )
    .filter(
        F.col("rn") == 1
    )
    .drop(
        "rn",
        "source_priority"
    )
)

# ============================================================
# STEP 6
# EMAIL --> CURP
# ============================================================

df_curp_lookup = (
    df_sp
    .select(
        F.lower(
            F.trim(
                F.col("email_-_primary_work")
            )
        ).alias("email_join"),

        F.col("curp").alias("curp_sp")
    )
    .dropDuplicates(["email_join"])
)

df_master = (
    df_master
    .withColumn(
        "email_join",
        F.lower(
            F.trim(
                F.col("Email Id")
            )
        )
    )
    .join(
        F.broadcast(df_curp_lookup),
        on="email_join",
        how="left"
    )
    .withColumn(
        "CURP",
        F.coalesce(
            F.col("CURP"),
            F.col("curp_sp")
        )
    )
    .drop(
        "curp_sp",
        "email_join"
    )
)

# ============================================================
# STEP 7
# PDF PREP
# ============================================================

df_pdf = (
    df_pdf
    .withColumn(
        "Numero_de_Empleado",
        F.split(
            F.col("file_name"),
            "_"
        ).getItem(0)
    )
    .withColumn(
        "split_text",
        F.split(
            F.col("extracted_text"),
            "\n"
        )
    )
    .filter(
        F.size("split_text") > 33
    )
    .withColumn(
        "Nombre_del_Curso_PDF",
        F.trim(
            F.col("split_text")[32]
        )
    )
    .withColumn(
        "Fecha",
        F.regexp_extract(
            F.col("split_text")[33],
            r"(\d{4}/\d{2}/\d{2})",
            1
        )
    )
)

# ============================================================
# STEP 8
# PDF KEYS
# ============================================================

df_pdf_join = (
    df_pdf
    .withColumn(
        "emp_norm",
        F.trim(
            F.col("Numero_de_Empleado")
        )
    )
    .withColumn(
        "course_norm",
        normalize_text(
            "Nombre_del_Curso_PDF"
        )
    )
    .withColumn(
        "start_norm",
        F.col("Fecha")
    )
)

pdf_window = Window.partitionBy(
    "emp_norm",
    "course_norm",
    "start_norm"
).orderBy(
    F.col("file_url")
)

df_pdf_join = (
    df_pdf_join
    .withColumn(
        "rn",
        F.row_number().over(pdf_window)
    )
    .filter(
        F.col("rn") == 1
    )
    .drop("rn")
)


# COMMAND ----------

# DBTITLE 1,Find PDFs not in master table
# ============================================================
# FIND PDF FILES NOT IN THE MASTER TABLE
# Left anti-join: PDF rows with no matching master record
# Join keys: employee number + course name + start date
# ============================================================

df_master_keys = (
    df_master
    .withColumn("emp_norm", F.trim(F.col("Número del Empleado")))
    .withColumn("course_norm", normalize_text("Nombre del Curso"))
    .withColumn("start_norm", normalize_date("Fecha de inicio"))
    .select("emp_norm", "course_norm", "start_norm")
    .dropDuplicates(["emp_norm", "course_norm", "start_norm"])
)

df_pdf_unmatched = (
    df_pdf_join
    .join(
        df_master_keys,
        on=["emp_norm", "course_norm", "start_norm"],
        how="left_anti"
    )
)

print(f"Total PDF files: {df_pdf_join.count():,}")
print(f"Unmatched PDF files (not in master): {df_pdf_unmatched.count():,}")
display(df_pdf_unmatched.select("emp_norm", "course_norm", "start_norm", "file_url", "file_name"))

# COMMAND ----------

# DBTITLE 1,Format unmatched PDFs to master schema
# ============================================================
# TRANSFORM UNMATCHED PDFs TO MATCH MASTER SCHEMA
# Extract all available fields from PDF text using regex
# so unmatched records can be unioned with df_master
# ============================================================

def regex_extract_null(text_col, pattern, group=1):
    """regexp_extract that returns NULL instead of empty string on no match."""
    result = F.regexp_extract(text_col, pattern, group)
    return F.when(result == "", F.lit(None).cast("string")).otherwise(result)


df_pdf_master_format = (
    df_pdf_unmatched

    # --- Identity ---
    .withColumn("Email Id", F.lit(None).cast("string"))
    .withColumn("Número del Empleado", F.trim(F.col("Numero_de_Empleado")))
    .withColumn(
        "Nombre Completo del Empleado",
        F.trim(regex_extract_null(F.col("extracted_text"), r"Nombre y Firma\d+([A-ZÁÉÍÓÚÑ][^\n]+)", 1))
    )
    .withColumn(
        "CURP",
        regex_extract_null(F.col("extracted_text"), r"\b([A-Z]{4}\d{6}[A-Z]{6}\d{2})\b", 1)
    )

    # --- Job & company ---
    .withColumn(
        "Nombre del Puesto",
        F.trim(regex_extract_null(F.col("extracted_text"), r"[A-Z]{4}\d{6}[A-Z]{6}\d{2}\s+\d+\n([^\n]+)", 1))
    )
    .withColumn(
        "Razon Social",
        regex_extract_null(F.col("extracted_text"), r"\n(TAKEDA[^\n]+)", 1)
    )

    # --- Course details ---
    .withColumn("Nombre del Curso", F.trim(F.col("Nombre_del_Curso_PDF")))
    .withColumn(
        "Duración",
        regex_extract_null(F.col("extracted_text"), r"(\d+)Del\s+\d{4}/\d{2}/\d{2}", 1)
    )
    .withColumn("Fecha de inicio", F.col("Fecha"))
    .withColumn(
        "Fecha de Termino",
        regex_extract_null(F.col("extracted_text"), r"al\s+(\d{4}/\d{2}/\d{2})", 1)
    )
    .withColumn(
        "Área temática del curso",
        regex_extract_null(F.col("extracted_text"), r"\n(\d{3,5})\n", 1)
    )

    # --- Platform & instructor ---
    .withColumn("Plataforma de Capacitación", F.col("Razon Social"))
    .withColumn(
        "Nombre del Instructor",
        F.when(
            (F.size("split_text") > 36) & (~F.col("split_text")[36].contains("TAKEDA")),
            F.trim(F.col("split_text")[36])
        ).when(
            (F.size("split_text") > 37) & (~F.trim(F.col("split_text")[37]).rlike(r"^\s*$")),
            F.trim(F.col("split_text")[37])
        ).otherwise(F.lit(None))
    )
    .withColumn(
        "Plataforma Digital",
        regex_extract_null(F.col("extracted_text"), r"\n(TIS-[^\n]+)", 1)
    )

    # --- Business key (same formula as master) ---
    .withColumn(
        "business_key",
        F.concat_ws(
            "|",
            F.trim(F.col("Número del Empleado")),
            normalize_text("Nombre del Curso"),
            normalize_date("Fecha de inicio")
        )
    )

    # --- Select only master columns + file_url ---
    .select(
        "Email Id",
        "Número del Empleado",
        "Nombre Completo del Empleado",
        "Nombre del Puesto",
        "Razon Social",
        "Nombre del Curso",
        "Duración",
        "Fecha de inicio",
        "Fecha de Termino",
        "Área temática del curso",
        "Plataforma de Capacitación",
        "Nombre del Instructor",
        "Plataforma Digital",
        "business_key",
        "CURP",
        "file_url"
    )
)

print(f"Unmatched PDFs formatted to master schema: {df_pdf_master_format.count():,}")
display(df_pdf_master_format.limit(5))

# COMMAND ----------

# DBTITLE 1,Combine master with unmatched PDFs
# ============================================================
# COMBINE MASTER WITH UNMATCHED PDFs
# 1. Enrich df_master with file_url (for matched records)
# 2. Union with formatted unmatched PDFs
# ============================================================

# Add file_url to df_master via left join on normalized keys
df_master_enriched = (
    df_master
    .withColumn("emp_norm", F.trim(F.col("Número del Empleado")))
    .withColumn("course_norm", normalize_text("Nombre del Curso"))
    .withColumn("start_norm", normalize_date("Fecha de inicio"))
    .join(
        F.broadcast(df_pdf_join.select("emp_norm", "course_norm", "start_norm", "file_url")),
        on=["emp_norm", "course_norm", "start_norm"],
        how="left"
    )
    .drop("emp_norm", "course_norm", "start_norm")
)

# Union master with unmatched PDFs
df_final = (
    df_master_enriched
    .unionByName(
        df_pdf_master_format,
        allowMissingColumns=True
    )
)

print(f"Master rows: {df_master_enriched.count():,}")
print(f"Unmatched PDF rows: {df_pdf_master_format.count():,}")
print(f"Final dataset rows: {df_final.count():,}")
print(f"Rows with file_url: {df_final.filter(F.col('file_url').isNotNull()).count():,}")

# COMMAND ----------

# DBTITLE 1,Display final dataset sample
display(df_final.limit(10))


# COMMAND ----------

# DBTITLE 1,Write final dataset to output
(df_final.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(output_path))

print(f"Written {df_final.count():,} rows to {output_path}")


# COMMAND ----------

# %sql
# CREATE OR REPLACE VIEW corp_us_mart.vw_mrt_corp_dd_learning_consolidated_data_glbl_report_dc3_mexico_historical_complete AS SELECT * FROM delta.`s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report_dc3_mexico_historical_complete`;

# select * from corp_us_mart.vw_mrt_corp_dd_learning_consolidated_data_glbl_report_dc3_mexico_historical_complete

# COMMAND ----------

