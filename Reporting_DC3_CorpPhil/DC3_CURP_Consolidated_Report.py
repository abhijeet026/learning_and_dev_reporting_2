# Databricks notebook source
# DBTITLE 1,Header
# MAGIC %md
# MAGIC ## DC3 CURP Consolidated Report
# MAGIC Reads the DC3 CURP employee roster from the SharePoint-sourced delta table and
# MAGIC enriches it with training records from the Mexico consolidated delta table.
# MAGIC Join key: `Email_Id` (consolidated) ↔ `Email_-_Primary_Work` (SharePoint).

# COMMAND ----------

# DBTITLE 1,Imports
from pyspark.sql.functions import col, lower
from pyspark.sql.functions import split, to_date, trim, levenshtein, length, greatest, row_number, regexp_extract, size
from pyspark.sql.window import Window
from datetime import datetime
import pandas as pd


# COMMAND ----------

# DBTITLE 1,DC3 CURP File Transfer Wrapper
# S3 delta paths
sp_path = "s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CVENT_SP/mrt_corp_dd_learning_dc3curp_sharepoint_report/"
mx_path = "s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report_dc3_mexico"
mx_path_complete = mx_path + "_complete"
mx_path_report = mx_path + "_report"

# Read DC3 CURP SharePoint employee data (WD_, CURP, email, hire date, manager)
print("Reading DC3 CURP SharePoint delta table from S3...")
df_sp = spark.read.format("delta").load(sp_path)
df_sp = df_sp.drop("Unnamed:_0", "source_file_name").dropDuplicates()
print(f"DC3 CURP SP row count: {df_sp.count()}")
print("Schema:")
df_sp.printSchema()

# Read DC3 Mexico consolidated training records (courses, durations, dates, platform)
print("\nReading DC3 Mexico consolidated delta table from S3...")
df_mx = spark.read.format("delta").load(mx_path)
print(f"DC3 Mexico Consolidated row count: {df_mx.count()}")
print("Schema:")
df_mx.printSchema()

# Prepare SP enrichment columns
# Rename join key to avoid ambiguity after join
df_sp_enrichment = (
    df_sp
    .drop("Unnamed:_0")
    .withColumnRenamed("Email_-_Primary_Work", "Email_Id_SP")
    .select("Email_Id_SP", "WD_", "CURP", "Original_Hire_Date", "Manager", "Manager_Email")
    .withColumn("Email_Id_SP", lower(col("Email_Id_SP")))  # normalize to lowercase
)

course_names = [
    "myTakeda Essentials: practical session for efficient SharePoint use",
    "Agent Essentials",
    "SAFe AI RTE-Release Train Engineer",
    "Behind the scenes of real change-Leadership Alignment  & Stakeholder Engagement",
    "Comunicación clara y efectiva por correo electrónico",
    "Agile Introduction for Product Owners & Tech Leads",
    "Behind the scenes of real change-Communications and Engagement",
    "Behind the scenes of real change-Learning & Training",
    "Improving AI prompting","NextChange: Leading with Impact : direct and indirect work style",
"NextChange: Leading with Impact : task vs relationship work style"]

# Filter course names only for Source_System containing 'CVENT'
mask_cvent = (
    lower(col("Plataforma Digital")).contains("cvent") &
    col("Nombre del Curso").isin(course_names)
)
mask_non_cvent = ~lower(col("Plataforma Digital")).contains("cvent")
df_mx_filtered = df_mx.filter(mask_cvent | mask_non_cvent)

# Left join on lowercased emails to avoid case-sensitivity mismatches
df_merged = (
    df_mx_filtered
    .withColumn("Email_Id_lower", lower(col("Email Id")))
    .join(df_sp_enrichment, col("Email_Id_lower") == col("Email_Id_SP"), how="inner")
    .drop("Email_Id_SP", "Email_Id_lower")
)

df_merged = df_merged.dropDuplicates()
# Select and order final columns with display-friendly names
df_merged_mx = df_merged.select(
    col("Número del Empleado"),
    col("Nombre Completo del Empleado"),
    col("CURP"),
    col("Nombre del Puesto"),
    col("Razon Social"),
    col("Nombre del Curso"),
    col("Duración"),
    col("Fecha de inicio").alias("Fecha de Inicio"),
    col("Fecha de Termino"),
    col("Área temática del curso"),
    col("Plataforma de Capacitación"),
    col("Nombre del Instructor")

)

print(f"\nMerged DC3 result row count: {df_merged_mx.count()}")
# display(df_merged_mx)

# Save final result to the same S3 delta path (overwrite mode)
df_merged_mx.write.format("delta").mode("overwrite").option("overwriteSchema", "true").option("delta.columnMapping.mode", "name").option("delta.minReaderVersion", "2").option("delta.minWriterVersion", "5").save(mx_path_report)

# Save to new path ending with complete and containing Email Id
df_merged_with_email = df_merged.select(
    col("Número del Empleado"),
    col("Nombre Completo del Empleado"),
    col("CURP"),
    col("Nombre del Puesto"),
    col("Razon Social"),
    col("Nombre del Curso"),
    col("Duración"),
    col("Fecha de inicio").alias("Fecha de Inicio"),
    col("Fecha de Termino"),
    col("Área temática del curso"),
    col("Plataforma de Capacitación"),
    col("Nombre del Instructor"),
    col("Email Id")
)

# COMMAND ----------

# DBTITLE 1,Read Unified DC3 Historic Report
df_historic_unified = spark.read.format("delta").load("s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/DC3_Historic_Reports/mrt_corp_dd_learning_dc3_historic_report_unified/")

# COMMAND ----------

# DBTITLE 1,Enrich Historical Report with SharePoint Employee Data
# Enrich the historical DC3 report with SharePoint employee data (df_sp_enrichment)
# Same enrichment process as df_mx, but joined on CURP since Email Id is not available in the historic table
df_historic_merged = (
    df_historic_unified
    .withColumn("CURP_norm", trim(lower(col("CURP"))))
    .join(
        df_sp_enrichment
            .withColumn("CURP_norm", trim(lower(col("CURP"))))
            .drop("CURP"),
        on="CURP_norm",
        how="left"
    )
    .drop("CURP_norm")
)

print(f"Historic enriched row count: {df_historic_merged.count()}")
display(df_historic_merged)

# COMMAND ----------

df_pdf = spark.read.format("delta").load("s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/pdf_tracking/")
df_pdf.display()

# COMMAND ----------

# DBTITLE 1,PDF Extracted Data - DC3 Certificates
# Set fiscal year start and end
current_date = datetime.today()
fiscal_year_start = datetime(current_date.year if current_date.month >= 4 else current_date.year - 1, 4, 1)
last_month = current_date.month - 1 if current_date.month > 1 else 12
last_month_year = current_date.year if current_date.month > 1 else current_date.year - 1
last_day_of_last_month = pd.Timestamp(last_month_year, last_month, 1) + pd.offsets.MonthEnd(0)
fiscal_year_end = datetime(last_day_of_last_month.year, last_day_of_last_month.month, last_day_of_last_month.day)
fiscal_year_start_str = fiscal_year_start.strftime('%Y/%m/%d')
fiscal_year_end_str = fiscal_year_end.strftime('%Y/%m/%d')
print(fiscal_year_start_str)
print(fiscal_year_end_str)

# Read PDF extracted delta table
df_pdf = spark.read.format("delta").load("s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/pdf_tracking/")
# Parse employee number and date from file name, extract course name from text
df_pdf = (
    df_pdf
    .withColumn("Numero_de_Empleado", split(col("file_name"), "_").getItem(0))
    # .withColumn("Fecha", to_date(split(col("file_name"), "_").getItem(1), "yyyyMMdd"))
    .withColumn("extracted_text_split", split(col("extracted_text"), "\n"))
    .filter(size(col("extracted_text_split")) > 33)
    .withColumn("Nombre_del_Curso_PDF", trim(col("extracted_text_split").getItem(32)))
    .withColumn("Fecha", regexp_extract(col("extracted_text_split").getItem(33), r"(\d{4}/\d{2}/\d{2})", 1))
    # .filter((col("Fecha") >= fiscal_year_start_str) & (col("Fecha") <= fiscal_year_end_str))
)
display(df_pdf)
# Get distinct course names from both sources (deduplicated)
pdf_courses = (
    df_pdf
    .select(trim(lower(col("Nombre_del_Curso_PDF"))).alias("curso_pdf"))
    .distinct()
    .filter(col("curso_pdf").isNotNull() & (col("curso_pdf") != ""))
)

display(pdf_courses)
mx_courses = (
    df_merged_mx
    .select(trim(lower(col("Nombre del Curso"))).alias("curso_mx"))
    .distinct()
    .filter(col("curso_mx").isNotNull() & (col("curso_mx") != ""))
)

print(f"Distinct PDF courses: {pdf_courses.count()}")
print(f"Distinct MX courses: {mx_courses.count()}")

# Cross join distinct courses and compute Levenshtein distance
df_distance = (
    pdf_courses.crossJoin(mx_courses)
    .withColumn("levenshtein_dist", levenshtein(col("curso_pdf"), col("curso_mx")))
    .withColumn("max_len", greatest(length(col("curso_pdf")), length(col("curso_mx"))))
    .withColumn("similarity_pct", ((col("max_len") - col("levenshtein_dist")) / col("max_len")) * 100)
)

# For each PDF course, find the closest match from MX
w = Window.partitionBy("curso_pdf").orderBy(col("levenshtein_dist").asc())
df_best_match = (
    df_distance
    .withColumn("rank", row_number().over(w))
    .filter(col("rank") == 1)
    .drop("rank")
    .orderBy(col("similarity_pct").desc())
)

print("\nBest matches (PDF course → closest MX course):")
display(df_best_match.select("curso_pdf", "curso_mx", "levenshtein_dist", "similarity_pct"))

# COMMAND ----------

# DBTITLE 1,PDF vs Unified Historic Report Course Comparison
from pyspark.sql.functions import regexp_replace

# Compare PDF course names against the unified DC3 Historic Report using Levenshtein distance
historic_courses = (
    df_historic_merged
    .select(
        regexp_replace(
            trim(lower(col("Nombre del Curso"))), r"\d+", ""
        ).alias("curso_historic_raw")
    )
    .select(
        regexp_replace(col("curso_historic_raw"), r"\s+", " ").alias("curso_historic")
    )
    .distinct()
    .filter(col("curso_historic").isNotNull() & (col("curso_historic") != ""))
)

pdf_courses_clean = (
    pdf_courses
    .select(
        regexp_replace(col("curso_pdf"), r"\d+", "").alias("curso_pdf_raw")
    )
    .select(
        regexp_replace(col("curso_pdf_raw"), r"\s+", " ").alias("curso_pdf")
    )
    .distinct()
    .filter(col("curso_pdf").isNotNull() & (col("curso_pdf") != ""))
)

print(f"Distinct PDF courses: {pdf_courses_clean.count()}")
print(f"Distinct Historic (unified) courses: {historic_courses.count()}")

# Cross join distinct courses and compute Levenshtein distance
df_distance_historic = (
    pdf_courses_clean.crossJoin(historic_courses)
    .withColumn("levenshtein_dist", levenshtein(col("curso_pdf"), col("curso_historic")))
    .withColumn("max_len", greatest(length(col("curso_pdf")), length(col("curso_historic"))))
    .withColumn("similarity_pct", ((col("max_len") - col("levenshtein_dist")) / col("max_len")) * 100)
)

# For each PDF course, find the closest match from the unified historic report
w_historic = Window.partitionBy("curso_pdf").orderBy(col("levenshtein_dist").asc())
df_best_match_historic = (
    df_distance_historic
    .withColumn("rank", row_number().over(w_historic))
    .filter(col("rank") == 1)
    .drop("rank")
    .orderBy(col("similarity_pct").desc())
)

print("\nBest matches (PDF course → closest Historic Unified course):")
display(df_best_match_historic.select("curso_pdf", "curso_historic", "levenshtein_dist", "similarity_pct"))

# Summary: unique courses and 100% matches
total_unique_pdf_courses_historic = df_best_match_historic.count()
matches_100_historic = df_best_match_historic.filter(col("similarity_pct") == 100).count()
non_matches_historic = total_unique_pdf_courses_historic - matches_100_historic

print(f"\nTotal unique PDF courses: {total_unique_pdf_courses_historic}")
print(f"Courses with 100% match: {matches_100_historic}")
print(f"Courses without exact match: {non_matches_historic}")
print(f"Match rate: {(matches_100_historic / total_unique_pdf_courses_historic) * 100:.1f}%")

# COMMAND ----------

# DBTITLE 1,Course Match Summary
# Summary: unique courses and 100% matches
total_unique_pdf_courses = df_best_match.count()
matches_100 = df_best_match.filter(col("similarity_pct") == 100).count()
non_matches = total_unique_pdf_courses - matches_100

print(f"Total unique PDF courses: {total_unique_pdf_courses}")
print(f"Courses with 100% match: {matches_100}")
print(f"Courses without exact match: {non_matches}")
print(f"\nMatch rate: {(matches_100 / total_unique_pdf_courses) * 100:.1f}%")

# COMMAND ----------

# DBTITLE 1,Merge Consolidated Data with PDF file_url
# Merge df_merged_with_email with df_pdf on normalized course name and employee number
# Only bring file_url from df_pdf

df_pdf_for_join = (
    df_pdf
    .withColumn("curso_norm", trim(lower(col("Nombre_del_Curso_PDF"))))
    .withColumn("emp_norm", trim(col("Numero_de_Empleado")))
    .select("curso_norm", "emp_norm", "s3_download_url")
)

df_final = (
    df_merged_with_email
    .withColumn("curso_norm", trim(lower(col("Nombre del Curso"))))
    .withColumn("emp_norm", trim(col("Número del Empleado")))
    .join(df_pdf_for_join, on=["curso_norm", "emp_norm"], how="left")
    .drop("curso_norm", "emp_norm")
)

print(f"Final merged row count: {df_final.count()}")
print(f"Rows with file_url: {df_final.filter(col('s3_download_url').isNotNull()).count()}")
# display(df_final)
df_final.write.format("delta").mode("overwrite").option("overwriteSchema", "true").option("delta.columnMapping.mode", "name").option("delta.minReaderVersion", "2").option("delta.minWriterVersion", "5").save(mx_path_complete)

# COMMAND ----------

# DBTITLE 1,Merge Historical Report with PDF file_url
# Merge df_merged_with_email with df_pdf on normalized course name and employee number
# Only bring file_url from df_pdf

df_pdf_for_join = (
    df_pdf
    .withColumn("curso_norm", trim(lower(col("Nombre_del_Curso_PDF"))))
    .withColumn("emp_norm", trim(col("Numero_de_Empleado")))
    .select("curso_norm", "emp_norm", "s3_download_url",)
)

mx_path_historical_complete = "s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report_dc3_mexico_historical_complete"

# Specify columns to keep in historical dataframe
historical_columns = [
    "Número del Empleado",
    "Nombre Completo del Empleado",
    "CURP",
    "Nombre del Puesto",
    "Razon Social",
    "Nombre del Curso",
    "Duración",
    "Fecha de inicio",
    "Fecha de Termino",
    "Área temática del curso",
    "Plataforma de Capacitación",
    "Nombre del Instructor",
    "Email Id"
]

df_final_historic = (
    df_historic_merged
    .withColumn("curso_norm", trim(lower(col("Nombre del Curso"))))
    .withColumn("emp_norm", trim(col("Número del Empleado")))
    .withColumnRenamed("Email_Id_SP", "Email Id")
    .join(df_pdf_for_join, on=["curso_norm", "emp_norm"], how="left")
    .drop("curso_norm", "emp_norm")
    .select(*historical_columns, "s3_download_url")
)

print(f"Final historical merged row count: {df_final_historic.count()}")
print(f"Rows with file_url: {df_final_historic.filter(col('s3_download_url').isNotNull()).count()}")

# Union historical data with current consolidated data (df_merged_mx)
df_combined_historical = df_final_historic.unionByName(df_final, allowMissingColumns=False)
print(f"\nCombined (historical + current) row count: {df_combined_historical.count()}")

# Write combined result to the same path
df_combined_historical.write.format("delta").mode("overwrite").option("overwriteSchema", "true").option("delta.columnMapping.mode", "name").option("delta.minReaderVersion", "2").option("delta.minWriterVersion", "5").save(mx_path_historical_complete)

# COMMAND ----------

# %sql
# CREATE OR REPLACE VIEW corp_us_mart.vw_mrt_corp_dd_learning_consolidated_data_glbl_report_dc3_mexico_historical_complete
# AS
# SELECT *
# FROM delta.`s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report_dc3_mexico_historical_complete`;

# COMMAND ----------

