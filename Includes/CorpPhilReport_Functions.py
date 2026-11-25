# Databricks notebook source
# DBTITLE 1,CorpPhilReport Functions
# MAGIC %md
# MAGIC # CorpPhilReport Functions
# MAGIC
# MAGIC Reusable function library extracted from CorpPhilAuto. Contains all data processing, translation, flag updates, report generation, and view creation logic for the Corporate Philanthropy Learning Report pipeline.

# COMMAND ----------

# DBTITLE 1,Install translation dependencies
# MAGIC %pip install deep-translator langdetect --quiet
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Imports
import pandas as pd
import numpy as np
import re
import time
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql.functions import when, col
from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,update_cvent_digital_flags
def update_cvent_digital_flags():
    """Update Data_And_Digital_Flag in the Cvent Digital Academy staging table.

    Sets flag to 0 where it equals 'false', then sets flag to 1 for specific
    known digital academy event codes.
    """
    spark.sql("""
        UPDATE corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
        SET Data_And_Digital_Flag = 0
        WHERE Data_And_Digital_Flag = "false"
    """)

    spark.sql("""
        UPDATE corp_us_mart.Txn_Mrt_Corp_DD_Learning_Cvent_DigitalAcademy_stg_Glbl
        SET Data_And_Digital_Flag = 1
        WHERE Events_Code IN (
          "ZXNL53SD5JD",
          "Y3NXJDSVBBQ",
          "WWNYYRYTJL5",
          "WHNMM3N89ZV",
          "SBNW5N22XVB",
          "RHNHSBNJB8H",
          "R9NBY3M74LH",
          "MDNJZXB5T22",
          "J4NJTNN5CZN",
          "H8NMRZ2TQF4",
          "GBNBK4K2GQ4",
          "FBNPV2NTBY7",
          "C3NHHGSKDHS",
          "4TNNYK7763C",
          "4MN89VLS2GK",
          "35N398FHQB5",
          "2KNHC6QSB9N",
          "CBNPC9PF9XT",
          "H2N2PLRVQQF",
          "GHN7PLGGZFV"
        )
    """)
    print("Cvent digital flags updated.")

# COMMAND ----------

# DBTITLE 1,translate_course_names
def translate_course_names():
    """Translate non-English LinkedIn Learning course names to English.

    Checks for NULL Course_Name_English values, translates non-ASCII names
    using GoogleTranslator (free, 20 parallel threads), caches results to S3,
    and MERGEs back into the source table. Skips if no NULLs found.
    """
    from deep_translator import GoogleTranslator

    cache_path = "s3://tpc-aws-ted-prd-edpp-lake-corp-us-east-1/corp_us_lake/DDTLearningAnalyticsHub/course_name_translation_cache"

    null_count = spark.sql("""
        SELECT COUNT(*) AS cnt
         FROM corp_us_mart.Txn_Mrt_Corp_DD_Learning_LinkedInLearning_ActivityReports_Glbl
        WHERE Course_Name_English IS NULL AND Course_Name != "" AND Course_Name is not null
    """).collect()[0]['cnt']

    if null_count == 0:
        print("No NULL Course_Name_English values found — skipping translation.")
        return

    print(f"Found {null_count} rows with NULL Course_Name_English — starting translation...")

    courses_df = spark.sql("""
        SELECT DISTINCT Course_Name
        FROM corp_us_mart.Txn_Mrt_Corp_DD_Learning_LinkedInLearning_ActivityReports_Glbl
        WHERE Course_Name_English IS NULL
          AND Course_Name IS NOT NULL AND TRIM(Course_Name) != ''
    """).toPandas()
    print(f"Distinct course names to process: {len(courses_df)}")

    courses_df['needs_translation'] = courses_df['Course_Name'].apply(
        lambda t: bool(re.search(r'[^\x00-\x7F]', t)))

    ascii_df     = courses_df[~courses_df['needs_translation']].copy()
    non_ascii_df = courses_df[ courses_df['needs_translation']].copy()
    print(f"ASCII-only (English): {len(ascii_df)}  → copy as-is")
    print(f"Non-ASCII (translate): {len(non_ascii_df)}  → Google Translate (free)")

    ascii_df['Course_Name_English_New'] = ascii_df['Course_Name']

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
    print("Course_Name_English updated successfully!")

# COMMAND ----------

# DBTITLE 1,update_linkedin_digital_flag
def update_linkedin_digital_flag():
    """Set Data_And_Digital_Flag = True for LinkedIn Learning courses
    whose names match 'excel', 'agentic', or 'ai' patterns.
    """
    from pyspark.sql import functions as F

    table_name = "corp_us_mart.Txn_Mrt_Corp_DD_Learning_LinkedInLearning_ActivityReports_Glbl"

    delta_table = DeltaTable.forName(spark, table_name)

    delta_table.update(
        condition=F.lower(F.col("Course_Name")).rlike(r"excel|agentic|\bai\b"),
        set={
            "Data_And_Digital_Flag": F.lit(True)
        }
    )
    print("LinkedIn digital flag updated.")

# COMMAND ----------

# DBTITLE 1,prepare_main_report
def prepare_main_report(input_df):
    """Format a pandas DataFrame for the main CorpPhil reports.

    - Formats Start_Date and End_Date as YYYY-MM-DD strings
    - Strips non-ASCII characters from Session_Name
    - Removes duplicate rows
    - Selects the final column order
    """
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

    output_df = input_df.copy()

    output_df['Start_Date'] = (
        pd.to_datetime(output_df['Start_Date'], errors='coerce')
        .dt.strftime('%Y-%m-%d')
    )

    output_df['End_Date'] = (
        pd.to_datetime(output_df['End_Date'], errors='coerce')
        .dt.strftime('%Y-%m-%d')
    )

    output_df['Session_Name'] = (
        output_df['Session_Name']
        .str.replace(r'[^\x00-\x7F]', '', regex=True)
    )

    output_df = output_df.drop_duplicates()
    output_df = output_df[column_order]

    return output_df

# COMMAND ----------

# DBTITLE 1,apply_digital_flag
def apply_digital_flag(spark_dataframe):
    """Convert Data_And_Digital_Flag from boolean to 1/0 and set flag=1
    for known digital learning source systems.
    """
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

# COMMAND ----------

# DBTITLE 1,hours_to_hm
def hours_to_hm(h):
    """Convert decimal hours to 'Xh Ym' format string."""
    total_min = int(round(h * 60))
    return f"{total_min // 60}h {total_min % 60}m"

# COMMAND ----------

# DBTITLE 1,generate_corp_phil_report
def generate_corp_phil_report():
    """Generate the three CorpPhil reports and save to S3.

    1. Calculate fiscal year dates (FY starts April 1, end = last day of previous month)
    2. Read source data from corp_us_mart.txn_mrt_corp_dd_learning_consolidated_data_vw_glbl
    3. Convert to pandas, apply common transformations
    4. Remove unwanted CVENT events
    5. Create FY dataset and all-history dataset
    6. Build DC3 Mexico dataset from FY data
    7. Prepare and save all three reports as Delta to S3
    """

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
    # 2. READ SOURCE ONCE (NO DATE FILTER)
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

    base_df['Start_Date'] = pd.to_datetime(base_df['Start_Date'], errors='coerce')
    base_df['End_Date'] = pd.to_datetime(base_df['End_Date'], errors='coerce')
    base_df['Percentage_Complete'] = base_df['Percentage_Complete'].astype(int)

    # ============================================================
    # 4. COMMON TRANSFORMATIONS
    # ============================================================

    base_df['Registration_Type'] = np.where(
        base_df['TET'] == "Data, Digital & Technology",
        "DD&T",
        "Non-DD&T"
    )

    # Employee active at training End Date
    base_df['term_dt'] = pd.to_datetime(base_df['term_dt'], errors='coerce')
    base_df['End_Month'] = base_df['End_Date'].dt.to_period('M').dt.to_timestamp('M')

    base_df['Active_At_End_Date'] = np.where(
        base_df['term_dt'].isna() | (base_df['term_dt'] > base_df['End_Month']),
        1,
        0
    )

    base_df = base_df.drop(columns=['End_Month'])

    # Initial Data & Digital source logic
    base_df['Data_And_Digital_Flag'] = np.where(
        base_df['Source_System'].isin(['Quickhelp', 'Pluralsight']),
        True,
        base_df['Data_And_Digital_Flag']
    )

    # ============================================================
    # 5. REMOVE UNWANTED CVENT EVENTS
    # ============================================================

    mask = ~(
        base_df['Source_System'].str.contains('CVENT', case=False, na=False)
        & (
            base_df['Session_Name'].str.contains('Lunch', case=False, na=False)
            | base_df['Session_Name'].str.match(r'^\d', na=False)
            | base_df['Session_Name'].str.match('Welcome', case=False, na=False)
            | base_df['Session_Name'].str.contains('dinner', case=False, na=False)
            | base_df['Session_Name'].str.contains('CRA', case=False, na=False)
            | base_df['Session_Name'].str.contains('Investigator', case=False, na=False)
        )
    )

    base_df = base_df[mask].copy()

    # ============================================================
    # 6. EMPLOYEE ID
    # ============================================================

    base_df['Employee_ID'] = (
        pd.to_numeric(base_df['Employee_ID'], errors='coerce')
        .astype('Int64')
        .astype(str)
    )

    # ============================================================
    # 7. CREATE THE TWO MAIN DATASETS
    # ============================================================

    # All historical data — no date filter
    df_all = base_df.copy()

    # Current fiscal year
    fy_mask = (
        base_df['Start_Date'].between(fiscal_year_start, fiscal_year_end)
        & base_df['End_Date'].between(fiscal_year_start, fiscal_year_end)
    )
    df = base_df[fy_mask].copy()

    # ============================================================
    # 8. DC3 DATASET (branches from FY data)
    # ============================================================

    worker_df = (
        spark.table("corp_us_hub.ref_worker_data_edb_glbl")
        .select("worker", "empl_id")
    )

    worker_pd = worker_df.toPandas()
    worker_pd['empl_id'] = (
        pd.to_numeric(worker_pd['empl_id'], errors='coerce')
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
    dc3_df = dc3_df[dc3_df['Country_Region'] == 'Ciudad de Mexico'].copy()

    # ============================================================
    # 9. PREPARE FY AND HISTORICAL REPORTS
    # ============================================================

    df = prepare_main_report(df)
    df_all = prepare_main_report(df_all)

    # ============================================================
    # 10. CONVERT BOTH MAIN REPORTS TO SPARK
    # ============================================================

    spark_df = spark.createDataFrame(df)
    spark_df_all = spark.createDataFrame(df_all)

    # ============================================================
    # 11. APPLY DIGITAL FLAG
    # ============================================================

    spark_df = apply_digital_flag(spark_df)
    spark_df_all = apply_digital_flag(spark_df_all)

    # ============================================================
    # 12. SAVE FY REPORT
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
    # 13. SAVE ALL-HISTORY REPORT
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
    # 14. DC3 TRANSFORMATIONS
    # ============================================================

    # Employee only
    dc3_df = dc3_df[dc3_df['wrker_typ'] == 'Employee'].copy()

    # TET must contain both Data and Digital
    dc3_df = dc3_df[
        dc3_df['TET'].str.contains('Data', case=False, na=False)
        & dc3_df['TET'].str.contains('Digital', case=False, na=False)
    ].copy()

    # Remove null duration
    dc3_df = dc3_df.dropna(subset=['Content_Duration_Hrs']).copy()

    # ============================================================
    # 15. BUILD DC3 OUTPUT
    # ============================================================

    dc3_df['Email Id'] = dc3_df['Email']
    dc3_df['Razon Social'] = "Takeda Innovation Solutions Mexico"
    dc3_df['Nombre Completo del Empleado'] = dc3_df['worker']
    dc3_df['Número del Empleado'] = dc3_df['Employee_ID']
    dc3_df['Nombre del Puesto'] = dc3_df['Nombre_del_Puesto']
    dc3_df['Nombre del Curso'] = dc3_df['Session_Name']
    dc3_df['Duración'] = dc3_df['Content_Duration_Hrs'].apply(hours_to_hm)
    dc3_df['Fecha de inicio'] = (
        pd.to_datetime(dc3_df['Start_Date'], errors='coerce')
        .dt.strftime('%d/%m/%Y')
    )
    dc3_df['Fecha de Termino'] = (
        pd.to_datetime(dc3_df['End_Date'], errors='coerce')
        .dt.strftime('%d/%m/%Y')
    )
    dc3_df['Área temática del curso'] = '8000 Uso de tecnologías de la información y comunicación'
    dc3_df['Plataforma de Capacitación'] = np.where(
        dc3_df['Source_System'].str.contains('CVENT', case=False, na=False),
        'Instructor/Led Course',
        dc3_df['Source_System']
    )
    dc3_df['Plataforma Digital'] = dc3_df['Source_System']
    dc3_df['Nombre del Instructor'] = 'Elizabeth García'

    # ============================================================
    # 16. FINAL DC3 COLUMNS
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

    dc3_df = dc3_df[final_columns_dc3]

    # ============================================================
    # 17. SAVE DC3 MEXICO REPORT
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

    print("CorpPhil reports saved: FY, all-history, DC3 Mexico")

# COMMAND ----------

# DBTITLE 1,create_report_view
def create_report_view():
    """Create or replace the formatted report view in corp_us_mart.

    Builds a view over the all-history Delta data that deduplicates by
    Session_Name/Email/End_Date/Source_System, calculates Fiscal_Year,
    Fiscal_Month, Start_Year, Month_Number, and filters for Fiscal_Year > 2023.
    """
    spark.sql("""
        CREATE OR REPLACE VIEW corp_us_mart.vw_mrt_corp_dd_learning_consolidated_data_glbl_report_formated
        AS

        WITH base AS (
            SELECT
                *,
                CAST(Start_Date AS DATE) AS Start_Date_Cast,
                CAST(End_Date AS DATE) AS End_Date_Cast
            FROM delta.`s3://tpc-aws-ted-prd-edpp-mart-corp-us-east-1/corp_us_mart/DDTLearningAnalyticsHub/CorpPhilReport/mrt_corp_dd_learning_consolidated_data_glbl_report_all_history`
        ),

        deduplicated AS (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY
                        Session_Name,
                        Email,
                        End_Date_Cast,
                        Source_System
                    ORDER BY
                        Start_Date_Cast DESC NULLS LAST
                ) AS rn
            FROM base
        ),

        with_fiscal_year AS (
            SELECT
                *,
                CASE
                    WHEN MONTH(Start_Date_Cast) >= 4
                        THEN YEAR(Start_Date_Cast)
                    ELSE YEAR(Start_Date_Cast) - 1
                END AS Fiscal_Year_Number
            FROM deduplicated
            WHERE rn = 1
        ),

        final AS (
            SELECT
                *,
                CONCAT('FY', CAST(Fiscal_Year_Number AS STRING)) AS Fiscal_Year,
                DATE_FORMAT(Start_Date_Cast, 'MMM') AS Fiscal_Month,
                YEAR(Start_Date_Cast) AS Start_Year,
                MONTH(Start_Date_Cast) AS Month_Number
            FROM with_fiscal_year
            WHERE Fiscal_Year_Number > 2023
        )

        SELECT
            * EXCEPT (
                rn,
                Fiscal_Year_Number,
                Start_Date,
                End_Date,
                Start_Date_Cast,
                End_Date_Cast
            ),
            Start_Date_Cast AS Start_Date,
            End_Date_Cast AS End_Date
        FROM final
    """)
    print("Report view created: corp_us_mart.vw_mrt_corp_dd_learning_consolidated_data_glbl_report_formated")

# COMMAND ----------

# DBTITLE 1,run_corp_phil_report (entry point)
def run_corp_phil_report():
    """Main entry point — runs the complete CorpPhil Report pipeline.

    Call this function from the wrapper notebook to execute the full pipeline:
    1. Update Cvent digital flags
    2. Translate LinkedIn course names (if needed)
    3. Update LinkedIn digital flag
    4. Generate CorpPhil reports (FY, all-history, DC3 Mexico)
    5. Create the formatted report view
    """
    update_cvent_digital_flags()
    translate_course_names()
    update_linkedin_digital_flag()
    generate_corp_phil_report()
    create_report_view()
    print("CorpPhil Report pipeline completed successfully.")