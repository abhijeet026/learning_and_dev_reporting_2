# Databricks notebook source
# DBTITLE 1,LinkedIn Learning - automatic historical run replay (API RAW -> RAW -> LAKE)
"""
Purpose
-------
1. Discover every run_id available under the immutable API RAW root.
2. Skip runs already completed successfully (unless ALL_DISCOVERED is requested).
3. Rebuild the processed RAW rows with the same ActivityReports transformation.
4. Insert only exact missing business rows into the registered RAW table.
5. Read the recovered rows back from RAW and insert only missing rows into LAKE.
6. Record one control event per run so a failed batch can be rerun safely.

Expected immutable layout
-------------------------
<api_raw_runs_root>/
  run_id=<run_id>/
    assetType=COURSE/
      *.json
    assetType=LEARNING_PATH/
      *.json

The JSON files can be arrays (raw_json_multiline=true) or JSON Lines
(raw_json_multiline=false).

Important operational setting
-----------------------------
Configure the Databricks Job with max concurrent runs = 1. The exact-row
anti-join makes retries idempotent for a single writer; serial execution also
prevents two overlapping jobs from inserting the same new row simultaneously.
"""

# COMMAND ----------

from datetime import datetime
import json
import re

from pyspark import StorageLevel
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# COMMAND ----------

# DBTITLE 1,Workflow parameters

def _widget_text(name: str, default: str) -> str:
    """Create a text widget only when it does not already exist."""
    try:
        return dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, default)
        return dbutils.widgets.get(name)


API_RAW_RUNS_ROOT = _widget_text(
    "api_raw_runs_root",
    "s3://tpc-aws-ted-prd-edpp-raw-corp-us-east-1/"
    "corp_us_raw/DDTLearningAnalyticsHub/"
    "corp_dd_learning_linkedinlearning_activity_raw_v2",
).rstrip("/")

RAW_TABLE = _widget_text(
    "raw_table",
    "corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports",
)

LAKE_TABLE = _widget_text(
    "lake_table",
    "corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports",
)

CONTROL_TABLE = _widget_text(
    "control_table",
    "corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports_Run_Control",
)

CONTROL_TABLE_LOCATION = _widget_text(
    "control_table_location",
    "s3://tpc-aws-ted-prd-edpp-lake-corp-us-east-1/corp_us_lake/"
    "DDTLearningAnalyticsHub/"
    "corp_dd_learning_linkedinlearning_activityreports_run_control",
).rstrip("/")

# ALL_PENDING: every discovered run whose latest control event is not SUCCESS.
# ALL_DISCOVERED: every discovered run (safe exact-row replay).
# Otherwise provide comma-separated run ids.
RUN_SELECTION = _widget_text("run_selection", "ALL_PENDING").strip()
ALLOWED_ASSET_TYPES = tuple(
    value.strip().upper()
    for value in _widget_text(
        "allowed_asset_types", "COURSE,LEARNING_PATH"
    ).split(",")
    if value.strip()
)
RUN_BATCH_SIZE = int(_widget_text("run_batch_size", "5"))
RAW_JSON_MULTILINE = (
    _widget_text("raw_json_multiline", "true").strip().lower() == "true"
)
DRY_RUN = _widget_text("dry_run", "false").strip().lower() == "true"


def _validate_table_identifier(identifier: str) -> None:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){1,2}", identifier):
        raise ValueError(f"Invalid table identifier: {identifier!r}")


for _table_name in (RAW_TABLE, LAKE_TABLE, CONTROL_TABLE):
    _validate_table_identifier(_table_name)

if RUN_BATCH_SIZE < 1:
    raise ValueError("run_batch_size must be at least 1")

if not ALLOWED_ASSET_TYPES:
    raise ValueError("allowed_asset_types cannot be empty")

print(
    json.dumps(
        {
            "api_raw_runs_root": API_RAW_RUNS_ROOT,
            "raw_table": RAW_TABLE,
            "lake_table": LAKE_TABLE,
            "control_table": CONTROL_TABLE,
            "control_table_location": CONTROL_TABLE_LOCATION,
            "run_selection": RUN_SELECTION,
            "allowed_asset_types": ALLOWED_ASSET_TYPES,
            "run_batch_size": RUN_BATCH_SIZE,
            "raw_json_multiline": RAW_JSON_MULTILINE,
            "dry_run": DRY_RUN,
        },
        indent=2,
    )
)

# COMMAND ----------

# DBTITLE 1,Control table and automatic run discovery

CONTROL_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("pipeline_execution_id", StringType(), False),
        StructField("status", StringType(), False),
        StructField("raw_api_count", LongType(), True),
        StructField("transformed_count", LongType(), True),
        StructField("raw_inserted_count", LongType(), True),
        StructField("lake_inserted_count", LongType(), True),
        StructField("started_at", TimestampType(), False),
        StructField("completed_at", TimestampType(), False),
        StructField("error_message", StringType(), True),
    ]
)


def ensure_control_table() -> None:
    """Ensure a Delta table exists at CONTROL_TABLE_LOCATION.

    The cluster IAM role lacks s3:PutObject on the database's default managed
    location (``corp_us_lake.db/``).  Every Hive DDL path — including
    ``CREATE TABLE … LOCATION`` — still validates that managed path first
    (the ``-__PLACEHOLDER__`` probe), so we bypass the Hive catalog entirely
    and work directly with the Delta directory on S3.

    ``mode("ignore")`` is the Delta/Spark equivalent of IF NOT EXISTS:
    it writes the empty table only when no data already exists at the path,
    so existing control data is never overwritten or deleted.
    """
    (spark.createDataFrame([], CONTROL_SCHEMA)
     .write.format("delta")
     .mode("ignore")
     .save(CONTROL_TABLE_LOCATION))


def discover_run_ids(root: str) -> list[str]:
    """Discover immediate Hive-style run_id directories without hardcoding ids."""
    discovered = []
    for item in dbutils.fs.ls(root):
        name = item.name.rstrip("/")
        if not name.startswith("run_id="):
            continue
        run_id = name.split("=", 1)[1].strip()
        if run_id:
            discovered.append(run_id)

    discovered = sorted(set(discovered))
    if not discovered:
        raise ValueError(f"No run_id directories were found under {root}")

    print(f"Discovered {len(discovered)} run_id(s).")
    return discovered


def latest_successful_run_ids() -> set[str]:
    """Return runs whose latest non-dry-run control event is SUCCESS."""
    control_df = spark.read.format("delta").load(CONTROL_TABLE_LOCATION).filter(F.col("status") != "DRY_RUN")
    if control_df.limit(1).count() == 0:
        return set()

    latest_window = Window.partitionBy("run_id").orderBy(
        F.col("completed_at").desc(),
        F.col("pipeline_execution_id").desc(),
    )
    latest = (
        control_df.withColumn("_rn", F.row_number().over(latest_window))
        .filter(F.col("_rn") == 1)
        .filter(F.col("status") == "SUCCESS")
        .select("run_id")
    )
    return {row["run_id"] for row in latest.collect()}


def select_run_ids(discovered: list[str], selection: str) -> list[str]:
    normalized = selection.strip().upper()

    if normalized == "ALL_PENDING":
        completed = latest_successful_run_ids()
        selected = [run_id for run_id in discovered if run_id not in completed]
    elif normalized == "ALL_DISCOVERED":
        selected = list(discovered)
    else:
        requested = [value.strip() for value in selection.split(",") if value.strip()]
        unknown = sorted(set(requested) - set(discovered))
        if unknown:
            raise ValueError(
                "Requested run_id(s) do not exist under the configured root: "
                + ", ".join(unknown)
            )
        selected = [run_id for run_id in discovered if run_id in set(requested)]

    print(f"Selected {len(selected)} run_id(s): {selected}")
    return selected


def append_control_events(events: list[dict]) -> None:
    if not events:
        return
    (spark.createDataFrame(events, schema=CONTROL_SCHEMA)
     .write.format("delta")
     .mode("append")
     .save(CONTROL_TABLE_LOCATION))

# COMMAND ----------

# DBTITLE 1,Read one immutable API run

def _read_json(path: str) -> DataFrame:
    return (
        spark.read.option("recursiveFileLookup", "true")
        .option("multiLine", str(RAW_JSON_MULTILINE).lower())
        .json(path)
    )


def load_api_raw_run(run_id: str) -> DataFrame:
    """Read all configured asset types for one run and keep its provenance."""
    run_path = f"{API_RAW_RUNS_ROOT}/run_id={run_id}"
    children = dbutils.fs.ls(run_path)
    asset_directories = {
        item.name.rstrip("/").split("=", 1)[1].upper(): item.path.rstrip("/")
        for item in children
        if item.name.rstrip("/").startswith("assetType=")
    }

    dataframes = []

    if asset_directories:
        for asset_type in ALLOWED_ASSET_TYPES:
            asset_path = asset_directories.get(asset_type)
            if not asset_path:
                print(f"[{run_id}] No assetType={asset_type} directory; skipping it.")
                continue
            asset_df = _read_json(asset_path)
            if "assetType" not in asset_df.columns:
                asset_df = asset_df.withColumn("assetType", F.lit(asset_type))
            else:
                asset_df = asset_df.withColumn(
                    "assetType", F.coalesce(F.col("assetType"), F.lit(asset_type))
                )
            dataframes.append(asset_df)
    else:
        # Fallback for run folders that contain files directly.
        generic_df = _read_json(run_path)
        if "assetType" not in generic_df.columns:
            raise ValueError(
                f"run_id={run_id} has no assetType directories and its JSON "
                "does not contain an assetType column"
            )
        generic_df = generic_df.filter(F.upper(F.col("assetType")).isin(ALLOWED_ASSET_TYPES))
        dataframes.append(generic_df)

    if not dataframes:
        raise ValueError(
            f"run_id={run_id} contains none of the configured asset types: "
            f"{ALLOWED_ASSET_TYPES}"
        )

    combined = dataframes[0]
    for current_df in dataframes[1:]:
        combined = combined.unionByName(current_df, allowMissingColumns=True)

    return combined.withColumn("_source_run_id", F.lit(run_id))

# COMMAND ----------

# DBTITLE 1,Production ActivityReports transformation

def convert_epoch_ms_to_pst(column):
    # Preserves the timezone behavior of the existing production notebook.
    return F.from_utc_timestamp((column / 1000).cast("timestamp"), "PST")


def get_activity_data(activities: DataFrame) -> DataFrame:
    return activities.groupBy(
        "profileUrn", "contentUrn", "firstEngagedAt", "assetType"
    ).agg(
        F.max(
            F.when(
                F.col("engagementType") == "PROGRESS_PERCENTAGE",
                F.col("engagementValue"),
            )
        ).alias("progressPercentage"),
        F.sum(
            F.when(
                F.col("engagementType") == "COMPLETIONS",
                F.col("engagementValue"),
            )
        ).alias("numberOfAssessmentsCompleted"),
        F.max(
            F.when(
                (F.col("engagementType") == "COMPLETIONS")
                & F.col("assetType").isin("COURSE", "LEARNING_PATH", "VIDEO"),
                F.col("lastEngagedAt"),
            )
        ).alias("dateCompleted"),
        F.max(
            F.when(
                F.col("engagementType") == "SECONDS_VIEWED",
                F.col("engagementValue"),
            )
        ).alias("secondsViewed"),
        F.max(
            F.when(
                F.col("engagementType") == "PROGRESS_PERCENTAGE",
                F.col("lastEngagedAt"),
            )
        ).alias("lastEngagedAt"),
    )


def format_activity_data(api_df: DataFrame) -> DataFrame:
    """Same business transformation used by the current ActivityReports flow."""
    source_run_ids = api_df.select("_source_run_id").distinct()
    # Drop _source_run_id and the top-level assetType added by
    # load_api_raw_run() (derived from the directory name).  The activities
    # array already carries a per-engagement assetType (COURSE, LEARNING_PATH,
    # VIDEO) which is what the production transformation uses.  Keeping both
    # causes an AMBIGUOUS_REFERENCE when activities is exploded later.
    working_df = api_df.drop("_source_run_id", "assetType")

    content_details = working_df.selectExpr("contentDetails.*", "*").withColumnRenamed(
        "name", "contentName"
    )
    learner_details = content_details.select(
        F.col("learnerDetails.entity.profileUrn").alias("profileUrn"),
        "learnerDetails.*",
        "*",
    )
    learner_groups = learner_details.groupBy("profileUrn").agg(
        F.concat_ws(
            ", ",
            F.array_distinct(F.flatten(F.collect_list(F.col("enterpriseGroups")))),
        ).alias("enterpriseGroup")
    )
    final_data = (
        learner_groups.join(learner_details, on="profileUrn", how="inner")
        .withColumn("contentId", F.regexp_extract(F.col("contentUrn"), r":(\d+)", 1))
        .drop(
            "contentDetails",
            "learnerDetails",
            "enterpriseGroups",
            "entity",
        )
    )

    activities = final_data.withColumn(
        "activity", F.explode_outer("activities")
    ).select("activity.*", "*")
    activity_data = get_activity_data(activities)
    final_data = (
        final_data.join(
            activity_data,
            on=["profileUrn", "contentUrn"],
            how="left",
        )
        .drop("activity", "activities", "locale")
    )

    for column_name in ("lastEngagedAt", "dateCompleted", "firstEngagedAt"):
        final_data = final_data.withColumn(
            column_name,
            F.date_format(
                convert_epoch_ms_to_pst(F.col(column_name)),
                "yyyy-MM-dd'T'HH:mm:ss'Z'",
            ),
        )

    final_data = (
        final_data.withColumn("contentName", F.trim(F.col("contentName")))
        .withColumn(
            "contentName",
            F.when(F.col("contentName").isNull(), F.lit("")).otherwise(
                F.col("contentName")
            ),
        )
        .distinct()
    )

    # One run is processed at a time before batches are unioned, so this is a
    # one-row crossJoin used only to restore the run provenance after the
    # production-compatible transformation.
    if source_run_ids.limit(2).count() != 1:
        raise ValueError("format_activity_data expects exactly one source run_id")
    return final_data.crossJoin(source_run_ids)

# COMMAND ----------

# DBTITLE 1,Schema alignment and exact-row idempotency

# Identity key for deduplication.  The production pipeline is append-only:
# each monthly API load inserts a full snapshot into both RAW and LAKE,
# so aud_load_dts must be part of the identity to preserve each snapshot
# as a distinct record.  Without it the backfill treats Aug-31 RAW rows
# as "already in LAKE" because the business data matches an older load.
IDENTITY_COLUMNS = [
    "profileUrn",
    "contentName",
    "firstEngagedAt",
    "assetType",
    "lastEngagedAt",
    "aud_load_dts",
]


AUDIT_COLUMNS = {
    "aud_batch_load_wid",
    "aud_file_nm",
    "aud_load_dts",
    "aud_row_status_ind",
    "aud_src_sys_id",
    "aud_upd_dts",
}


def add_replay_audit_columns(df: DataFrame) -> DataFrame:
    now = datetime.utcnow()
    return (
        df.withColumn(
            "aud_batch_load_wid",
            F.concat(F.lit("REPLAY-"), F.col("_source_run_id")),
        )
        .withColumn(
            "aud_file_nm",
            F.concat(
                F.lit("LinkedInLearning_activityreports_replay_"),
                F.col("_source_run_id"),
                F.lit(".parquet"),
            ),
        )
        .withColumn("aud_load_dts", F.lit(now))
        .withColumn("aud_row_status_ind", F.lit("0"))
        .withColumn("aud_src_sys_id", F.lit("CORP-DATA-DIGITAL"))
        .withColumn("aud_upd_dts", F.lit(now))
    )


def align_to_table(
    df: DataFrame,
    table_name: str,
    keep_columns: tuple[str, ...] = (),
) -> DataFrame:
    target_schema = spark.table(table_name).schema
    aligned = df

    for field in target_schema.fields:
        if field.name not in aligned.columns:
            aligned = aligned.withColumn(field.name, F.lit(None).cast(field.dataType))
        else:
            aligned = aligned.withColumn(field.name, F.col(field.name).cast(field.dataType))

    keep = [name for name in keep_columns if name in aligned.columns]
    return aligned.select(*keep, *[field.name for field in target_schema.fields])


def business_columns(table_name: str) -> list[str]:
    columns = [field.name for field in spark.table(table_name).schema.fields]
    result = [name for name in columns if name.lower() not in AUDIT_COLUMNS]
    if not result:
        raise ValueError(f"No business columns found in {table_name}")
    return sorted(result)


def add_business_hash(
    df: DataFrame,
    identity_columns: list[str],
) -> DataFrame:
    missing = [name for name in identity_columns if name not in df.columns]
    if missing:
        raise ValueError(f"Columns required for row identity are missing: {missing}")

    return df.withColumn(
        "_business_hash",
        F.sha2(
            F.concat_ws(
                "||",
                *[
                    F.coalesce(F.col(name).cast("string"), F.lit("<NULL>"))
                    for name in identity_columns
                ],
            ),
            256,
        ),
    )


def insert_exact_missing_rows(
    source_df: DataFrame,
    target_table: str,
    identity_columns=None,
) -> tuple[int, int, DataFrame]:
    """
    Insert exact missing business rows and return:
      (unique source count, inserted count, hashes selected for insertion).

    When *identity_columns* is provided, only those columns determine whether
    a row is "new".  Metric columns (progressPercentage, secondsViewed, …)
    may differ between runs without triggering a re-insert.  Falls back to
    every non-audit column when omitted.
    """
    target_columns = spark.table(target_table).columns
    if identity_columns is None:
        identity_columns = business_columns(target_table)

    source_h = (
        add_business_hash(source_df, identity_columns)
        .dropDuplicates(["_business_hash"])
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    target_h = (
        add_business_hash(
            spark.table(target_table).select(*target_columns),
            identity_columns,
        )
        .select("_business_hash")
        .distinct()
    )
    missing_h = (
        source_h.join(target_h, on="_business_hash", how="left_anti")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    source_count = source_h.count()
    inserted_count = missing_h.count()

    if inserted_count and not DRY_RUN:
        missing_h.select(*target_columns).write.mode("append").insertInto(target_table)

    missing_hashes = missing_h.select("_business_hash").distinct()
    # Materialize before releasing the cached parent.
    missing_hashes = missing_hashes.persist(StorageLevel.MEMORY_AND_DISK)
    missing_hashes.count()
    source_h.unpersist()
    missing_h.unpersist()

    return source_count, inserted_count, missing_hashes


def counts_by_run(hash_df: DataFrame, run_hash_map: DataFrame) -> dict[str, int]:
    rows = (
        hash_df.join(run_hash_map, on="_business_hash", how="inner")
        .groupBy("_source_run_id")
        .agg(F.countDistinct("_business_hash").alias("row_count"))
        .collect()
    )
    return {row["_source_run_id"]: row["row_count"] for row in rows}

# COMMAND ----------

# DBTITLE 1,Process a batch of automatically discovered runs

def union_by_name(dataframes: list[DataFrame]) -> DataFrame:
    if not dataframes:
        raise ValueError("Cannot union an empty DataFrame list")
    result = dataframes[0]
    for current in dataframes[1:]:
        result = result.unionByName(current, allowMissingColumns=True)
    return result


def process_run_batch(
    run_ids: list[str],
    pipeline_execution_id: str,
) -> list[dict]:
    started_at = datetime.utcnow()
    transformed_runs = []
    raw_api_counts = {}

    try:
        for run_id in run_ids:
            print(f"[{run_id}] Reading immutable API RAW...")
            api_run = load_api_raw_run(run_id).persist(StorageLevel.MEMORY_AND_DISK)
            raw_api_counts[run_id] = api_run.count()

            print(f"[{run_id}] Transforming {raw_api_counts[run_id]:,} API rows...")
            transformed_run = add_replay_audit_columns(
                format_activity_data(api_run)
            )
            transformed_runs.append(transformed_run)
            api_run.unpersist()

        transformed_batch = union_by_name(transformed_runs).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        transformed_counts = {
            row["_source_run_id"]: row["row_count"]
            for row in transformed_batch.groupBy("_source_run_id")
            .count()
            .withColumnRenamed("count", "row_count")
            .collect()
        }

        # Stage 1: immutable API RAW -> registered processed RAW.
        raw_aligned = align_to_table(
            transformed_batch,
            RAW_TABLE,
            keep_columns=("_source_run_id",),
        )
        raw_identity = IDENTITY_COLUMNS
        raw_source_h = add_business_hash(raw_aligned, raw_identity).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        raw_run_hash_map = raw_source_h.select(
            "_business_hash", "_source_run_id"
        ).distinct()

        _, raw_inserted_total, raw_inserted_hashes = insert_exact_missing_rows(
            raw_aligned.drop("_source_run_id"), RAW_TABLE,
            identity_columns=IDENTITY_COLUMNS,
        )
        raw_inserted_by_run = counts_by_run(
            raw_inserted_hashes, raw_run_hash_map
        )
        print(
            f"Batch RAW result: {raw_inserted_total:,} exact missing row(s) "
            f"{'would be inserted' if DRY_RUN else 'inserted'}."
        )

        # Stage 2: read the same recovered business rows back from RAW, then
        # load them idempotently into LAKE.
        if DRY_RUN:
            raw_for_lake = raw_aligned.drop("_source_run_id")
        else:
            requested_raw_hashes = raw_source_h.select("_business_hash").distinct()
            raw_after_h = add_business_hash(
                spark.table(RAW_TABLE), raw_identity
            )
            raw_for_lake = (
                raw_after_h.join(
                    requested_raw_hashes,
                    on="_business_hash",
                    how="inner",
                )
                .drop("_business_hash")
                .dropDuplicates(raw_identity)
            )

        lake_aligned = align_to_table(raw_for_lake, LAKE_TABLE)

        # Map LAKE hashes back to runs for per-run control counts.
        lake_map_source = align_to_table(
            transformed_batch,
            LAKE_TABLE,
            keep_columns=("_source_run_id",),
        )
        lake_identity = IDENTITY_COLUMNS
        lake_run_hash_map = add_business_hash(
            lake_map_source, lake_identity
        ).select("_business_hash", "_source_run_id").distinct()

        _, lake_inserted_total, lake_inserted_hashes = insert_exact_missing_rows(
            lake_aligned, LAKE_TABLE,
            identity_columns=IDENTITY_COLUMNS,
        )
        lake_inserted_by_run = counts_by_run(
            lake_inserted_hashes, lake_run_hash_map
        )
        print(
            f"Batch LAKE result: {lake_inserted_total:,} exact missing row(s) "
            f"{'would be inserted' if DRY_RUN else 'inserted'}."
        )

        completed_at = datetime.utcnow()
        status = "DRY_RUN" if DRY_RUN else "SUCCESS"
        events = [
            {
                "run_id": run_id,
                "pipeline_execution_id": pipeline_execution_id,
                "status": status,
                "raw_api_count": int(raw_api_counts.get(run_id, 0)),
                "transformed_count": int(transformed_counts.get(run_id, 0)),
                "raw_inserted_count": int(raw_inserted_by_run.get(run_id, 0)),
                "lake_inserted_count": int(lake_inserted_by_run.get(run_id, 0)),
                "started_at": started_at,
                "completed_at": completed_at,
                "error_message": None,
            }
            for run_id in run_ids
        ]

        raw_inserted_hashes.unpersist()
        lake_inserted_hashes.unpersist()
        raw_source_h.unpersist()
        transformed_batch.unpersist()
        return events

    except Exception as exc:
        completed_at = datetime.utcnow()
        error_message = str(exc)[:4000]
        failure_events = [
            {
                "run_id": run_id,
                "pipeline_execution_id": pipeline_execution_id,
                "status": "FAILED",
                "raw_api_count": int(raw_api_counts.get(run_id, 0)),
                "transformed_count": None,
                "raw_inserted_count": None,
                "lake_inserted_count": None,
                "started_at": started_at,
                "completed_at": completed_at,
                "error_message": error_message,
            }
            for run_id in run_ids
        ]
        append_control_events(failure_events)
        raise

# COMMAND ----------

# DBTITLE 1,Automated execution

def main() -> dict:
    ensure_control_table()

    if not spark.catalog.tableExists(RAW_TABLE):
        raise ValueError(f"RAW table does not exist: {RAW_TABLE}")
    if not spark.catalog.tableExists(LAKE_TABLE):
        raise ValueError(f"LAKE table does not exist: {LAKE_TABLE}")

    discovered = discover_run_ids(API_RAW_RUNS_ROOT)
    selected = select_run_ids(discovered, RUN_SELECTION)
    pipeline_execution_id = datetime.utcnow().strftime("%Y%m%dT%H%M%S%f")

    if not selected:
        summary = {
            "status": "NO_PENDING_RUNS",
            "pipeline_execution_id": pipeline_execution_id,
            "discovered_run_count": len(discovered),
            "selected_run_count": 0,
            "dry_run": DRY_RUN,
        }
        print(json.dumps(summary, indent=2))
        return summary

    all_events = []
    for start in range(0, len(selected), RUN_BATCH_SIZE):
        run_batch = selected[start : start + RUN_BATCH_SIZE]
        print(f"Processing run batch: {run_batch}")
        events = process_run_batch(run_batch, pipeline_execution_id)
        append_control_events(events)
        all_events.extend(events)

    summary = {
        "status": "DRY_RUN" if DRY_RUN else "SUCCESS",
        "pipeline_execution_id": pipeline_execution_id,
        "discovered_run_count": len(discovered),
        "selected_run_count": len(selected),
        "raw_api_count": sum(event["raw_api_count"] or 0 for event in all_events),
        "transformed_count": sum(
            event["transformed_count"] or 0 for event in all_events
        ),
        "raw_inserted_count": sum(
            event["raw_inserted_count"] or 0 for event in all_events
        ),
        "lake_inserted_count": sum(
            event["lake_inserted_count"] or 0 for event in all_events
        ),
        "dry_run": DRY_RUN,
    }
    print(json.dumps(summary, indent=2))
    return summary


pipeline_summary = main()


# COMMAND ----------

# DBTITLE 1,Validate luis-alberto.montano: JSON vs LAKE
from pyspark.sql import functions as F

# --- 1. Read the raw JSON source for this run/assetType ---
course_path = (
    "s3://tpc-aws-ted-prd-edpp-raw-corp-us-east-1/"
    "corp_us_raw/DDTLearningAnalyticsHub/"
    "corp_dd_learning_linkedinlearning_activity_raw_v2/"
    "run_id=20260828T013517_837a0eaf/"
    "assetType=COURSE/"
)
df_json = spark.read.option("multiLine", "true").json(course_path)

# Filter to luis-alberto in the nested learnerDetails
luis_json = df_json.filter(
    F.lower(F.col("learnerDetails.email")).like("%luis-alberto.montano%")
    | F.lower(F.col("learnerDetails.uniqueUserId")).like("%luis-alberto.montano%")
)
print(f"JSON rows for luis-alberto.montano (COURSE run 20260828T013517): {luis_json.count()}")
display(
    luis_json.select(
        F.col("learnerDetails.email").alias("email"),
        F.col("learnerDetails.name").alias("name"),
        F.col("contentDetails.name").alias("contentName"),
        F.col("contentDetails.contentUrn").alias("contentUrn"),
        "activities",
    )
)

# --- 2. Check LAKE for this user ---
lake_df = spark.table("corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports")
luis_lake = lake_df.filter(F.lower(F.col("email")).like("%luis-alberto.montano%"))
print(f"\nLAKE rows for luis-alberto.montano: {luis_lake.count()}")
display(
    luis_lake.select(
        "email", "contentName", "contentUrn", "firstEngagedAt",
        "assetType", "lastEngagedAt", "progressPercentage",
        "dateCompleted", "aud_load_dts",
    ).orderBy("contentName", "aud_load_dts")
)

# --- 3. Check RAW for this user ---
raw_df = spark.table("corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports")
luis_raw = raw_df.filter(F.lower(F.col("email")).like("%luis-alberto.montano%"))
print(f"\nRAW rows for luis-alberto.montano: {luis_raw.count()}")
display(
    luis_raw.select(
        "email", "contentName", "contentUrn", "firstEngagedAt",
        "assetType", "lastEngagedAt", "progressPercentage",
        "dateCompleted", "aud_load_dts",
    ).orderBy("contentName", "aud_load_dts")
)

# --- 4. Courses in RAW but NOT in LAKE ---
key_cols = ["profileUrn", "contentName", "firstEngagedAt", "assetType", "lastEngagedAt"]
luis_raw_keys = luis_raw.select(*key_cols).distinct()
luis_lake_keys = luis_lake.select(*key_cols).distinct()
gap = luis_raw_keys.join(luis_lake_keys, on=key_cols, how="left_anti")
print(f"\nRAW keys for luis-alberto NOT in LAKE: {gap.count()}")
if gap.count() > 0:
    display(gap)

# COMMAND ----------

##TODO: ASK IA to add this logic to LinkedInLearning_API_Data_Extraction_Optimized, rerun tidal logic... rerun corp phil logic.... share report

# COMMAND ----------

# DBTITLE 1,Backfill RAW rows missing from LAKE
# ---------- One-time backfill: push every RAW row missing from LAKE ----------
raw_backfill = align_to_table(spark.table(RAW_TABLE), LAKE_TABLE)
source_count, inserted_count, _backfill_hashes = insert_exact_missing_rows(
    raw_backfill, LAKE_TABLE, identity_columns=IDENTITY_COLUMNS,
)
print(
    f"Backfill complete: {inserted_count:,} rows inserted into LAKE "
    f"(out of {source_count:,} distinct identity keys in RAW)"
)
_backfill_hashes.unpersist()

# COMMAND ----------

df = spark.table(
    "corp_us_raw.Corp_DD_Learning_LinkedInLearning_ActivityReports"
)

df.display()

# COMMAND ----------

# DBTITLE 1,his
df = spark.table(
    "corp_us_lake.Corp_DD_Learning_LinkedInLearning_ActivityReports"
)

from pyspark.sql.functions import col
df = df.filter(col("email") == "Holly.Towe@Takeda.com")


df.display()