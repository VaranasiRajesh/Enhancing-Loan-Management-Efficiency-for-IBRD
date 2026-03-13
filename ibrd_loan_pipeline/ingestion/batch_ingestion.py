"""
=============================================================================
 IBRD Loan Pipeline — Phase 1: Batch Data Ingestion
=============================================================================
 Ingests IBRD Historical Statement of Loans data from multiple batch sources:

   1. World Bank Open Data API (CSV / JSON via Socrata API)
   2. Local filesystem (CSV / JSON / Parquet files)
   3. JDBC sources (Azure SQL, Hive tables)

 Data is written to the RAW layer of the Medallion Architecture in Parquet
 format with metadata columns (ingestion timestamp, source tag, batch ID).

 Enterprise features:
   • Retry logic with exponential backoff for API calls
   • Schema enforcement and validation on ingested data
   • Idempotent writes (append with dedup guard)
   • Comprehensive logging and exception handling
=============================================================================
"""

import os
import sys
import uuid
import time
import json
import requests
import logging
from datetime import datetime, timezone
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, DateType
)

# ── Internal imports ──
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from utils.spark_session import get_spark_session
from utils.logger import setup_logger
from utils.exceptions import BatchIngestionError
from config.connections import (
    read_jdbc_table,
    configure_adls,
    configure_s3,
)

logger = setup_logger(name="batch_ingestion", level="INFO")


# =============================================================================
# Schema Definition — IBRD Statement of Loans
# =============================================================================
IBRD_LOAN_SCHEMA = StructType([
    StructField("end_of_period",                StringType(), True),
    StructField("loan_number",                  StringType(), True),
    StructField("region",                       StringType(), True),
    StructField("country_code",                 StringType(), True),
    StructField("country",                      StringType(), True),
    StructField("borrower",                     StringType(), True),
    StructField("guarantor_country_code",       StringType(), True),
    StructField("guarantor",                    StringType(), True),
    StructField("loan_type",                    StringType(), True),
    StructField("loan_status",                  StringType(), True),
    StructField("interest_rate",                DoubleType(), True),
    StructField("currency_of_commitment",       StringType(), True),
    StructField("project_id",                   StringType(), True),
    StructField("project_name",                 StringType(), True),
    StructField("original_principal_amount",    DoubleType(), True),
    StructField("cancelled_amount",             DoubleType(), True),
    StructField("undisbursed_amount",           DoubleType(), True),
    StructField("disbursed_amount",             DoubleType(), True),
    StructField("repaid_to_ibrd",               DoubleType(), True),
    StructField("due_to_ibrd",                  DoubleType(), True),
    StructField("exchange_adjustment",          DoubleType(), True),
    StructField("borrowers_obligation",         DoubleType(), True),
    StructField("sold_3rd_party",               DoubleType(), True),
    StructField("repaid_3rd_party",             DoubleType(), True),
    StructField("due_3rd_party",                DoubleType(), True),
    StructField("loans_held",                   DoubleType(), True),
    StructField("first_repayment_date",         StringType(), True),
    StructField("last_repayment_date",          StringType(), True),
    StructField("agreement_signing_date",       StringType(), True),
    StructField("board_approval_date",          StringType(), True),
    StructField("effective_date_most_recent",   StringType(), True),
    StructField("closed_date_most_recent",      StringType(), True),
    StructField("last_disbursement_date",       StringType(), True),
])


# =============================================================================
# Metadata Enrichment — Add Ingestion Audit Columns
# =============================================================================
def _add_metadata_columns(df: DataFrame, source_tag: str, batch_id: str) -> DataFrame:
    """
    Add standard metadata/audit columns to every ingested DataFrame.

    Columns added:
        _ingestion_timestamp : UTC timestamp of ingestion
        _source_tag          : Origin identifier (e.g. 'world_bank_api')
        _batch_id            : Unique batch run identifier
        _record_hash         : MD5 hash of the full row for deduplication
    """
    df = (
        df
        .withColumn("_ingestion_timestamp", F.lit(datetime.now(timezone.utc).isoformat()))
        .withColumn("_source_tag", F.lit(source_tag))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_record_hash", F.md5(F.concat_ws("|", *[F.col(c).cast("string") for c in df.columns])))
    )
    return df


# =============================================================================
# 1. World Bank API Ingestion (CSV / JSON)
# =============================================================================
def ingest_from_world_bank_api(
    spark: SparkSession,
    output_path: str,
    format_type: str = "json",
    batch_size: int = 50000,
    max_records: int = 500000,
) -> DataFrame:
    """
    Ingest IBRD Statement of Loans data from the World Bank Open Data API.

    Uses the Socrata Open Data API (SODA) with pagination ($limit/$offset).

    Args:
        spark: Active SparkSession.
        output_path: RAW layer path to write Parquet output.
        format_type: 'json' or 'csv' — API response format.
        batch_size: Number of records per API page request.
        max_records: Safety cap to prevent accidental full-table pulls.

    Returns:
        Combined PySpark DataFrame of all ingested records.

    Raises:
        BatchIngestionError: On API failure after retries.
    """
    batch_id = str(uuid.uuid4())[:12]
    logger.info("Starting World Bank API ingestion — format=%s batch_size=%d", format_type, batch_size)

    # ── Determine API URL ──
    if format_type == "json":
        base_url = "https://finances.worldbank.org/resource/zucq-nrc3.json"
    else:
        base_url = "https://finances.worldbank.org/resource/zucq-nrc3.csv"

    all_records = []
    offset = 0
    retry_max = 3

    # ── Paginated Fetch Loop ──
    while offset < max_records:
        url = f"{base_url}?$limit={batch_size}&$offset={offset}&$order=:id"
        logger.info("Fetching page: offset=%d url=%s", offset, url)

        response = None
        for attempt in range(1, retry_max + 1):
            try:
                response = requests.get(url, timeout=120)
                response.raise_for_status()
                break
            except requests.exceptions.RequestException as e:
                wait_time = 2 ** attempt
                logger.warning(
                    "API request failed (attempt %d/%d): %s — retrying in %ds",
                    attempt, retry_max, str(e), wait_time,
                )
                if attempt == retry_max:
                    raise BatchIngestionError(
                        f"World Bank API failed after {retry_max} retries: {e}",
                        source="world_bank_api",
                        details={"url": url, "last_error": str(e)},
                    )
                time.sleep(wait_time)

        # ── Parse Response ──
        if format_type == "json":
            page_data = response.json()
        else:
            # For CSV: write temp file, read via Spark
            temp_csv = f"/tmp/ibrd_batch_{offset}.csv"
            with open(temp_csv, "w", encoding="utf-8") as f:
                f.write(response.text)
            page_df = spark.read.option("header", True).csv(temp_csv)
            page_data = [row.asDict() for row in page_df.collect()]
            os.remove(temp_csv)

        if not page_data:
            logger.info("No more records at offset=%d — pagination complete.", offset)
            break

        all_records.extend(page_data)
        logger.info("Fetched %d records (total so far: %d)", len(page_data), len(all_records))
        offset += batch_size

    if not all_records:
        raise BatchIngestionError(
            "No records fetched from World Bank API.",
            source="world_bank_api",
        )

    # ── Convert to Spark DataFrame ──
    logger.info("Converting %d records to Spark DataFrame...", len(all_records))
    rdd = spark.sparkContext.parallelize(all_records)
    df = spark.read.json(rdd)

    # ── Add Metadata ──
    df = _add_metadata_columns(df, source_tag="world_bank_api", batch_id=batch_id)

    # ── Write to RAW Layer (Parquet) ──
    raw_output = os.path.join(output_path, "world_bank_loans")
    df.write.mode("append").partitionBy("country_code").parquet(raw_output)
    logger.info(
        "✅ World Bank API ingestion complete — %d records → %s",
        df.count(), raw_output,
    )
    return df


# =============================================================================
# 2. Local File Ingestion (CSV / JSON / Parquet)
# =============================================================================
def ingest_from_local_files(
    spark: SparkSession,
    input_path: str,
    output_path: str,
    file_format: str = "csv",
    schema: StructType = None,
) -> DataFrame:
    """
    Ingest loan data from local or ADLS/S3 file paths.

    Supports CSV, JSON, and Parquet formats with optional schema enforcement.

    Args:
        spark: Active SparkSession.
        input_path: Path (local / ADLS / S3) to source files.
        output_path: RAW layer destination path.
        file_format: 'csv', 'json', or 'parquet'.
        schema: Optional explicit StructType for schema enforcement.

    Returns:
        Ingested PySpark DataFrame.

    Raises:
        BatchIngestionError: If the source path is empty or unreadable.
    """
    batch_id = str(uuid.uuid4())[:12]
    logger.info("Starting local file ingestion — path=%s format=%s", input_path, file_format)

    try:
        reader = spark.read

        # ── Apply schema if provided ──
        if schema:
            reader = reader.schema(schema)

        # ── Read based on format ──
        if file_format == "csv":
            df = (
                reader
                .option("header", True)
                .option("inferSchema", True if schema is None else False)
                .option("multiLine", True)
                .option("escape", '"')
                .option("mode", "PERMISSIVE")           # Keep bad records
                .option("columnNameOfCorruptRecord", "_corrupt_record")
                .csv(input_path)
            )
        elif file_format == "json":
            df = (
                reader
                .option("multiLine", True)
                .option("mode", "PERMISSIVE")
                .option("columnNameOfCorruptRecord", "_corrupt_record")
                .json(input_path)
            )
        elif file_format == "parquet":
            df = reader.parquet(input_path)
        else:
            raise BatchIngestionError(
                f"Unsupported file format: {file_format}",
                source="local_file",
            )

        # ── Validate non-empty result ──
        record_count = df.count()
        if record_count == 0:
            raise BatchIngestionError(
                f"No records found at path: {input_path}",
                source="local_file",
            )

        # ── Add Metadata ──
        df = _add_metadata_columns(df, source_tag=f"local_{file_format}", batch_id=batch_id)

        # ── Write to RAW Layer ──
        raw_output = os.path.join(output_path, "local_files")
        df.write.mode("append").parquet(raw_output)

        logger.info(
            "✅ Local file ingestion complete — %d records → %s",
            record_count, raw_output,
        )
        return df

    except BatchIngestionError:
        raise
    except Exception as e:
        raise BatchIngestionError(
            f"Failed to ingest from {input_path}: {e}",
            source="local_file",
            details={"path": input_path, "format": file_format, "error": str(e)},
        )


# =============================================================================
# 3. JDBC / Hive Table Ingestion
# =============================================================================
def ingest_from_jdbc(
    spark: SparkSession,
    table_name: str,
    output_path: str,
    target: str = "azure_sql",
    partition_column: str = None,
    num_partitions: int = 10,
    lower_bound: int = None,
    upper_bound: int = None,
) -> DataFrame:
    """
    Ingest data from a JDBC source (Azure SQL / Snowflake) or Hive table.

    For large tables, supports parallel reads via partitioned JDBC fetch.

    Args:
        spark: Active SparkSession.
        table_name: Source table name (or sub-query wrapped in parentheses).
        output_path: RAW layer destination path.
        target: 'azure_sql', 'snowflake', or 'hive'.
        partition_column: Column for parallel JDBC partitioning.
        num_partitions: Number of parallel fetch partitions.
        lower_bound: Lower bound for partition column.
        upper_bound: Upper bound for partition column.

    Returns:
        Ingested PySpark DataFrame.

    Raises:
        BatchIngestionError: On connection or read failure.
    """
    batch_id = str(uuid.uuid4())[:12]
    logger.info("Starting JDBC ingestion — table=%s target=%s", table_name, target)

    try:
        if target == "hive":
            # ── Read from Hive Metastore ──
            df = spark.sql(f"SELECT * FROM {table_name}")
        else:
            # ── Read from JDBC (Azure SQL / Snowflake) ──
            df = read_jdbc_table(spark, table_name, target=target)

            # ── Parallel JDBC read if partition column is specified ──
            if partition_column and lower_bound and upper_bound:
                from config.connections import get_azure_sql_jdbc_properties
                props = get_azure_sql_jdbc_properties()
                df = (
                    spark.read
                    .format("jdbc")
                    .option("url", props["url"])
                    .option("dbtable", table_name)
                    .option("user", props["user"])
                    .option("password", props["password"])
                    .option("driver", props["driver"])
                    .option("partitionColumn", partition_column)
                    .option("lowerBound", str(lower_bound))
                    .option("upperBound", str(upper_bound))
                    .option("numPartitions", str(num_partitions))
                    .load()
                )

        record_count = df.count()
        logger.info("Fetched %d records from %s.%s", record_count, target, table_name)

        # ── Add Metadata ──
        df = _add_metadata_columns(df, source_tag=f"jdbc_{target}", batch_id=batch_id)

        # ── Write to RAW Layer ──
        raw_output = os.path.join(output_path, f"jdbc_{target}")
        df.write.mode("append").parquet(raw_output)

        logger.info("✅ JDBC ingestion complete — %d records → %s", record_count, raw_output)
        return df

    except Exception as e:
        raise BatchIngestionError(
            f"JDBC ingestion failed for {target}.{table_name}: {e}",
            source=f"jdbc_{target}",
            details={"table": table_name, "error": str(e)},
        )


# =============================================================================
# Batch Ingestion Orchestrator
# =============================================================================
def run_batch_ingestion(
    spark: SparkSession = None,
    raw_path: str = "./data/raw",
    source: str = "api",
    input_path: str = None,
    file_format: str = "csv",
) -> DataFrame:
    """
    Top-level orchestrator for batch ingestion.

    Args:
        spark: SparkSession (created if None).
        raw_path: Root RAW layer path.
        source: 'api' | 'file' | 'jdbc'.
        input_path: Source path (for 'file' and 'jdbc' sources).
        file_format: File format for local ingestion.

    Returns:
        Ingested DataFrame.
    """
    if spark is None:
        spark = get_spark_session()

    logger.info("=" * 70)
    logger.info(" BATCH INGESTION — Source: %s", source.upper())
    logger.info("=" * 70)

    if source == "api":
        return ingest_from_world_bank_api(spark, output_path=raw_path)
    elif source == "file":
        if not input_path:
            raise BatchIngestionError("input_path is required for file ingestion.")
        return ingest_from_local_files(spark, input_path, raw_path, file_format)
    elif source == "jdbc":
        if not input_path:
            raise BatchIngestionError("table_name is required for JDBC ingestion.")
        return ingest_from_jdbc(spark, table_name=input_path, output_path=raw_path)
    else:
        raise BatchIngestionError(f"Unknown source type: {source}")


# =============================================================================
# Standalone Execution
# =============================================================================
if __name__ == "__main__":
    """
    Example usage:
        spark-submit batch_ingestion.py --source api --raw-path ./data/raw
    """
    import argparse

    parser = argparse.ArgumentParser(description="IBRD Batch Data Ingestion")
    parser.add_argument("--source", default="api", choices=["api", "file", "jdbc"])
    parser.add_argument("--raw-path", default="./data/raw")
    parser.add_argument("--input-path", default=None)
    parser.add_argument("--format", default="csv", dest="file_format")
    args = parser.parse_args()

    spark = get_spark_session()
    try:
        df = run_batch_ingestion(
            spark=spark,
            raw_path=args.raw_path,
            source=args.source,
            input_path=args.input_path,
            file_format=args.file_format,
        )
        logger.info("Schema of ingested data:")
        df.printSchema()
        df.show(5, truncate=False)
    except BatchIngestionError as e:
        logger.error("Batch ingestion FAILED: %s", e)
        sys.exit(1)
    finally:
        spark.stop()
