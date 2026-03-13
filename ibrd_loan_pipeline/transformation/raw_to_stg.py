"""
=============================================================================
 IBRD Loan Pipeline — Phase 2a: RAW → STG (Staging) Transformation
=============================================================================
 Moves data from the RAW layer to the STAGING layer with:

   1. Schema standardization (column renaming & type casting)
   2. Bad record detection and quarantine
   3. Missing value handling (nulls, empty strings, defaults)
   4. Initial deduplication based on composite keys
   5. Data quality profiling and validation

 The STG layer holds "clean enough" data that is ready for enrichment
 and complex transformations in the CURATED step.
=============================================================================
"""

import os
import sys
import logging
from typing import List, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, DateType, TimestampType, IntegerType, StringType
)
from pyspark.sql.window import Window

# ── Internal imports ──
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from utils.spark_session import get_spark_session
from utils.logger import setup_logger
from utils.exceptions import TransformationError, DataQualityError

logger = setup_logger(name="raw_to_stg", level="INFO")


# =============================================================================
# Column Name Standardization Map
# =============================================================================
# Maps raw (potentially messy) column names to clean, snake_case names.
COLUMN_RENAME_MAP = {
    "End of Period":                 "end_of_period",
    "Loan Number":                   "loan_number",
    "Region":                        "region",
    "Country Code":                  "country_code",
    "Country":                       "country",
    "Borrower":                      "borrower",
    "Guarantor Country Code":        "guarantor_country_code",
    "Guarantor":                     "guarantor",
    "Loan Type":                     "loan_type",
    "Loan Status":                   "loan_status",
    "Interest Rate":                 "interest_rate",
    "Currency of Commitment":        "currency_of_commitment",
    "Project ID":                    "project_id",
    "Project Name":                  "project_name",
    "Original Principal Amount":     "original_principal_amount",
    "Cancelled Amount":              "cancelled_amount",
    "Undisbursed Amount":            "undisbursed_amount",
    "Disbursed Amount":              "disbursed_amount",
    "Repaid to IBRD":                "repaid_to_ibrd",
    "Due to IBRD":                   "due_to_ibrd",
    "Exchange Adjustment":           "exchange_adjustment",
    "Borrower's Obligation":         "borrowers_obligation",
    "Sold 3rd Party":                "sold_3rd_party",
    "Repaid 3rd Party":              "repaid_3rd_party",
    "Due 3rd Party":                 "due_3rd_party",
    "Loans Held":                    "loans_held",
    "First Repayment Date":          "first_repayment_date",
    "Last Repayment Date":           "last_repayment_date",
    "Agreement Signing Date":        "agreement_signing_date",
    "Board Approval Date":           "board_approval_date",
    "Effective Date (Most Recent)":  "effective_date_most_recent",
    "Closed Date (Most Recent)":     "closed_date_most_recent",
    "Last Disbursement Date":        "last_disbursement_date",
}


# =============================================================================
# 1. Column Name Standardization
# =============================================================================
def standardize_column_names(df: DataFrame) -> DataFrame:
    """
    Rename columns to consistent snake_case format.

    If a column matches the rename map, it's renamed; otherwise, it is
    converted to lowercase with spaces replaced by underscores.

    Args:
        df: Input DataFrame (RAW layer).

    Returns:
        DataFrame with standardized column names.
    """
    logger.info("Standardizing %d column names...", len(df.columns))

    for old_name in df.columns:
        new_name = COLUMN_RENAME_MAP.get(old_name)
        if new_name is None:
            # Fallback: lowercase + replace spaces/special chars
            new_name = (
                old_name.lower()
                .replace(" ", "_")
                .replace("(", "")
                .replace(")", "")
                .replace("'", "")
                .replace("-", "_")
            )
        if old_name != new_name:
            df = df.withColumnRenamed(old_name, new_name)

    logger.info("Column standardization complete.")
    return df


# =============================================================================
# 2. Data Type Casting
# =============================================================================
def cast_data_types(df: DataFrame) -> DataFrame:
    """
    Cast columns to their correct data types:
      • Monetary amounts → DoubleType
      • Dates → DateType (with multi-format parsing)
      • Interest rates → DoubleType

    Args:
        df: DataFrame with standardized column names.

    Returns:
        DataFrame with proper data types.
    """
    logger.info("Casting data types...")

    # ── Monetary columns → Double ──
    monetary_columns = [
        "original_principal_amount", "cancelled_amount", "undisbursed_amount",
        "disbursed_amount", "repaid_to_ibrd", "due_to_ibrd",
        "exchange_adjustment", "borrowers_obligation", "sold_3rd_party",
        "repaid_3rd_party", "due_3rd_party", "loans_held",
    ]
    for col_name in monetary_columns:
        if col_name in df.columns:
            df = df.withColumn(col_name, F.col(col_name).cast(DoubleType()))

    # ── Interest Rate → Double ──
    if "interest_rate" in df.columns:
        df = df.withColumn("interest_rate", F.col("interest_rate").cast(DoubleType()))

    # ── Date columns → DateType (try multiple formats) ──
    date_columns = [
        "end_of_period", "first_repayment_date", "last_repayment_date",
        "agreement_signing_date", "board_approval_date",
        "effective_date_most_recent", "closed_date_most_recent",
        "last_disbursement_date",
    ]
    for col_name in date_columns:
        if col_name in df.columns:
            # Try ISO format first, then common date formats
            df = df.withColumn(
                col_name,
                F.coalesce(
                    F.to_date(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss.SSS"),
                    F.to_date(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ss"),
                    F.to_date(F.col(col_name), "yyyy-MM-dd"),
                    F.to_date(F.col(col_name), "MM/dd/yyyy"),
                    F.to_date(F.col(col_name), "dd-MMM-yyyy"),
                )
            )

    logger.info("Data type casting complete.")
    return df


# =============================================================================
# 3. Bad Record Detection & Quarantine
# =============================================================================
def detect_and_quarantine_bad_records(
    df: DataFrame,
    critical_columns: List[str],
    quarantine_path: str = None,
) -> DataFrame:
    """
    Identify records missing critical fields and separate them.

    Bad records (where ALL critical columns are null) are written to a
    quarantine location for investigation. Remaining records proceed.

    Args:
        df: Input DataFrame.
        critical_columns: Columns that must not ALL be null simultaneously.
        quarantine_path: Path to write quarantined records (optional).

    Returns:
        DataFrame with bad records removed.
    """
    logger.info("Detecting bad records (critical columns: %s)...", critical_columns)

    # ── Build condition: record is bad if ALL critical columns are null ──
    available_critical = [c for c in critical_columns if c in df.columns]
    if not available_critical:
        logger.warning("No critical columns found in DataFrame — skipping quarantine.")
        return df

    bad_condition = F.lit(True)
    for col_name in available_critical:
        bad_condition = bad_condition & F.col(col_name).isNull()

    bad_records = df.filter(bad_condition)
    good_records = df.filter(~bad_condition)

    bad_count = bad_records.count()
    good_count = good_records.count()

    logger.info(
        "Bad records: %d | Good records: %d (%.2f%% pass rate)",
        bad_count, good_count,
        (good_count / max(good_count + bad_count, 1)) * 100,
    )

    # ── Write quarantined records ──
    if quarantine_path and bad_count > 0:
        bad_records.write.mode("append").parquet(quarantine_path)
        logger.info("Quarantined %d bad records → %s", bad_count, quarantine_path)

    return good_records


# =============================================================================
# 4. Missing Value Handling
# =============================================================================
def handle_missing_values(df: DataFrame) -> DataFrame:
    """
    Handle missing / null values with domain-appropriate strategies:

      • Monetary columns: Fill nulls with 0.0 (no amount = zero)
      • String columns: Fill empty strings and 'N/A' with None
      • Interest rate: Fill with column median
      • Country/region: Fill with 'UNKNOWN'

    Args:
        df: Input DataFrame.

    Returns:
        DataFrame with nulls handled.
    """
    logger.info("Handling missing values...")

    # ── Monetary columns → fill with 0.0 ──
    monetary_columns = [
        "original_principal_amount", "cancelled_amount", "undisbursed_amount",
        "disbursed_amount", "repaid_to_ibrd", "due_to_ibrd",
        "exchange_adjustment", "borrowers_obligation", "sold_3rd_party",
        "repaid_3rd_party", "due_3rd_party", "loans_held",
    ]
    for col_name in monetary_columns:
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                F.when(F.col(col_name).isNull(), F.lit(0.0)).otherwise(F.col(col_name))
            )

    # ── String cleanup: replace empty strings and 'N/A' with null ──
    string_columns = [
        f.name for f in df.schema.fields if isinstance(f.dataType, StringType)
    ]
    for col_name in string_columns:
        df = df.withColumn(
            col_name,
            F.when(
                (F.col(col_name) == "") | (F.upper(F.col(col_name)) == "N/A"),
                F.lit(None)
            ).otherwise(F.col(col_name))
        )

    # ── Country & Region → fill with 'UNKNOWN' ──
    for col_name in ["country", "country_code", "region"]:
        if col_name in df.columns:
            df = df.fillna({col_name: "UNKNOWN"})

    # ── Interest Rate → fill with median (approximate) ──
    if "interest_rate" in df.columns:
        median_rate = df.approxQuantile("interest_rate", [0.5], 0.01)
        if median_rate:
            df = df.fillna({"interest_rate": median_rate[0]})
            logger.info("Filled null interest_rate with median: %.4f", median_rate[0])

    logger.info("Missing value handling complete.")
    return df


# =============================================================================
# 5. Deduplication
# =============================================================================
def deduplicate_records(
    df: DataFrame,
    dedup_columns: List[str] = None,
    order_column: str = "_ingestion_timestamp",
) -> DataFrame:
    """
    Remove duplicate records based on composite key columns.

    When duplicates exist, the most recently ingested record is kept.

    Args:
        df: Input DataFrame.
        dedup_columns: Columns that form the unique key. Defaults to
                       ['loan_number', 'end_of_period'].
        order_column: Column to order by (latest wins).

    Returns:
        De-duplicated DataFrame.
    """
    if dedup_columns is None:
        dedup_columns = ["loan_number", "end_of_period"]

    # Only use columns that exist in the DataFrame
    available_dedup_cols = [c for c in dedup_columns if c in df.columns]
    if not available_dedup_cols:
        logger.warning("No dedup columns found — skipping deduplication.")
        return df

    before_count = df.count()

    # ── Window-based dedup: keep latest record per composite key ──
    if order_column in df.columns:
        window = Window.partitionBy(*available_dedup_cols).orderBy(F.desc(order_column))
        df = (
            df
            .withColumn("_row_num", F.row_number().over(window))
            .filter(F.col("_row_num") == 1)
            .drop("_row_num")
        )
    else:
        # Fallback: simple dropDuplicates
        df = df.dropDuplicates(available_dedup_cols)

    after_count = df.count()
    removed = before_count - after_count

    logger.info(
        "Deduplication: %d → %d records (%d duplicates removed)",
        before_count, after_count, removed,
    )
    return df


# =============================================================================
# 6. Data Quality Profiling
# =============================================================================
def profile_data_quality(df: DataFrame, layer: str = "STG") -> dict:
    """
    Generate a data quality profile report for the DataFrame.

    Metrics:
      • Total record count
      • Null counts and percentages per column
      • Distinct value counts for categorical columns
      • Min/max for numeric and date columns

    Args:
        df: DataFrame to profile.
        layer: Layer name for logging context.

    Returns:
        Dictionary of quality metrics.
    """
    logger.info("Profiling data quality for %s layer...", layer)

    total_count = df.count()
    profile = {
        "layer": layer,
        "total_records": total_count,
        "columns": {},
    }

    for field in df.schema.fields:
        col_name = field.name
        col_profile = {
            "data_type": str(field.dataType),
            "nullable": field.nullable,
        }

        # Null count
        null_count = df.filter(F.col(col_name).isNull()).count()
        col_profile["null_count"] = null_count
        col_profile["null_percentage"] = round(null_count / max(total_count, 1) * 100, 2)

        # Distinct count (for string columns)
        if isinstance(field.dataType, StringType):
            col_profile["distinct_count"] = df.select(col_name).distinct().count()

        profile["columns"][col_name] = col_profile

    # ── Log Summary ──
    high_null_cols = [
        f"{k} ({v['null_percentage']}%)"
        for k, v in profile["columns"].items()
        if v["null_percentage"] > 30
    ]
    if high_null_cols:
        logger.warning("⚠️ High-null columns (>30%%): %s", ", ".join(high_null_cols))

    logger.info("Data quality profiling complete — %d columns analyzed.", len(profile["columns"]))
    return profile


# =============================================================================
# RAW → STG Orchestrator
# =============================================================================
def transform_raw_to_stg(
    spark: SparkSession = None,
    raw_path: str = "./data/raw",
    stg_path: str = "./data/staging",
    quarantine_path: str = "./data/quarantine",
) -> DataFrame:
    """
    Full RAW → STG transformation pipeline.

    Steps:
      1. Read RAW Parquet data
      2. Standardize column names
      3. Cast data types
      4. Detect & quarantine bad records
      5. Handle missing values
      6. Deduplicate records
      7. Profile data quality
      8. Write to STG layer (Parquet, partitioned)

    Args:
        spark: SparkSession (created if None).
        raw_path: RAW layer input path.
        stg_path: STG layer output path.
        quarantine_path: Path for quarantined bad records.

    Returns:
        Cleaned, staged DataFrame.
    """
    if spark is None:
        spark = get_spark_session()

    logger.info("=" * 70)
    logger.info(" TRANSFORMATION: RAW → STG (Staging)")
    logger.info(" Input:  %s", raw_path)
    logger.info(" Output: %s", stg_path)
    logger.info("=" * 70)

    try:
        # ── Step 1: Read RAW data ──
        logger.info("[Step 1/7] Reading RAW data...")
        df = spark.read.parquet(raw_path)
        initial_count = df.count()
        logger.info("Read %d records from RAW layer.", initial_count)

        # ── Step 2: Standardize column names ──
        logger.info("[Step 2/7] Standardizing column names...")
        df = standardize_column_names(df)

        # ── Step 3: Cast data types ──
        logger.info("[Step 3/7] Casting data types...")
        df = cast_data_types(df)

        # ── Step 4: Quarantine bad records ──
        logger.info("[Step 4/7] Detecting bad records...")
        df = detect_and_quarantine_bad_records(
            df,
            critical_columns=["loan_number", "country", "original_principal_amount"],
            quarantine_path=quarantine_path,
        )

        # ── Step 5: Handle missing values ──
        logger.info("[Step 5/7] Handling missing values...")
        df = handle_missing_values(df)

        # ── Step 6: Deduplicate ──
        logger.info("[Step 6/7] Deduplicating records...")
        df = deduplicate_records(df)

        # ── Step 7: Profile data quality ──
        logger.info("[Step 7/7] Profiling data quality...")
        quality_report = profile_data_quality(df, layer="STG")

        # ── Write to STG Layer ──
        stg_output = os.path.join(stg_path, "ibrd_loans_staged")
        df.write.mode("overwrite").partitionBy("country_code").parquet(stg_output)

        final_count = df.count()
        logger.info(
            "✅ RAW → STG complete: %d → %d records (%.1f%% retained) → %s",
            initial_count, final_count,
            (final_count / max(initial_count, 1)) * 100,
            stg_output,
        )
        return df

    except (TransformationError, DataQualityError):
        raise
    except Exception as e:
        raise TransformationError(
            f"RAW → STG transformation failed: {e}",
            layer="RAW_TO_STG",
            details={"raw_path": raw_path, "error": str(e)},
        )


# =============================================================================
# Standalone Execution
# =============================================================================
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="IBRD RAW → STG Transformation")
    parser.add_argument("--raw-path", default="./data/raw")
    parser.add_argument("--stg-path", default="./data/staging")
    parser.add_argument("--quarantine-path", default="./data/quarantine")
    args = parser.parse_args()

    spark = get_spark_session()
    try:
        df = transform_raw_to_stg(
            spark=spark,
            raw_path=args.raw_path,
            stg_path=args.stg_path,
            quarantine_path=args.quarantine_path,
        )
        df.printSchema()
        df.show(5, truncate=False)
    except TransformationError as e:
        logger.error("RAW → STG transformation FAILED: %s", e)
        sys.exit(1)
    finally:
        spark.stop()
