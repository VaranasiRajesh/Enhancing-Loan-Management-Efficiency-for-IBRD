"""
=============================================================================
 IBRD Loan Pipeline — Phase 2b: STG → CURATED Transformation
=============================================================================
 Transforms data from the STAGING layer to the CURATED layer with:

   1. Complex joins and lookups (e.g., region enrichment, currency mapping)
   2. Derived column computation (loan processing days, cancellation ratios)
   3. Aggregations (country-level summaries, time-series rollups)
   4. Optimization: Partitioning, bucketing, and compression (Snappy/Parquet)

 The CURATED layer is the "gold" tier — fully enriched, optimized, and
 ready for business analytics and reporting.
=============================================================================
"""

import os
import sys
import logging
from typing import List, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType
from pyspark.sql.window import Window

# ── Internal imports ──
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from utils.spark_session import get_spark_session
from utils.logger import setup_logger
from utils.exceptions import TransformationError

logger = setup_logger(name="stg_to_curated", level="INFO")


# =============================================================================
# 1. Derived Column Computation
# =============================================================================
def compute_derived_columns(df: DataFrame) -> DataFrame:
    """
    Add business-meaningful derived columns:

      • loan_processing_days:  Days from board_approval_date to agreement_signing_date
      • repayment_period_days: Days from first_repayment_date to last_repayment_date
      • loan_tenure_days:      Days from effective_date to closed_date
      • cancellation_ratio:    cancelled_amount / original_principal_amount
      • disbursement_ratio:    disbursed_amount / original_principal_amount
      • net_loan_amount:       original_principal_amount - cancelled_amount
      • is_fully_repaid:       Boolean flag if repaid >= original - cancelled
      • is_cancelled:          Boolean flag if cancelled_amount > 0
      • fiscal_year:           Year extracted from end_of_period

    Args:
        df: Staged DataFrame.

    Returns:
        DataFrame enriched with derived columns.
    """
    logger.info("Computing derived columns...")

    # ── Loan Processing Time (Board Approval → Agreement Signing) ──
    if "board_approval_date" in df.columns and "agreement_signing_date" in df.columns:
        df = df.withColumn(
            "loan_processing_days",
            F.datediff(F.col("agreement_signing_date"), F.col("board_approval_date"))
        )

    # ── Repayment Period (First Repayment → Last Repayment) ──
    if "first_repayment_date" in df.columns and "last_repayment_date" in df.columns:
        df = df.withColumn(
            "repayment_period_days",
            F.datediff(F.col("last_repayment_date"), F.col("first_repayment_date"))
        )

    # ── Loan Tenure (Effective Date → Closed Date) ──
    if "effective_date_most_recent" in df.columns and "closed_date_most_recent" in df.columns:
        df = df.withColumn(
            "loan_tenure_days",
            F.datediff(F.col("closed_date_most_recent"), F.col("effective_date_most_recent"))
        )

    # ── Signing to First Repayment (Grace Period Proxy) ──
    if "agreement_signing_date" in df.columns and "first_repayment_date" in df.columns:
        df = df.withColumn(
            "grace_period_days",
            F.datediff(F.col("first_repayment_date"), F.col("agreement_signing_date"))
        )

    # ── Financial Ratios ──
    if "cancelled_amount" in df.columns and "original_principal_amount" in df.columns:
        df = df.withColumn(
            "cancellation_ratio",
            F.when(
                F.col("original_principal_amount") > 0,
                F.round(F.col("cancelled_amount") / F.col("original_principal_amount"), 4)
            ).otherwise(F.lit(0.0))
        )

    if "disbursed_amount" in df.columns and "original_principal_amount" in df.columns:
        df = df.withColumn(
            "disbursement_ratio",
            F.when(
                F.col("original_principal_amount") > 0,
                F.round(F.col("disbursed_amount") / F.col("original_principal_amount"), 4)
            ).otherwise(F.lit(0.0))
        )

    # ── Net Loan Amount ──
    if "original_principal_amount" in df.columns and "cancelled_amount" in df.columns:
        df = df.withColumn(
            "net_loan_amount",
            F.col("original_principal_amount") - F.col("cancelled_amount")
        )

    # ── Boolean Flags ──
    if "cancelled_amount" in df.columns:
        df = df.withColumn(
            "is_cancelled",
            F.when(F.col("cancelled_amount") > 0, F.lit(True)).otherwise(F.lit(False))
        )

    if "repaid_to_ibrd" in df.columns and "net_loan_amount" in df.columns:
        df = df.withColumn(
            "is_fully_repaid",
            F.when(
                F.col("repaid_to_ibrd") >= F.col("net_loan_amount"),
                F.lit(True)
            ).otherwise(F.lit(False))
        )

    # ── Fiscal Year Extraction ──
    if "end_of_period" in df.columns:
        df = df.withColumn(
            "fiscal_year",
            F.year(F.col("end_of_period")).cast(IntegerType())
        )

    # ── Loan Age Category ──
    if "loan_tenure_days" in df.columns:
        df = df.withColumn(
            "loan_age_category",
            F.when(F.col("loan_tenure_days") < 365, "Short-term (<1yr)")
             .when(F.col("loan_tenure_days") < 1825, "Medium-term (1-5yr)")
             .when(F.col("loan_tenure_days") < 3650, "Long-term (5-10yr)")
             .otherwise("Very Long-term (>10yr)")
        )

    logger.info("Derived columns computed successfully.")
    return df


# =============================================================================
# 2. Region & Currency Enrichment (Join-Based)
# =============================================================================
def enrich_with_reference_data(
    df: DataFrame,
    spark: SparkSession,
) -> DataFrame:
    """
    Enrich the loan DataFrame with reference/lookup data:

      • Region full names and sub-regions
      • Currency descriptions
      • Country income-level classification

    This creates reference DataFrames inline (in production, these would
    come from a reference table in Hive / Azure SQL / Snowflake).

    Args:
        df: Staged loan DataFrame.
        spark: Active SparkSession.

    Returns:
        Enriched DataFrame with additional lookup columns.
    """
    logger.info("Enriching with reference data (region/currency lookups)...")

    # ── Region Reference Data ──
    region_data = [
        ("AFR", "Africa", "Sub-Saharan Africa"),
        ("EAP", "East Asia and Pacific", "Asia Pacific"),
        ("ECA", "Europe and Central Asia", "Europe CIS"),
        ("LCR", "Latin America and Caribbean", "Americas"),
        ("MNA", "Middle East and North Africa", "MENA"),
        ("SAR", "South Asia", "South Asian Subcontinent"),
        ("OTH", "Other", "Other"),
    ]
    region_df = spark.createDataFrame(
        region_data, ["region_code", "region_full_name", "sub_region"]
    )

    # ── Left join to enrich ──
    if "region" in df.columns:
        df = df.join(
            F.broadcast(region_df),
            df["region"] == region_df["region_code"],
            "left"
        ).drop("region_code")

    # ── Country Income Classification (simplified example) ──
    # In production, this would be a full lookup from the World Bank API
    if "country_code" in df.columns:
        df = df.withColumn(
            "income_level",
            F.when(F.col("original_principal_amount") > 500000000, "High Borrower")
             .when(F.col("original_principal_amount") > 100000000, "Medium Borrower")
             .otherwise("Low Borrower")
        )

    logger.info("Reference data enrichment complete.")
    return df


# =============================================================================
# 3. Country-Level Aggregation
# =============================================================================
def compute_country_aggregates(df: DataFrame) -> DataFrame:
    """
    Compute country-level aggregate statistics using window functions.

    Adds per-country metrics without collapsing rows:
      • total_country_loans:         Count of all loans for the country
      • total_country_amount:        Sum of original principal for the country
      • avg_country_interest_rate:  Average interest rate for the country
      • country_cancellation_count: Number of cancelled loans per country
      • country_rank_by_amount:     Rank of country by total loan amount

    Args:
        df: Enriched DataFrame.

    Returns:
        DataFrame with window-computed country aggregates.
    """
    logger.info("Computing country-level aggregates...")

    country_window = Window.partitionBy("country")

    # ── Count of loans per country ──
    df = df.withColumn(
        "total_country_loans",
        F.count("loan_number").over(country_window)
    )

    # ── Total principal per country ──
    if "original_principal_amount" in df.columns:
        df = df.withColumn(
            "total_country_amount",
            F.sum("original_principal_amount").over(country_window)
        )

    # ── Average interest rate per country ──
    if "interest_rate" in df.columns:
        df = df.withColumn(
            "avg_country_interest_rate",
            F.round(F.avg("interest_rate").over(country_window), 4)
        )

    # ── Cancellation count per country ──
    if "is_cancelled" in df.columns:
        df = df.withColumn(
            "country_cancellation_count",
            F.sum(F.when(F.col("is_cancelled"), 1).otherwise(0)).over(country_window)
        )

    # ── Country rank by total amount (dense rank) ──
    if "total_country_amount" in df.columns:
        global_window = Window.orderBy(F.desc("total_country_amount"))
        df = df.withColumn(
            "country_rank_by_amount",
            F.dense_rank().over(global_window)
        )

    logger.info("Country-level aggregates computed.")
    return df


# =============================================================================
# 4. Optimization: Partitioning, Bucketing, Compression
# =============================================================================
def write_curated_optimized(
    df: DataFrame,
    output_path: str,
    partition_columns: List[str] = None,
    bucket_columns: List[str] = None,
    num_buckets: int = 64,
    compression: str = "snappy",
    format_type: str = "parquet",
) -> None:
    """
    Write the CURATED DataFrame with full optimization:

      • Partitioning by specified columns (e.g., country_code, fiscal_year)
      • Bucketing by loan_number for efficient joins
      • Snappy compression for fast read/write balance
      • Parquet columnar format for analytical queries

    Args:
        df: Fully enriched, curated DataFrame.
        output_path: CURATED layer output path.
        partition_columns: Columns to partition by.
        bucket_columns: Columns to bucket by (Hive tables only).
        num_buckets: Number of hash buckets.
        compression: Compression codec — 'snappy', 'gzip', 'zstd', 'lz4'.
        format_type: Output format — 'parquet', 'delta', 'orc'.
    """
    if partition_columns is None:
        partition_columns = ["country_code", "fiscal_year"]

    logger.info(
        "Writing CURATED data — format=%s compression=%s partitions=%s",
        format_type, compression, partition_columns,
    )

    # ── Repartition for optimal file sizes (128 MB target) ──
    available_partition_cols = [c for c in partition_columns if c in df.columns]
    if available_partition_cols:
        df = df.repartition(*[F.col(c) for c in available_partition_cols])

    # ── Write with partitioning and compression ──
    writer = (
        df.write
        .mode("overwrite")
        .option("compression", compression)
    )

    if available_partition_cols:
        writer = writer.partitionBy(*available_partition_cols)

    if format_type == "parquet":
        writer.parquet(output_path)
    elif format_type == "orc":
        writer.orc(output_path)
    elif format_type == "delta":
        writer.format("delta").save(output_path)
    else:
        writer.parquet(output_path)

    logger.info("✅ CURATED data written → %s", output_path)

    # ── Note: Bucketing requires saveAsTable (Hive-managed) ──
    # Uncomment below for Hive-based bucketing:
    # if bucket_columns:
    #     available_bucket = [c for c in bucket_columns if c in df.columns]
    #     if available_bucket:
    #         (
    #             df.write
    #             .mode("overwrite")
    #             .bucketBy(num_buckets, *available_bucket)
    #             .sortBy(*available_bucket)
    #             .option("compression", compression)
    #             .saveAsTable("ibrd_loans.curated_loans")
    #         )
    #         logger.info("Bucketed table saved to Hive.")


# =============================================================================
# STG → CURATED Orchestrator
# =============================================================================
def transform_stg_to_curated(
    spark: SparkSession = None,
    stg_path: str = "./data/staging",
    curated_path: str = "./data/curated",
) -> DataFrame:
    """
    Full STG → CURATED transformation pipeline.

    Steps:
      1. Read STG Parquet data
      2. Compute derived columns (processing days, ratios, flags)
      3. Enrich with reference data (joins)
      4. Compute country-level aggregates (window functions)
      5. Write to CURATED layer (optimized Parquet)

    Args:
        spark: SparkSession (created if None).
        stg_path: STG layer input path.
        curated_path: CURATED layer output path.

    Returns:
        Fully curated DataFrame.
    """
    if spark is None:
        spark = get_spark_session()

    logger.info("=" * 70)
    logger.info(" TRANSFORMATION: STG → CURATED")
    logger.info(" Input:  %s", stg_path)
    logger.info(" Output: %s", curated_path)
    logger.info("=" * 70)

    try:
        # ── Step 1: Read STG data ──
        logger.info("[Step 1/5] Reading STG data...")
        stg_input = os.path.join(stg_path, "ibrd_loans_staged")
        df = spark.read.parquet(stg_input)
        initial_count = df.count()
        logger.info("Read %d records from STG layer.", initial_count)

        # ── Step 2: Derived columns ──
        logger.info("[Step 2/5] Computing derived columns...")
        df = compute_derived_columns(df)

        # ── Step 3: Reference data enrichment ──
        logger.info("[Step 3/5] Enriching with reference data...")
        df = enrich_with_reference_data(df, spark)

        # ── Step 4: Country aggregates ──
        logger.info("[Step 4/5] Computing country-level aggregates...")
        df = compute_country_aggregates(df)

        # ── Step 5: Write optimized CURATED output ──
        logger.info("[Step 5/5] Writing optimized CURATED output...")
        curated_output = os.path.join(curated_path, "ibrd_loans_curated")
        write_curated_optimized(
            df,
            output_path=curated_output,
            partition_columns=["country_code", "fiscal_year"],
            compression="snappy",
        )

        logger.info(
            "✅ STG → CURATED complete: %d records enriched → %s",
            df.count(), curated_output,
        )
        return df

    except TransformationError:
        raise
    except Exception as e:
        raise TransformationError(
            f"STG → CURATED transformation failed: {e}",
            layer="STG_TO_CURATED",
            details={"stg_path": stg_path, "error": str(e)},
        )


# =============================================================================
# Standalone Execution
# =============================================================================
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="IBRD STG → CURATED Transformation")
    parser.add_argument("--stg-path", default="./data/staging")
    parser.add_argument("--curated-path", default="./data/curated")
    args = parser.parse_args()

    spark = get_spark_session()
    try:
        df = transform_stg_to_curated(
            spark=spark,
            stg_path=args.stg_path,
            curated_path=args.curated_path,
        )
        df.printSchema()
        df.show(5, truncate=False)
    except TransformationError as e:
        logger.error("STG → CURATED transformation FAILED: %s", e)
        sys.exit(1)
    finally:
        spark.stop()
