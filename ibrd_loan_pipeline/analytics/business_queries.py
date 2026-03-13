"""
=============================================================================
 IBRD Loan Pipeline — Phase 3: Business Logic & Analytics Queries
=============================================================================
 Implements Spark SQL and PySpark DataFrame queries to answer critical
 business questions for the IBRD loan management case study.

 Business Questions:
   Q1. Loan Processing Time — Days between signing and repayment
   Q2. Top 3 Recipients — Countries by loan amount with drop-off detection
   Q3. Cancellation Patterns — Countries with ≥1 cancellation
   Q4. Average Repayment Period — Grouped by country

 Output:
   • DataFrames suitable for dashboarding (Snowflake / Power BI / Tableau)
   • Results persisted to CURATED analytics sub-layer
   • Both Spark SQL and DataFrame API implementations provided
=============================================================================
"""

import os
import sys
import logging
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ── Internal imports ──
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from utils.spark_session import get_spark_session
from utils.logger import setup_logger
from utils.exceptions import AnalyticsError

logger = setup_logger(name="business_queries", level="INFO")


# =============================================================================
# Helper — Register DataFrame as Temp View for Spark SQL
# =============================================================================
def _register_temp_view(df: DataFrame, view_name: str = "ibrd_loans") -> None:
    """Register a DataFrame as a temporary SQL view for Spark SQL queries."""
    df.createOrReplaceTempView(view_name)
    logger.info("Registered temp view: '%s' (%d records)", view_name, df.count())


# =============================================================================
# Q1: Loan Processing Time
# =============================================================================
def query_loan_processing_time(
    df: DataFrame,
    spark: SparkSession,
    use_sql: bool = False,
) -> DataFrame:
    """
    Calculate the number of days between loan agreement signing and
    repayment milestones.

    Metrics computed:
      • signing_to_first_repayment_days: Agreement Signing → First Repayment
      • signing_to_last_repayment_days:  Agreement Signing → Last Repayment
      • approval_to_signing_days:        Board Approval → Agreement Signing
      • total_lifecycle_days:            Board Approval → Last Repayment

    Args:
        df: Curated loan DataFrame.
        spark: Active SparkSession.
        use_sql: If True, use Spark SQL; otherwise, DataFrame API.

    Returns:
        DataFrame with loan processing time metrics.
    """
    logger.info("=" * 60)
    logger.info(" Q1: Loan Processing Time Analysis")
    logger.info("=" * 60)

    try:
        if use_sql:
            _register_temp_view(df)
            result = spark.sql("""
                SELECT
                    loan_number,
                    country,
                    country_code,
                    loan_status,
                    loan_type,
                    original_principal_amount,

                    -- Dates
                    board_approval_date,
                    agreement_signing_date,
                    first_repayment_date,
                    last_repayment_date,

                    -- Processing Time Calculations
                    DATEDIFF(agreement_signing_date, board_approval_date)
                        AS approval_to_signing_days,

                    DATEDIFF(first_repayment_date, agreement_signing_date)
                        AS signing_to_first_repayment_days,

                    DATEDIFF(last_repayment_date, agreement_signing_date)
                        AS signing_to_last_repayment_days,

                    DATEDIFF(last_repayment_date, board_approval_date)
                        AS total_lifecycle_days,

                    -- Categorize processing speed
                    CASE
                        WHEN DATEDIFF(agreement_signing_date, board_approval_date) < 30
                            THEN 'Fast (< 30 days)'
                        WHEN DATEDIFF(agreement_signing_date, board_approval_date) < 90
                            THEN 'Normal (30-90 days)'
                        WHEN DATEDIFF(agreement_signing_date, board_approval_date) < 180
                            THEN 'Slow (90-180 days)'
                        ELSE 'Very Slow (> 180 days)'
                    END AS processing_speed_category

                FROM ibrd_loans
                WHERE agreement_signing_date IS NOT NULL
                  AND board_approval_date IS NOT NULL
                ORDER BY total_lifecycle_days DESC
            """)
        else:
            # ── DataFrame API implementation ──
            result = (
                df
                .filter(
                    F.col("agreement_signing_date").isNotNull() &
                    F.col("board_approval_date").isNotNull()
                )
                .withColumn(
                    "approval_to_signing_days",
                    F.datediff(F.col("agreement_signing_date"), F.col("board_approval_date"))
                )
                .withColumn(
                    "signing_to_first_repayment_days",
                    F.datediff(F.col("first_repayment_date"), F.col("agreement_signing_date"))
                )
                .withColumn(
                    "signing_to_last_repayment_days",
                    F.datediff(F.col("last_repayment_date"), F.col("agreement_signing_date"))
                )
                .withColumn(
                    "total_lifecycle_days",
                    F.datediff(F.col("last_repayment_date"), F.col("board_approval_date"))
                )
                .withColumn(
                    "processing_speed_category",
                    F.when(F.col("approval_to_signing_days") < 30, "Fast (< 30 days)")
                     .when(F.col("approval_to_signing_days") < 90, "Normal (30-90 days)")
                     .when(F.col("approval_to_signing_days") < 180, "Slow (90-180 days)")
                     .otherwise("Very Slow (> 180 days)")
                )
                .select(
                    "loan_number", "country", "country_code", "loan_status",
                    "loan_type", "original_principal_amount",
                    "board_approval_date", "agreement_signing_date",
                    "first_repayment_date", "last_repayment_date",
                    "approval_to_signing_days", "signing_to_first_repayment_days",
                    "signing_to_last_repayment_days", "total_lifecycle_days",
                    "processing_speed_category",
                )
                .orderBy(F.desc("total_lifecycle_days"))
            )

        # ── Summary Statistics ──
        summary = result.select(
            F.avg("approval_to_signing_days").alias("avg_approval_to_signing"),
            F.avg("signing_to_first_repayment_days").alias("avg_signing_to_first_repay"),
            F.avg("total_lifecycle_days").alias("avg_total_lifecycle"),
            F.min("approval_to_signing_days").alias("min_approval_to_signing"),
            F.max("approval_to_signing_days").alias("max_approval_to_signing"),
        )

        logger.info("Q1 Results — Loan Processing Time:")
        summary.show(truncate=False)
        logger.info("✅ Q1 complete — %d records analyzed.", result.count())

        return result

    except Exception as e:
        raise AnalyticsError(
            f"Loan processing time query failed: {e}",
            query_name="Q1_PROCESSING_TIME",
            details={"error": str(e)},
        )


# =============================================================================
# Q2: Top 3 Recipients by Loan Amount (with Drop-Off Detection)
# =============================================================================
def query_top_recipients(
    df: DataFrame,
    spark: SparkSession,
    top_n: int = 3,
    use_sql: bool = False,
) -> DataFrame:
    """
    Identify the top N countries by total loan amount and detect any
    sudden year-over-year drop-offs in borrowing.

    Drop-off is flagged when a country's loan amount drops by > 50%
    compared to the previous year.

    Args:
        df: Curated loan DataFrame.
        spark: Active SparkSession.
        top_n: Number of top recipients to return.
        use_sql: If True, use Spark SQL; otherwise, DataFrame API.

    Returns:
        DataFrame with top recipients and drop-off flags.
    """
    logger.info("=" * 60)
    logger.info(" Q2: Top %d Recipients by Loan Amount", top_n)
    logger.info("=" * 60)

    try:
        if use_sql:
            _register_temp_view(df)
            result = spark.sql(f"""
                WITH country_totals AS (
                    SELECT
                        country,
                        country_code,
                        region,
                        ROUND(SUM(original_principal_amount), 2) AS total_loan_amount,
                        COUNT(DISTINCT loan_number) AS total_loans,
                        ROUND(AVG(original_principal_amount), 2) AS avg_loan_amount,
                        ROUND(SUM(cancelled_amount), 2) AS total_cancelled,
                        ROUND(SUM(disbursed_amount), 2) AS total_disbursed,
                        DENSE_RANK() OVER (ORDER BY SUM(original_principal_amount) DESC) AS rank
                    FROM ibrd_loans
                    GROUP BY country, country_code, region
                ),
                yearly_amounts AS (
                    SELECT
                        country,
                        country_code,
                        YEAR(end_of_period) AS loan_year,
                        ROUND(SUM(original_principal_amount), 2) AS yearly_amount,
                        LAG(ROUND(SUM(original_principal_amount), 2))
                            OVER (PARTITION BY country ORDER BY YEAR(end_of_period))
                            AS prev_year_amount
                    FROM ibrd_loans
                    WHERE end_of_period IS NOT NULL
                    GROUP BY country, country_code, YEAR(end_of_period)
                ),
                dropoffs AS (
                    SELECT
                        country,
                        country_code,
                        loan_year,
                        yearly_amount,
                        prev_year_amount,
                        ROUND((yearly_amount - prev_year_amount) / NULLIF(prev_year_amount, 0) * 100, 2)
                            AS yoy_change_pct,
                        CASE
                            WHEN (yearly_amount - prev_year_amount) / NULLIF(prev_year_amount, 0) < -0.50
                            THEN TRUE ELSE FALSE
                        END AS sudden_dropoff
                    FROM yearly_amounts
                    WHERE prev_year_amount IS NOT NULL
                )
                SELECT
                    ct.rank,
                    ct.country,
                    ct.country_code,
                    ct.region,
                    ct.total_loan_amount,
                    ct.total_loans,
                    ct.avg_loan_amount,
                    ct.total_cancelled,
                    ct.total_disbursed,
                    -- Count of sudden drop-off years
                    COALESCE(d.dropoff_count, 0) AS sudden_dropoff_years
                FROM country_totals ct
                LEFT JOIN (
                    SELECT country_code, COUNT(*) AS dropoff_count
                    FROM dropoffs
                    WHERE sudden_dropoff = TRUE
                    GROUP BY country_code
                ) d ON ct.country_code = d.country_code
                WHERE ct.rank <= {top_n}
                ORDER BY ct.rank ASC
            """)
        else:
            # ── DataFrame API: Country Totals ──
            country_totals = (
                df
                .groupBy("country", "country_code", "region")
                .agg(
                    F.round(F.sum("original_principal_amount"), 2).alias("total_loan_amount"),
                    F.countDistinct("loan_number").alias("total_loans"),
                    F.round(F.avg("original_principal_amount"), 2).alias("avg_loan_amount"),
                    F.round(F.sum("cancelled_amount"), 2).alias("total_cancelled"),
                    F.round(F.sum("disbursed_amount"), 2).alias("total_disbursed"),
                )
                .withColumn(
                    "rank",
                    F.dense_rank().over(Window.orderBy(F.desc("total_loan_amount")))
                )
            )

            # ── Year-over-Year Drop-Off Detection ──
            yearly = (
                df
                .filter(F.col("end_of_period").isNotNull())
                .withColumn("loan_year", F.year(F.col("end_of_period")))
                .groupBy("country", "country_code", "loan_year")
                .agg(F.round(F.sum("original_principal_amount"), 2).alias("yearly_amount"))
            )

            year_window = Window.partitionBy("country").orderBy("loan_year")
            yearly = yearly.withColumn(
                "prev_year_amount", F.lag("yearly_amount").over(year_window)
            )
            yearly = yearly.withColumn(
                "yoy_change_pct",
                F.round(
                    (F.col("yearly_amount") - F.col("prev_year_amount"))
                    / F.col("prev_year_amount") * 100, 2
                )
            )
            yearly = yearly.withColumn(
                "sudden_dropoff",
                F.when(F.col("yoy_change_pct") < -50, F.lit(True)).otherwise(F.lit(False))
            )

            # Count drop-off years per country
            dropoff_counts = (
                yearly
                .filter(F.col("sudden_dropoff") == True)
                .groupBy("country_code")
                .agg(F.count("*").alias("sudden_dropoff_years"))
            )

            # Join totals with drop-off counts
            result = (
                country_totals
                .filter(F.col("rank") <= top_n)
                .join(dropoff_counts, "country_code", "left")
                .fillna({"sudden_dropoff_years": 0})
                .orderBy("rank")
            )

        logger.info("Q2 Results — Top %d Recipients:", top_n)
        result.show(truncate=False)
        logger.info("✅ Q2 complete.")

        return result

    except Exception as e:
        raise AnalyticsError(
            f"Top recipients query failed: {e}",
            query_name="Q2_TOP_RECIPIENTS",
            details={"error": str(e)},
        )


# =============================================================================
# Q3: Cancellation Patterns
# =============================================================================
def query_cancellation_patterns(
    df: DataFrame,
    spark: SparkSession,
    min_borrow_history: int = 5,
    use_sql: bool = False,
) -> DataFrame:
    """
    Filter and identify countries with at least one loan cancellation
    among those with sufficient borrowing history.

    Metrics:
      • Total loans and cancelled loans per country
      • Cancellation ratio (cancelled / total)
      • Average cancellation amount
      • Year of most recent cancellation

    Args:
        df: Curated loan DataFrame.
        spark: Active SparkSession.
        min_borrow_history: Minimum number of total loans required.
        use_sql: If True, use Spark SQL; otherwise, DataFrame API.

    Returns:
        DataFrame with cancellation pattern analysis.
    """
    logger.info("=" * 60)
    logger.info(" Q3: Cancellation Patterns (min_history=%d)", min_borrow_history)
    logger.info("=" * 60)

    try:
        if use_sql:
            _register_temp_view(df)
            result = spark.sql(f"""
                WITH country_cancellations AS (
                    SELECT
                        country,
                        country_code,
                        region,

                        -- Loan counts
                        COUNT(DISTINCT loan_number) AS total_loans,
                        COUNT(DISTINCT CASE WHEN cancelled_amount > 0 THEN loan_number END)
                            AS cancelled_loan_count,

                        -- Amounts
                        ROUND(SUM(original_principal_amount), 2) AS total_principal,
                        ROUND(SUM(cancelled_amount), 2) AS total_cancelled_amount,
                        ROUND(AVG(CASE WHEN cancelled_amount > 0 THEN cancelled_amount END), 2)
                            AS avg_cancellation_amount,
                        ROUND(MAX(cancelled_amount), 2) AS max_single_cancellation,

                        -- Ratio
                        ROUND(
                            COUNT(DISTINCT CASE WHEN cancelled_amount > 0 THEN loan_number END) * 1.0
                            / COUNT(DISTINCT loan_number) * 100, 2
                        ) AS cancellation_rate_pct,

                        -- Total cancelled as % of principal
                        ROUND(SUM(cancelled_amount) / NULLIF(SUM(original_principal_amount), 0) * 100, 2)
                            AS cancelled_amount_pct,

                        -- Most recent cancellation year
                        MAX(CASE WHEN cancelled_amount > 0 THEN YEAR(end_of_period) END)
                            AS most_recent_cancellation_year

                    FROM ibrd_loans
                    GROUP BY country, country_code, region
                    HAVING COUNT(DISTINCT loan_number) >= {min_borrow_history}
                )
                SELECT *
                FROM country_cancellations
                WHERE cancelled_loan_count >= 1
                ORDER BY cancellation_rate_pct DESC, total_cancelled_amount DESC
            """)
        else:
            # ── DataFrame API ──
            result = (
                df
                .withColumn(
                    "is_cancelled_flag",
                    F.when(F.col("cancelled_amount") > 0, F.lit(1)).otherwise(F.lit(0))
                )
                .groupBy("country", "country_code", "region")
                .agg(
                    F.countDistinct("loan_number").alias("total_loans"),
                    F.sum("is_cancelled_flag").alias("cancelled_loan_count"),
                    F.round(F.sum("original_principal_amount"), 2).alias("total_principal"),
                    F.round(F.sum("cancelled_amount"), 2).alias("total_cancelled_amount"),
                    F.round(
                        F.avg(
                            F.when(F.col("cancelled_amount") > 0, F.col("cancelled_amount"))
                        ), 2
                    ).alias("avg_cancellation_amount"),
                    F.round(F.max("cancelled_amount"), 2).alias("max_single_cancellation"),
                    F.max(
                        F.when(
                            F.col("cancelled_amount") > 0,
                            F.year(F.col("end_of_period"))
                        )
                    ).alias("most_recent_cancellation_year"),
                )
                .filter(F.col("total_loans") >= min_borrow_history)
                .filter(F.col("cancelled_loan_count") >= 1)
                .withColumn(
                    "cancellation_rate_pct",
                    F.round(F.col("cancelled_loan_count") / F.col("total_loans") * 100, 2)
                )
                .withColumn(
                    "cancelled_amount_pct",
                    F.round(
                        F.col("total_cancelled_amount") / F.col("total_principal") * 100, 2
                    )
                )
                .orderBy(F.desc("cancellation_rate_pct"), F.desc("total_cancelled_amount"))
            )

        logger.info("Q3 Results — Cancellation Patterns:")
        result.show(20, truncate=False)
        logger.info("✅ Q3 complete — %d countries with cancellations.", result.count())

        return result

    except Exception as e:
        raise AnalyticsError(
            f"Cancellation patterns query failed: {e}",
            query_name="Q3_CANCELLATION_PATTERNS",
            details={"error": str(e)},
        )


# =============================================================================
# Q4: Average Repayment Period by Country
# =============================================================================
def query_average_repayment(
    df: DataFrame,
    spark: SparkSession,
    use_sql: bool = False,
) -> DataFrame:
    """
    Calculate the average repayment period grouped by country.

    Repayment period = days between first_repayment_date and last_repayment_date.

    Metrics:
      • Average repayment period (days and years)
      • Median repayment period
      • Shortest and longest repayment periods
      • Number of loans with valid repayment data

    Args:
        df: Curated loan DataFrame.
        spark: Active SparkSession.
        use_sql: If True, use Spark SQL; otherwise, DataFrame API.

    Returns:
        DataFrame with average repayment per country.
    """
    logger.info("=" * 60)
    logger.info(" Q4: Average Repayment Period by Country")
    logger.info("=" * 60)

    try:
        if use_sql:
            _register_temp_view(df)
            result = spark.sql("""
                WITH repayment_data AS (
                    SELECT
                        country,
                        country_code,
                        region,
                        loan_number,
                        first_repayment_date,
                        last_repayment_date,
                        DATEDIFF(last_repayment_date, first_repayment_date) AS repayment_days
                    FROM ibrd_loans
                    WHERE first_repayment_date IS NOT NULL
                      AND last_repayment_date IS NOT NULL
                      AND last_repayment_date > first_repayment_date
                )
                SELECT
                    country,
                    country_code,
                    region,

                    -- Count
                    COUNT(DISTINCT loan_number) AS loans_with_repayment,

                    -- Average
                    ROUND(AVG(repayment_days), 0) AS avg_repayment_days,
                    ROUND(AVG(repayment_days) / 365.25, 1) AS avg_repayment_years,

                    -- Min / Max
                    MIN(repayment_days) AS min_repayment_days,
                    MAX(repayment_days) AS max_repayment_days,

                    -- Standard deviation
                    ROUND(STDDEV(repayment_days), 0) AS stddev_repayment_days,

                    -- Categorize
                    CASE
                        WHEN AVG(repayment_days) < 1825 THEN 'Short (<5 years)'
                        WHEN AVG(repayment_days) < 3650 THEN 'Medium (5-10 years)'
                        WHEN AVG(repayment_days) < 7300 THEN 'Long (10-20 years)'
                        ELSE 'Very Long (>20 years)'
                    END AS repayment_category

                FROM repayment_data
                GROUP BY country, country_code, region
                ORDER BY avg_repayment_days DESC
            """)
        else:
            # ── DataFrame API ──
            repayment_df = (
                df
                .filter(
                    F.col("first_repayment_date").isNotNull() &
                    F.col("last_repayment_date").isNotNull() &
                    (F.col("last_repayment_date") > F.col("first_repayment_date"))
                )
                .withColumn(
                    "repayment_days",
                    F.datediff(F.col("last_repayment_date"), F.col("first_repayment_date"))
                )
            )

            result = (
                repayment_df
                .groupBy("country", "country_code", "region")
                .agg(
                    F.countDistinct("loan_number").alias("loans_with_repayment"),
                    F.round(F.avg("repayment_days"), 0).alias("avg_repayment_days"),
                    F.round(F.avg("repayment_days") / 365.25, 1).alias("avg_repayment_years"),
                    F.min("repayment_days").alias("min_repayment_days"),
                    F.max("repayment_days").alias("max_repayment_days"),
                    F.round(F.stddev("repayment_days"), 0).alias("stddev_repayment_days"),
                )
                .withColumn(
                    "repayment_category",
                    F.when(F.col("avg_repayment_days") < 1825, "Short (<5 years)")
                     .when(F.col("avg_repayment_days") < 3650, "Medium (5-10 years)")
                     .when(F.col("avg_repayment_days") < 7300, "Long (10-20 years)")
                     .otherwise("Very Long (>20 years)")
                )
                .orderBy(F.desc("avg_repayment_days"))
            )

        logger.info("Q4 Results — Average Repayment Period:")
        result.show(20, truncate=False)
        logger.info("✅ Q4 complete — %d countries analyzed.", result.count())

        return result

    except Exception as e:
        raise AnalyticsError(
            f"Average repayment query failed: {e}",
            query_name="Q4_AVG_REPAYMENT",
            details={"error": str(e)},
        )


# =============================================================================
# Analytics Orchestrator — Run All Business Queries
# =============================================================================
def run_all_business_queries(
    spark: SparkSession = None,
    curated_path: str = "./data/curated",
    output_path: str = "./data/analytics",
    use_sql: bool = False,
) -> dict:
    """
    Execute all business queries against the CURATED dataset and persist results.

    Args:
        spark: SparkSession (created if None).
        curated_path: Path to CURATED layer data.
        output_path: Output path for analytics results.
        use_sql: If True, use Spark SQL; otherwise, DataFrame API.

    Returns:
        Dictionary mapping query names to result DataFrames.
    """
    if spark is None:
        spark = get_spark_session()

    logger.info("=" * 70)
    logger.info(" BUSINESS ANALYTICS — Running All Queries")
    logger.info("=" * 70)

    try:
        # ── Read CURATED Data ──
        curated_input = os.path.join(curated_path, "ibrd_loans_curated")
        df = spark.read.parquet(curated_input)
        logger.info("Loaded %d records from CURATED layer.", df.count())

        # ── Cache for repeated analytics ──
        df.cache()
        logger.info("CURATED DataFrame cached in memory.")

        results = {}

        # ── Q1: Loan Processing Time ──
        results["loan_processing_time"] = query_loan_processing_time(df, spark, use_sql)
        results["loan_processing_time"].write.mode("overwrite").parquet(
            os.path.join(output_path, "q1_loan_processing_time")
        )

        # ── Q2: Top 3 Recipients ──
        results["top_recipients"] = query_top_recipients(df, spark, top_n=3, use_sql=use_sql)
        results["top_recipients"].write.mode("overwrite").parquet(
            os.path.join(output_path, "q2_top_recipients")
        )

        # ── Q3: Cancellation Patterns ──
        results["cancellation_patterns"] = query_cancellation_patterns(
            df, spark, min_borrow_history=5, use_sql=use_sql
        )
        results["cancellation_patterns"].write.mode("overwrite").parquet(
            os.path.join(output_path, "q3_cancellation_patterns")
        )

        # ── Q4: Average Repayment ──
        results["avg_repayment"] = query_average_repayment(df, spark, use_sql)
        results["avg_repayment"].write.mode("overwrite").parquet(
            os.path.join(output_path, "q4_avg_repayment")
        )

        # ── Unpersist cache ──
        df.unpersist()

        logger.info("=" * 70)
        logger.info(" ✅ ALL BUSINESS QUERIES COMPLETE")
        logger.info(" Results saved to: %s", output_path)
        logger.info("=" * 70)

        return results

    except AnalyticsError:
        raise
    except Exception as e:
        raise AnalyticsError(
            f"Business analytics orchestration failed: {e}",
            query_name="ALL_QUERIES",
            details={"error": str(e)},
        )


# =============================================================================
# Standalone Execution
# =============================================================================
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="IBRD Business Analytics Queries")
    parser.add_argument("--curated-path", default="./data/curated")
    parser.add_argument("--output-path", default="./data/analytics")
    parser.add_argument("--use-sql", action="store_true", help="Use Spark SQL instead of DataFrame API")
    parser.add_argument("--query", default="all", choices=["all", "q1", "q2", "q3", "q4"])
    args = parser.parse_args()

    spark = get_spark_session()
    try:
        if args.query == "all":
            results = run_all_business_queries(
                spark=spark,
                curated_path=args.curated_path,
                output_path=args.output_path,
                use_sql=args.use_sql,
            )
        else:
            # Run individual query
            curated_input = os.path.join(args.curated_path, "ibrd_loans_curated")
            df = spark.read.parquet(curated_input)

            if args.query == "q1":
                result = query_loan_processing_time(df, spark, args.use_sql)
            elif args.query == "q2":
                result = query_top_recipients(df, spark, 3, args.use_sql)
            elif args.query == "q3":
                result = query_cancellation_patterns(df, spark, 5, args.use_sql)
            elif args.query == "q4":
                result = query_average_repayment(df, spark, args.use_sql)

            result.show(20, truncate=False)

    except AnalyticsError as e:
        logger.error("Business analytics FAILED: %s", e)
        sys.exit(1)
    finally:
        spark.stop()
