"""
=============================================================================
 IBRD Loan Pipeline — Unit Tests: Business Queries Module
=============================================================================
 Tests for business_queries.py analytics functions.
=============================================================================
"""

import os
import sys
import pytest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, DateType, BooleanType, IntegerType
)

# ── Add parent to path ──
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


# =============================================================================
# Fixtures
# =============================================================================
@pytest.fixture(scope="module")
def spark():
    """Create a local SparkSession for testing."""
    session = (
        SparkSession.builder
        .appName("IBRD_Test_BusinessQueries")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def curated_df(spark):
    """Create a sample CURATED DataFrame for business query testing."""
    data = [
        ("IBRD0001", "India", "IN", "SAR", "Fully Repaid", "Pool",
         50000000.0, 0.0, 40000000.0, 50000000.0, 3.5,
         "2020-01-15", "2020-03-01", "2022-01-01", "2030-01-01", "2021-06-30", 2021),
        ("IBRD0002", "India", "IN", "SAR", "Repaying", "Pool",
         75000000.0, 5000000.0, 60000000.0, 35000000.0, 4.2,
         "2019-06-10", "2019-08-20", "2021-06-01", "2029-06-01", "2021-06-30", 2021),
        ("IBRD0003", "Brazil", "BR", "LCR", "Fully Repaid", "Pool",
         100000000.0, 0.0, 90000000.0, 100000000.0, 2.8,
         "2018-01-05", "2018-04-15", "2020-01-01", "2028-01-01", "2021-06-30", 2021),
        ("IBRD0004", "Brazil", "BR", "LCR", "Cancelled", "Pool",
         25000000.0, 25000000.0, 0.0, 0.0, 5.1,
         "2017-03-15", "2017-06-01", None, None, "2021-06-30", 2021),
        ("IBRD0005", "China", "CN", "EAP", "Repaying", "Pool",
         200000000.0, 10000000.0, 150000000.0, 80000000.0, 3.0,
         "2016-01-10", "2016-05-20", "2018-01-01", "2036-01-01", "2021-06-30", 2021),
        ("IBRD0006", "Mexico", "MX", "LCR", "Fully Repaid", "Fixed",
         80000000.0, 0.0, 80000000.0, 80000000.0, 3.7,
         "2015-02-20", "2015-06-10", "2017-01-01", "2025-01-01", "2021-06-30", 2021),
        ("IBRD0007", "Nigeria", "NG", "AFR", "Repaying", "Pool",
         30000000.0, 2000000.0, 25000000.0, 10000000.0, 4.8,
         "2019-09-01", "2019-11-15", "2021-09-01", "2031-09-01", "2021-06-30", 2021),
        ("IBRD0008", "China", "CN", "EAP", "Fully Repaid", "Pool",
         150000000.0, 0.0, 140000000.0, 150000000.0, 2.5,
         "2014-07-01", "2014-10-15", "2016-07-01", "2024-07-01", "2021-06-30", 2021),
    ]

    schema = StructType([
        StructField("loan_number", StringType(), True),
        StructField("country", StringType(), True),
        StructField("country_code", StringType(), True),
        StructField("region", StringType(), True),
        StructField("loan_status", StringType(), True),
        StructField("loan_type", StringType(), True),
        StructField("original_principal_amount", DoubleType(), True),
        StructField("cancelled_amount", DoubleType(), True),
        StructField("disbursed_amount", DoubleType(), True),
        StructField("repaid_to_ibrd", DoubleType(), True),
        StructField("interest_rate", DoubleType(), True),
        StructField("board_approval_date", StringType(), True),
        StructField("agreement_signing_date", StringType(), True),
        StructField("first_repayment_date", StringType(), True),
        StructField("last_repayment_date", StringType(), True),
        StructField("end_of_period", StringType(), True),
        StructField("fiscal_year", IntegerType(), True),
    ])

    df = spark.createDataFrame(data, schema)

    # Cast date strings to DateType
    for date_col in ["board_approval_date", "agreement_signing_date",
                     "first_repayment_date", "last_repayment_date", "end_of_period"]:
        df = df.withColumn(date_col, F.to_date(F.col(date_col), "yyyy-MM-dd"))

    return df


# =============================================================================
# Tests — Q1: Loan Processing Time
# =============================================================================
class TestLoanProcessingTime:
    """Tests for Q1: Loan Processing Time queries."""

    def test_processing_time_calculated(self, curated_df, spark):
        """Verify approval-to-signing days are computed correctly."""
        from analytics.business_queries import query_loan_processing_time

        result = query_loan_processing_time(curated_df, spark, use_sql=False)
        assert result.count() > 0

        # Check that processing time columns exist
        assert "approval_to_signing_days" in result.columns
        assert "processing_speed_category" in result.columns

    def test_processing_time_is_positive(self, curated_df, spark):
        """Processing time should be positive (signing after approval)."""
        from analytics.business_queries import query_loan_processing_time

        result = query_loan_processing_time(curated_df, spark, use_sql=False)
        negative_count = result.filter(F.col("approval_to_signing_days") < 0).count()
        assert negative_count == 0, "Found negative processing times"

    def test_sql_and_df_consistent(self, curated_df, spark):
        """Spark SQL and DataFrame API should produce same record count."""
        from analytics.business_queries import query_loan_processing_time

        df_result = query_loan_processing_time(curated_df, spark, use_sql=False)
        sql_result = query_loan_processing_time(curated_df, spark, use_sql=True)

        assert df_result.count() == sql_result.count()


# =============================================================================
# Tests — Q2: Top 3 Recipients
# =============================================================================
class TestTopRecipients:
    """Tests for Q2: Top N Recipients queries."""

    def test_top_3_returned(self, curated_df, spark):
        """Exactly 3 (or fewer if data is limited) recipients returned."""
        from analytics.business_queries import query_top_recipients

        result = query_top_recipients(curated_df, spark, top_n=3, use_sql=False)
        assert result.count() <= 3

    def test_china_is_top_recipient(self, curated_df, spark):
        """China should be among top recipients (highest total amount)."""
        from analytics.business_queries import query_top_recipients

        result = query_top_recipients(curated_df, spark, top_n=3, use_sql=False)
        countries = [row["country"] for row in result.select("country").collect()]
        assert "China" in countries, f"Expected China in top 3, got {countries}"

    def test_dropoff_column_exists(self, curated_df, spark):
        """Drop-off detection column should be present."""
        from analytics.business_queries import query_top_recipients

        result = query_top_recipients(curated_df, spark, top_n=3, use_sql=False)
        assert "sudden_dropoff_years" in result.columns


# =============================================================================
# Tests — Q3: Cancellation Patterns
# =============================================================================
class TestCancellationPatterns:
    """Tests for Q3: Cancellation Pattern queries."""

    def test_countries_with_cancellations_found(self, curated_df, spark):
        """At least one country with cancellation should be returned."""
        from analytics.business_queries import query_cancellation_patterns

        result = query_cancellation_patterns(curated_df, spark, min_borrow_history=1, use_sql=False)
        assert result.count() > 0

    def test_cancellation_rate_in_range(self, curated_df, spark):
        """Cancellation rate should be between 0 and 100."""
        from analytics.business_queries import query_cancellation_patterns

        result = query_cancellation_patterns(curated_df, spark, min_borrow_history=1, use_sql=False)
        out_of_range = result.filter(
            (F.col("cancellation_rate_pct") < 0) | (F.col("cancellation_rate_pct") > 100)
        ).count()
        assert out_of_range == 0


# =============================================================================
# Tests — Q4: Average Repayment Period
# =============================================================================
class TestAverageRepayment:
    """Tests for Q4: Average Repayment Period queries."""

    def test_repayment_calculated(self, curated_df, spark):
        """Verify average repayment days are calculated for countries."""
        from analytics.business_queries import query_average_repayment

        result = query_average_repayment(curated_df, spark, use_sql=False)
        assert result.count() > 0
        assert "avg_repayment_days" in result.columns
        assert "avg_repayment_years" in result.columns

    def test_repayment_category_assigned(self, curated_df, spark):
        """Each country should have a repayment category."""
        from analytics.business_queries import query_average_repayment

        result = query_average_repayment(curated_df, spark, use_sql=False)
        null_categories = result.filter(F.col("repayment_category").isNull()).count()
        assert null_categories == 0
