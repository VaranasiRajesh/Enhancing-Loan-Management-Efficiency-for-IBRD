"""
=============================================================================
 IBRD Loan Pipeline — Unit Tests: Transformation Module
=============================================================================
 Tests for raw_to_stg.py and stg_to_curated.py transformation logic.
=============================================================================
"""

import os
import sys
import pytest

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, DateType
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
        .appName("IBRD_Test_Transformation")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def sample_raw_df(spark):
    """Create a sample DataFrame simulating RAW layer data."""
    data = [
        ("IBRD0001", "India", "IN", "SAR", 50000000.0, 0.0, "Fully Repaid", 3.5,
         "2020-01-15", "2020-03-01", "2022-01-01", "2030-01-01", "2021-06-01T10:00:00"),
        ("IBRD0002", "Brazil", "BR", "LCR", 75000000.0, 5000000.0, "Repaying", 4.2,
         "2019-06-10", "2019-08-20", "2021-06-01", "2029-06-01", "2021-06-01T10:00:00"),
        ("IBRD0003", "China", "CN", "EAP", 100000000.0, 0.0, "Fully Repaid", 2.8,
         "2018-01-05", "2018-04-15", "2020-01-01", "2028-01-01", "2021-06-01T10:00:00"),
        # Duplicate of IBRD0001
        ("IBRD0001", "India", "IN", "SAR", 50000000.0, 0.0, "Fully Repaid", 3.5,
         "2020-01-15", "2020-03-01", "2022-01-01", "2030-01-01", "2021-06-02T10:00:00"),
        # Bad record (null loan_number and country)
        (None, None, None, None, None, None, None, None,
         None, None, None, None, "2021-06-01T10:00:00"),
    ]

    schema = StructType([
        StructField("loan_number", StringType(), True),
        StructField("country", StringType(), True),
        StructField("country_code", StringType(), True),
        StructField("region", StringType(), True),
        StructField("original_principal_amount", DoubleType(), True),
        StructField("cancelled_amount", DoubleType(), True),
        StructField("loan_status", StringType(), True),
        StructField("interest_rate", DoubleType(), True),
        StructField("board_approval_date", StringType(), True),
        StructField("agreement_signing_date", StringType(), True),
        StructField("first_repayment_date", StringType(), True),
        StructField("last_repayment_date", StringType(), True),
        StructField("_ingestion_timestamp", StringType(), True),
    ])

    return spark.createDataFrame(data, schema)


# =============================================================================
# Tests — Column Standardization
# =============================================================================
class TestColumnStandardization:
    """Tests for column name normalization."""

    def test_rename_with_spaces(self, spark):
        """Columns with spaces should be converted to snake_case."""
        from transformation.raw_to_stg import standardize_column_names

        data = [("IBRD0001", "India", 50000000.0)]
        df = spark.createDataFrame(data, ["Loan Number", "Country", "Original Principal Amount"])

        result = standardize_column_names(df)
        assert "loan_number" in result.columns
        assert "country" in result.columns
        assert "original_principal_amount" in result.columns

    def test_already_clean_names_unchanged(self, spark):
        """Already snake_case columns should not be modified."""
        from transformation.raw_to_stg import standardize_column_names

        data = [("IBRD0001", "India")]
        df = spark.createDataFrame(data, ["loan_number", "country"])

        result = standardize_column_names(df)
        assert set(result.columns) == {"loan_number", "country"}


# =============================================================================
# Tests — Bad Record Quarantine
# =============================================================================
class TestBadRecordDetection:
    """Tests for bad record detection and removal."""

    def test_bad_records_removed(self, spark, sample_raw_df):
        """Records with all-null critical columns should be removed."""
        from transformation.raw_to_stg import detect_and_quarantine_bad_records

        result = detect_and_quarantine_bad_records(
            sample_raw_df,
            critical_columns=["loan_number", "country", "original_principal_amount"],
        )
        # The bad record (all nulls) should be removed
        assert result.count() == 4, f"Expected 4 records after quarantine, got {result.count()}"

    def test_good_records_preserved(self, spark, sample_raw_df):
        """Valid records should not be affected by quarantine."""
        from transformation.raw_to_stg import detect_and_quarantine_bad_records

        result = detect_and_quarantine_bad_records(
            sample_raw_df,
            critical_columns=["loan_number", "country"],
        )
        loan_numbers = [row["loan_number"] for row in result.select("loan_number").collect()]
        assert "IBRD0001" in loan_numbers
        assert "IBRD0002" in loan_numbers
        assert "IBRD0003" in loan_numbers


# =============================================================================
# Tests — Missing Value Handling
# =============================================================================
class TestMissingValueHandling:
    """Tests for null/missing value handling."""

    def test_monetary_nulls_filled_with_zero(self, spark):
        """Null monetary values should be filled with 0.0."""
        from transformation.raw_to_stg import handle_missing_values

        data = [("IBRD0001", None, 50000000.0), ("IBRD0002", 5000.0, None)]
        df = spark.createDataFrame(data, ["loan_number", "cancelled_amount", "disbursed_amount"])

        result = handle_missing_values(df)
        row1 = result.filter(F.col("loan_number") == "IBRD0001").first()
        row2 = result.filter(F.col("loan_number") == "IBRD0002").first()

        assert row1["cancelled_amount"] == 0.0
        assert row2["disbursed_amount"] == 0.0

    def test_country_nulls_filled_with_unknown(self, spark):
        """Null country fields should be filled with 'UNKNOWN'."""
        from transformation.raw_to_stg import handle_missing_values

        data = [("IBRD0001", None, None)]
        df = spark.createDataFrame(data, ["loan_number", "country", "country_code"])

        result = handle_missing_values(df)
        row = result.first()
        assert row["country"] == "UNKNOWN"
        assert row["country_code"] == "UNKNOWN"


# =============================================================================
# Tests — Deduplication
# =============================================================================
class TestDeduplication:
    """Tests for record deduplication logic."""

    def test_duplicates_removed(self, spark, sample_raw_df):
        """Duplicate records based on composite key should be removed."""
        from transformation.raw_to_stg import deduplicate_records

        # Remove the bad record first
        clean_df = sample_raw_df.filter(F.col("loan_number").isNotNull())
        result = deduplicate_records(clean_df, dedup_columns=["loan_number"])

        # IBRD0001 appears twice, so after dedup should be 3
        assert result.count() == 3, f"Expected 3 after dedup, got {result.count()}"

    def test_latest_record_kept(self, spark, sample_raw_df):
        """The most recently ingested duplicate should be retained."""
        from transformation.raw_to_stg import deduplicate_records

        clean_df = sample_raw_df.filter(F.col("loan_number").isNotNull())
        result = deduplicate_records(clean_df, dedup_columns=["loan_number"])

        india_row = result.filter(F.col("loan_number") == "IBRD0001").first()
        # The second (later) IBRD0001 has timestamp 2021-06-02
        assert "2021-06-02" in india_row["_ingestion_timestamp"]


# =============================================================================
# Tests — Derived Columns (Curated Layer)
# =============================================================================
class TestDerivedColumns:
    """Tests for derived column computation."""

    def test_cancellation_ratio_computed(self, spark):
        """Cancellation ratio should be calculated correctly."""
        from transformation.stg_to_curated import compute_derived_columns

        data = [("IBRD0001", 100000000.0, 25000000.0)]
        df = spark.createDataFrame(
            data, ["loan_number", "original_principal_amount", "cancelled_amount"]
        )

        result = compute_derived_columns(df)
        row = result.first()
        assert abs(row["cancellation_ratio"] - 0.25) < 0.001

    def test_is_cancelled_flag(self, spark):
        """is_cancelled should be True when cancelled_amount > 0."""
        from transformation.stg_to_curated import compute_derived_columns

        data = [
            ("IBRD0001", 100000000.0, 0.0),
            ("IBRD0002", 100000000.0, 5000000.0),
        ]
        df = spark.createDataFrame(
            data, ["loan_number", "original_principal_amount", "cancelled_amount"]
        )

        result = compute_derived_columns(df)
        not_cancelled = result.filter(F.col("loan_number") == "IBRD0001").first()
        cancelled = result.filter(F.col("loan_number") == "IBRD0002").first()

        assert not_cancelled["is_cancelled"] == False
        assert cancelled["is_cancelled"] == True
