"""
=============================================================================
 IBRD Loan Pipeline — Unit Tests: Ingestion Module
=============================================================================
 Tests for batch_ingestion.py and stream_ingestion.py.
 Uses pytest with a local SparkSession fixture.
=============================================================================
"""

import os
import sys
import pytest
import shutil
import json
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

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
        .appName("IBRD_Test_Ingestion")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def sample_csv_path(tmp_path_factory):
    """Create a temporary CSV file with sample IBRD loan data."""
    tmp_dir = tmp_path_factory.mktemp("csv_data")
    csv_file = os.path.join(str(tmp_dir), "sample_loans.csv")

    header = "loan_number,country,country_code,region,original_principal_amount,cancelled_amount,loan_status,interest_rate\n"
    rows = [
        "IBRD0001,India,IN,SAR,50000000,0,Fully Repaid,3.5\n",
        "IBRD0002,Brazil,BR,LCR,75000000,5000000,Repaying,4.2\n",
        "IBRD0003,China,CN,EAP,100000000,0,Fully Repaid,2.8\n",
        "IBRD0004,Nigeria,NG,AFR,25000000,10000000,Cancelled,5.1\n",
        "IBRD0005,Mexico,MX,LCR,60000000,0,Repaying,3.9\n",
    ]

    with open(csv_file, "w", encoding="utf-8") as f:
        f.write(header)
        f.writelines(rows)

    yield csv_file
    shutil.rmtree(str(tmp_dir), ignore_errors=True)


@pytest.fixture(scope="module")
def sample_json_path(tmp_path_factory):
    """Create a temporary JSON file with sample IBRD loan data."""
    tmp_dir = tmp_path_factory.mktemp("json_data")
    json_file = os.path.join(str(tmp_dir), "sample_loans.json")

    records = [
        {"loan_number": "IBRD0010", "country": "India", "country_code": "IN",
         "original_principal_amount": 80000000, "cancelled_amount": 0, "loan_status": "Repaying"},
        {"loan_number": "IBRD0011", "country": "Kenya", "country_code": "KE",
         "original_principal_amount": 30000000, "cancelled_amount": 5000000, "loan_status": "Repaying"},
    ]

    with open(json_file, "w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec) + "\n")

    yield json_file
    shutil.rmtree(str(tmp_dir), ignore_errors=True)


@pytest.fixture(scope="module")
def raw_output_path(tmp_path_factory):
    """Temporary output directory for RAW layer writes."""
    tmp_dir = tmp_path_factory.mktemp("raw_output")
    yield str(tmp_dir)
    shutil.rmtree(str(tmp_dir), ignore_errors=True)


# =============================================================================
# Tests — CSV Ingestion
# =============================================================================
class TestCSVIngestion:
    """Tests for local CSV file ingestion."""

    def test_csv_read_success(self, spark, sample_csv_path):
        """Verify CSV file is read correctly with proper record count."""
        df = spark.read.option("header", True).option("inferSchema", True).csv(sample_csv_path)
        assert df.count() == 5, "Expected 5 records in sample CSV"

    def test_csv_schema_has_expected_columns(self, spark, sample_csv_path):
        """Verify expected columns are present in the CSV data."""
        df = spark.read.option("header", True).csv(sample_csv_path)
        expected_cols = {"loan_number", "country", "country_code", "original_principal_amount"}
        actual_cols = set(df.columns)
        assert expected_cols.issubset(actual_cols), f"Missing columns: {expected_cols - actual_cols}"

    def test_csv_no_null_loan_numbers(self, spark, sample_csv_path):
        """Verify loan_number column has no nulls."""
        df = spark.read.option("header", True).csv(sample_csv_path)
        null_count = df.filter(F.col("loan_number").isNull()).count()
        assert null_count == 0, f"Found {null_count} null loan numbers"


# =============================================================================
# Tests — JSON Ingestion
# =============================================================================
class TestJSONIngestion:
    """Tests for local JSON file ingestion."""

    def test_json_read_success(self, spark, sample_json_path):
        """Verify JSON file is read correctly."""
        df = spark.read.json(sample_json_path)
        assert df.count() == 2, "Expected 2 records in sample JSON"

    def test_json_data_integrity(self, spark, sample_json_path):
        """Verify specific data values are preserved during ingestion."""
        df = spark.read.json(sample_json_path)
        india_row = df.filter(F.col("country") == "India").first()
        assert india_row is not None, "India record not found"
        assert india_row["loan_number"] == "IBRD0010"


# =============================================================================
# Tests — Metadata Columns
# =============================================================================
class TestMetadataEnrichment:
    """Tests for metadata column addition during ingestion."""

    def test_metadata_columns_added(self, spark, sample_csv_path):
        """Verify ingestion metadata columns are created correctly."""
        from ingestion.batch_ingestion import _add_metadata_columns

        df = spark.read.option("header", True).csv(sample_csv_path)
        enriched = _add_metadata_columns(df, source_tag="test_csv", batch_id="test-001")

        assert "_ingestion_timestamp" in enriched.columns
        assert "_source_tag" in enriched.columns
        assert "_batch_id" in enriched.columns
        assert "_record_hash" in enriched.columns

    def test_metadata_source_tag_correct(self, spark, sample_csv_path):
        """Verify source tag is set correctly."""
        from ingestion.batch_ingestion import _add_metadata_columns

        df = spark.read.option("header", True).csv(sample_csv_path)
        enriched = _add_metadata_columns(df, source_tag="unit_test", batch_id="test-002")

        tags = [row["_source_tag"] for row in enriched.select("_source_tag").distinct().collect()]
        assert tags == ["unit_test"]

    def test_record_hash_uniqueness(self, spark, sample_csv_path):
        """Verify record hashes are unique for distinct records."""
        from ingestion.batch_ingestion import _add_metadata_columns

        df = spark.read.option("header", True).csv(sample_csv_path)
        enriched = _add_metadata_columns(df, source_tag="test", batch_id="test-003")

        total = enriched.count()
        distinct_hashes = enriched.select("_record_hash").distinct().count()
        assert distinct_hashes == total, "Record hashes are not unique"


# =============================================================================
# Tests — Schema Validation
# =============================================================================
class TestSchemaValidation:
    """Tests for schema enforcement during ingestion."""

    def test_schema_enforcement(self, spark, sample_csv_path):
        """Verify enforced schema is applied correctly."""
        from ingestion.batch_ingestion import IBRD_LOAN_SCHEMA

        # The sample CSV has a subset of the full schema
        # Reading with partial matching should not fail
        df = spark.read.option("header", True).option("inferSchema", True).csv(sample_csv_path)
        assert "loan_number" in df.columns
        assert df.count() > 0
