"""
=============================================================================
 IBRD Loan Pipeline — Phase 1: Spark Structured Streaming Ingestion
=============================================================================
 Ingests real-time loan data using Spark Structured Streaming from:

   1. GitHub repository (https://github.com/akgeoinsys/finance-ibrd)
      — Polled as a file-based stream (JSON files)
   2. Socket / Kafka sources (extensible connectors)

 Data flows into the RAW layer with exactly-once semantics via
 checkpoint-based offset tracking.

 Enterprise features:
   • Watermarking for late-arriving data
   • Configurable trigger intervals (micro-batch / continuous)
   • Schema enforcement on incoming stream
   • Graceful shutdown with checkpoint recovery
=============================================================================
"""

import os
import sys
import logging
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

# ── Internal imports ──
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from utils.spark_session import get_spark_session
from utils.logger import setup_logger
from utils.exceptions import StreamIngestionError

logger = setup_logger(name="stream_ingestion", level="INFO")


# =============================================================================
# Expected Schema for Streaming Loan Data
# =============================================================================
STREAM_LOAN_SCHEMA = StructType([
    StructField("loan_number",              StringType(),  True),
    StructField("region",                   StringType(),  True),
    StructField("country_code",             StringType(),  True),
    StructField("country",                  StringType(),  True),
    StructField("borrower",                 StringType(),  True),
    StructField("guarantor",               StringType(),  True),
    StructField("loan_type",               StringType(),  True),
    StructField("loan_status",             StringType(),  True),
    StructField("interest_rate",           DoubleType(),  True),
    StructField("project_id",             StringType(),  True),
    StructField("project_name",           StringType(),  True),
    StructField("original_principal_amount", DoubleType(), True),
    StructField("cancelled_amount",        DoubleType(),  True),
    StructField("undisbursed_amount",      DoubleType(),  True),
    StructField("disbursed_amount",        DoubleType(),  True),
    StructField("repaid_to_ibrd",          DoubleType(),  True),
    StructField("due_to_ibrd",             DoubleType(),  True),
    StructField("borrowers_obligation",    DoubleType(),  True),
    StructField("first_repayment_date",    StringType(),  True),
    StructField("last_repayment_date",     StringType(),  True),
    StructField("agreement_signing_date",  StringType(),  True),
    StructField("board_approval_date",     StringType(),  True),
    StructField("effective_date_most_recent", StringType(), True),
    StructField("closed_date_most_recent", StringType(),  True),
    StructField("end_of_period",           StringType(),  True),
])


# =============================================================================
# 1. File-Based Structured Streaming (GitHub / ADLS / S3)
# =============================================================================
def stream_from_file_source(
    spark: SparkSession,
    input_path: str,
    output_path: str,
    checkpoint_path: str,
    file_format: str = "json",
    trigger_interval: str = "30 seconds",
    watermark_column: str = "end_of_period",
    watermark_delay: str = "10 minutes",
) -> None:
    """
    Start a file-based Structured Streaming job that monitors a directory
    for new JSON/CSV files and writes them to the RAW layer.

    This is designed for the GitHub data source where new loan files appear
    periodically in a monitored directory.

    Args:
        spark: Active SparkSession.
        input_path: Directory to monitor for new files (local/ADLS/S3).
        output_path: RAW layer path for streaming output.
        checkpoint_path: Path for checkpoint metadata (exactly-once).
        file_format: 'json' or 'csv'.
        trigger_interval: Micro-batch trigger interval (e.g., '30 seconds').
        watermark_column: Column for watermark-based late data handling.
        watermark_delay: Maximum allowed lateness (e.g., '10 minutes').

    Raises:
        StreamIngestionError: On stream initialization or processing error.
    """
    logger.info("=" * 70)
    logger.info(" STRUCTURED STREAMING — File Source")
    logger.info(" Input:  %s", input_path)
    logger.info(" Output: %s", output_path)
    logger.info(" Trigger: %s | Watermark: %s (%s)", trigger_interval, watermark_column, watermark_delay)
    logger.info("=" * 70)

    try:
        # ── Build Streaming Reader ──
        reader = (
            spark.readStream
            .schema(STREAM_LOAN_SCHEMA)
            .option("maxFilesPerTrigger", 10)        # Throttle: max 10 files/batch
            .option("cleanSource", "archive")        # Move processed files
            .option("sourceArchiveDir", os.path.join(input_path, "_archive"))
        )

        if file_format == "json":
            stream_df = reader.json(input_path)
        elif file_format == "csv":
            stream_df = (
                reader
                .option("header", True)
                .csv(input_path)
            )
        else:
            raise StreamIngestionError(f"Unsupported stream format: {file_format}")

        # ── Add Streaming Metadata Columns ──
        enriched_df = (
            stream_df
            .withColumn("_ingestion_timestamp", F.current_timestamp())
            .withColumn("_source_tag", F.lit("file_stream"))
            .withColumn("_processing_time", F.current_timestamp())
        )

        # ── Apply Watermark for Late Data ──
        # Convert the watermark column to timestamp type for proper watermarking
        if watermark_column in enriched_df.columns:
            enriched_df = (
                enriched_df
                .withColumn(
                    "_event_time",
                    F.to_timestamp(F.col(watermark_column), "yyyy-MM-dd'T'HH:mm:ss")
                )
                .withWatermark("_event_time", watermark_delay)
            )
            logger.info("Watermark applied on '%s' with delay '%s'", watermark_column, watermark_delay)

        # ── Write Stream to RAW Layer ──
        query = (
            enriched_df.writeStream
            .format("parquet")
            .outputMode("append")
            .option("path", os.path.join(output_path, "stream_loans"))
            .option("checkpointLocation", checkpoint_path)
            .trigger(processingTime=trigger_interval)
            .queryName("ibrd_file_stream_to_raw")
            .start()
        )

        logger.info("✅ Streaming query started — name=%s id=%s", query.name, query.id)
        logger.info("Awaiting termination... (Ctrl+C or query.stop() to halt)")

        # Block until query terminates or is interrupted
        query.awaitTermination()

    except StreamIngestionError:
        raise
    except Exception as e:
        raise StreamIngestionError(
            f"File streaming ingestion failed: {e}",
            source="file_stream",
            details={"input_path": input_path, "error": str(e)},
        )


# =============================================================================
# 2. Kafka-Based Structured Streaming (Extensible)
# =============================================================================
def stream_from_kafka(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    output_path: str,
    checkpoint_path: str,
    trigger_interval: str = "30 seconds",
) -> None:
    """
    Start a Kafka-based Structured Streaming job for real-time loan events.

    This connector is provided for extensibility — production deployments
    may push loan events through Kafka / Azure Event Hubs.

    Args:
        spark: Active SparkSession.
        bootstrap_servers: Kafka broker addresses (comma-separated).
        topic: Kafka topic to subscribe to.
        output_path: RAW layer output path.
        checkpoint_path: Checkpoint directory.
        trigger_interval: Micro-batch processing interval.

    Raises:
        StreamIngestionError: On Kafka connection or processing error.
    """
    logger.info("=" * 70)
    logger.info(" STRUCTURED STREAMING — Kafka Source")
    logger.info(" Brokers: %s | Topic: %s", bootstrap_servers, topic)
    logger.info("=" * 70)

    try:
        # ── Read from Kafka ──
        raw_kafka_df = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", bootstrap_servers)
            .option("subscribe", topic)
            .option("startingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )

        # ── Parse Kafka Value (assumed JSON) ──
        parsed_df = (
            raw_kafka_df
            .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)", "timestamp")
            .select(
                F.from_json(F.col("value"), STREAM_LOAN_SCHEMA).alias("data"),
                F.col("timestamp").alias("_kafka_timestamp"),
            )
            .select("data.*", "_kafka_timestamp")
            .withColumn("_ingestion_timestamp", F.current_timestamp())
            .withColumn("_source_tag", F.lit("kafka_stream"))
        )

        # ── Write to RAW Layer ──
        query = (
            parsed_df.writeStream
            .format("parquet")
            .outputMode("append")
            .option("path", os.path.join(output_path, "kafka_loans"))
            .option("checkpointLocation", checkpoint_path)
            .trigger(processingTime=trigger_interval)
            .queryName("ibrd_kafka_stream_to_raw")
            .start()
        )

        logger.info("✅ Kafka streaming query started — name=%s id=%s", query.name, query.id)
        query.awaitTermination()

    except Exception as e:
        raise StreamIngestionError(
            f"Kafka streaming ingestion failed: {e}",
            source="kafka_stream",
            details={"brokers": bootstrap_servers, "topic": topic, "error": str(e)},
        )


# =============================================================================
# 3. GitHub Repository Stream Ingestor
# =============================================================================
def ingest_github_stream(
    spark: SparkSession,
    output_path: str = "./data/raw",
    checkpoint_path: str = "./checkpoints/github_stream",
    trigger_interval: str = "60 seconds",
) -> None:
    """
    Ingest real-time loan data from the GitHub repository:
    https://github.com/akgeoinsys/finance-ibrd

    The repository is cloned / synced to a local staging directory,
    and Spark Structured Streaming monitors it for new files.

    Args:
        spark: Active SparkSession.
        output_path: RAW layer destination.
        checkpoint_path: Checkpoint location for exactly-once semantics.
        trigger_interval: Polling interval for new files.
    """
    # ── Clone or pull latest from GitHub ──
    repo_url = "https://github.com/akgeoinsys/finance-ibrd.git"
    local_repo_path = os.path.join(os.path.dirname(output_path), "github_staging", "finance-ibrd")

    logger.info("Syncing GitHub repository: %s → %s", repo_url, local_repo_path)

    try:
        if os.path.exists(local_repo_path):
            os.system(f"cd {local_repo_path} && git pull")
            logger.info("Git pull completed.")
        else:
            os.makedirs(os.path.dirname(local_repo_path), exist_ok=True)
            os.system(f"git clone {repo_url} {local_repo_path}")
            logger.info("Git clone completed.")
    except Exception as e:
        logger.warning("Git sync failed (will use existing data if available): %s", e)

    # ── Determine data directory within repo ──
    # The repo may contain CSV or JSON data files in a 'data' subdirectory
    data_dir = local_repo_path
    for candidate in ["data", "datasets", "."]:
        candidate_path = os.path.join(local_repo_path, candidate)
        if os.path.exists(candidate_path):
            data_dir = candidate_path
            break

    logger.info("Monitoring directory for streaming: %s", data_dir)

    # ── Start file-based streaming ──
    stream_from_file_source(
        spark=spark,
        input_path=data_dir,
        output_path=output_path,
        checkpoint_path=checkpoint_path,
        file_format="json",
        trigger_interval=trigger_interval,
    )


# =============================================================================
# Streaming Entry Point
# =============================================================================
def run_stream_ingestion(
    spark: SparkSession = None,
    raw_path: str = "./data/raw",
    source: str = "github",
    checkpoint_base: str = "./checkpoints",
) -> None:
    """
    Top-level orchestrator for streaming ingestion.

    Args:
        spark: SparkSession (created if None).
        raw_path: Root RAW layer path.
        source: 'github' | 'file' | 'kafka'.
        checkpoint_base: Base checkpoint directory.
    """
    if spark is None:
        spark = get_spark_session()

    logger.info("=" * 70)
    logger.info(" STREAM INGESTION — Source: %s", source.upper())
    logger.info("=" * 70)

    checkpoint_path = os.path.join(checkpoint_base, source)

    if source == "github":
        ingest_github_stream(spark, output_path=raw_path, checkpoint_path=checkpoint_path)
    elif source == "file":
        stream_from_file_source(
            spark, input_path=raw_path, output_path=raw_path,
            checkpoint_path=checkpoint_path,
        )
    elif source == "kafka":
        stream_from_kafka(
            spark,
            bootstrap_servers=os.environ.get("KAFKA_BROKERS", "localhost:9092"),
            topic=os.environ.get("KAFKA_TOPIC", "ibrd-loans"),
            output_path=raw_path,
            checkpoint_path=checkpoint_path,
        )
    else:
        raise StreamIngestionError(f"Unknown streaming source: {source}")


# =============================================================================
# Standalone Execution
# =============================================================================
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="IBRD Streaming Data Ingestion")
    parser.add_argument("--source", default="github", choices=["github", "file", "kafka"])
    parser.add_argument("--raw-path", default="./data/raw")
    parser.add_argument("--checkpoint-base", default="./checkpoints")
    args = parser.parse_args()

    spark = get_spark_session()
    try:
        run_stream_ingestion(
            spark=spark,
            raw_path=args.raw_path,
            source=args.source,
            checkpoint_base=args.checkpoint_base,
        )
    except StreamIngestionError as e:
        logger.error("Stream ingestion FAILED: %s", e)
        sys.exit(1)
