"""
=============================================================================
 IBRD Loan Pipeline — Main Entry Point
=============================================================================
 Orchestrates the full pipeline execution across all phases:

   Phase 1: Batch & Streaming Ingestion
   Phase 2: Data Transformation (RAW → STG → CURATED)
   Phase 3: Business Analytics Queries
   Phase 4: (Optional) ML-Enhanced Missing Value Handling

 Usage:
   spark-submit main.py --phase all
   spark-submit main.py --phase ingest --source api
   spark-submit main.py --phase transform
   spark-submit main.py --phase analyze --use-sql
   spark-submit main.py --phase ml
=============================================================================
"""

import os
import sys
import argparse
import logging
from datetime import datetime, timezone

# ── Internal imports ──
sys.path.insert(0, os.path.dirname(__file__))
from utils.spark_session import get_spark_session
from utils.logger import setup_logger
from utils.exceptions import PipelineError

logger = setup_logger(name="main_pipeline", level="INFO")


# =============================================================================
# Pipeline Phase Runners
# =============================================================================
def run_phase_ingest(spark, args):
    """Execute Phase 1: Data Ingestion (Batch or Streaming)."""
    logger.info("━" * 60)
    logger.info(" Phase 1: DATA INGESTION")
    logger.info("━" * 60)

    if args.source in ("api", "file", "jdbc"):
        from ingestion.batch_ingestion import run_batch_ingestion
        return run_batch_ingestion(
            spark=spark,
            raw_path=args.raw_path,
            source=args.source,
            input_path=args.input_path,
            file_format=args.file_format,
        )
    elif args.source in ("github", "stream", "kafka"):
        from ingestion.stream_ingestion import run_stream_ingestion
        run_stream_ingestion(
            spark=spark,
            raw_path=args.raw_path,
            source=args.source,
            checkpoint_base=args.checkpoint_base,
        )
    else:
        raise PipelineError(f"Unknown ingestion source: {args.source}", phase="INGESTION")


def run_phase_transform(spark, args):
    """Execute Phase 2: Data Transformation (RAW → STG → CURATED)."""
    logger.info("━" * 60)
    logger.info(" Phase 2: DATA TRANSFORMATION")
    logger.info("━" * 60)

    from transformation.transformation import run_full_transformation
    return run_full_transformation(
        spark=spark,
        raw_path=args.raw_path,
        stg_path=args.stg_path,
        curated_path=args.curated_path,
        quarantine_path=args.quarantine_path,
    )


def run_phase_analyze(spark, args):
    """Execute Phase 3: Business Analytics Queries."""
    logger.info("━" * 60)
    logger.info(" Phase 3: BUSINESS ANALYTICS")
    logger.info("━" * 60)

    from analytics.business_queries import run_all_business_queries
    return run_all_business_queries(
        spark=spark,
        curated_path=args.curated_path,
        output_path=args.analytics_path,
        use_sql=args.use_sql,
    )


def run_phase_ml(spark, args):
    """Execute Phase 4 (Optional): ML-Enhanced Missing Value Handling."""
    logger.info("━" * 60)
    logger.info(" Phase 4: ML MISSING VALUE HANDLER")
    logger.info("━" * 60)

    from ml.missing_value_predictor import run_ml_missing_value_handler
    return run_ml_missing_value_handler(
        spark=spark,
        input_path=args.raw_path,
        output_path=args.stg_path,
    )


# =============================================================================
# Main Pipeline Orchestrator
# =============================================================================
def main():
    """
    Main entry point for the IBRD Loan Management Pipeline.

    Parses CLI arguments and dispatches to the appropriate phase runner.
    """
    parser = argparse.ArgumentParser(
        description="IBRD Loan Management Pipeline — Lead Big Data Engineer",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run full pipeline (all phases)
  spark-submit main.py --phase all

  # Ingest from World Bank API
  spark-submit main.py --phase ingest --source api

  # Ingest from local CSV files
  spark-submit main.py --phase ingest --source file --input-path ./data/input/loans.csv --format csv

  # Start GitHub streaming ingestion
  spark-submit main.py --phase ingest --source github

  # Run transformations only
  spark-submit main.py --phase transform

  # Run business analytics (Spark SQL mode)
  spark-submit main.py --phase analyze --use-sql

  # Run ML missing value handler
  spark-submit main.py --phase ml
        """,
    )

    # ── Phase Selection ──
    parser.add_argument(
        "--phase", required=True,
        choices=["all", "ingest", "transform", "analyze", "ml"],
        help="Pipeline phase to execute.",
    )

    # ── Ingestion Options ──
    parser.add_argument(
        "--source", default="api",
        choices=["api", "file", "jdbc", "github", "stream", "kafka"],
        help="Data source for ingestion phase.",
    )
    parser.add_argument("--input-path", default=None, help="Input file/table path.")
    parser.add_argument("--format", default="csv", dest="file_format", help="Input file format.")

    # ── Path Configuration ──
    parser.add_argument("--raw-path", default="./data/raw", help="RAW layer path.")
    parser.add_argument("--stg-path", default="./data/staging", help="STG layer path.")
    parser.add_argument("--curated-path", default="./data/curated", help="CURATED layer path.")
    parser.add_argument("--quarantine-path", default="./data/quarantine", help="Quarantine path.")
    parser.add_argument("--analytics-path", default="./data/analytics", help="Analytics output path.")
    parser.add_argument("--checkpoint-base", default="./checkpoints", help="Streaming checkpoint base.")

    # ── Analytics Options ──
    parser.add_argument("--use-sql", action="store_true", help="Use Spark SQL for analytics.")

    args = parser.parse_args()

    # ── Banner ──
    logger.info("╔" + "═" * 68 + "╗")
    logger.info("║  IBRD LOAN MANAGEMENT PIPELINE                                    ║")
    logger.info("║  Enhancing Loan Management Efficiency for IBRD                     ║")
    logger.info("║  Phase: %-58s║", args.phase.upper())
    logger.info("║  Started: %-56s║", datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"))
    logger.info("╚" + "═" * 68 + "╝")

    # ── Create Spark Session ──
    spark = get_spark_session()

    try:
        if args.phase == "all":
            # ── Full Pipeline ──
            logger.info("Running FULL PIPELINE (all phases)...")

            # Phase 1: Ingestion
            run_phase_ingest(spark, args)

            # Phase 2: Transformation
            run_phase_transform(spark, args)

            # Phase 3: Analytics
            run_phase_analyze(spark, args)

            logger.info("🎉 FULL PIPELINE COMPLETED SUCCESSFULLY")

        elif args.phase == "ingest":
            run_phase_ingest(spark, args)

        elif args.phase == "transform":
            run_phase_transform(spark, args)

        elif args.phase == "analyze":
            run_phase_analyze(spark, args)

        elif args.phase == "ml":
            run_phase_ml(spark, args)

    except PipelineError as e:
        logger.error("╔" + "═" * 68 + "╗")
        logger.error("║  PIPELINE FAILED                                                  ║")
        logger.error("║  Phase: %-58s║", e.phase)
        logger.error("║  Error: %-58s║", str(e)[:58])
        logger.error("╚" + "═" * 68 + "╝")
        sys.exit(1)
    except Exception as e:
        logger.error("Unexpected error: %s", e, exc_info=True)
        sys.exit(2)
    finally:
        spark.stop()
        logger.info("SparkSession stopped. Pipeline exit.")


# =============================================================================
# Entry Point
# =============================================================================
if __name__ == "__main__":
    main()
