"""
=============================================================================
 IBRD Loan Pipeline — Unified Transformation Orchestrator
=============================================================================
 Chains the full RAW → STG → CURATED transformation pipeline.
 This is the single entry point for Phase 2 of the data pipeline.
=============================================================================
"""

import os
import sys
import logging

from pyspark.sql import SparkSession, DataFrame

# ── Internal imports ──
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from utils.spark_session import get_spark_session
from utils.logger import setup_logger
from utils.exceptions import TransformationError
from transformation.raw_to_stg import transform_raw_to_stg
from transformation.stg_to_curated import transform_stg_to_curated

logger = setup_logger(name="transformation", level="INFO")


# =============================================================================
# Full ETL Orchestrator
# =============================================================================
def run_full_transformation(
    spark: SparkSession = None,
    raw_path: str = "./data/raw",
    stg_path: str = "./data/staging",
    curated_path: str = "./data/curated",
    quarantine_path: str = "./data/quarantine",
) -> DataFrame:
    """
    Execute the complete transformation pipeline: RAW → STG → CURATED.

    This function orchestrates both transformation phases in sequence,
    providing end-to-end data processing from raw ingestion output
    to analysis-ready curated datasets.

    Args:
        spark: SparkSession (created if None).
        raw_path: RAW layer root path.
        stg_path: STG (Staging) layer root path.
        curated_path: CURATED layer root path.
        quarantine_path: Path for quarantined bad records.

    Returns:
        Final curated DataFrame ready for analytics.

    Raises:
        TransformationError: If any transformation step fails.
    """
    if spark is None:
        spark = get_spark_session()

    logger.info("=" * 70)
    logger.info(" FULL ETL TRANSFORMATION PIPELINE")
    logger.info(" RAW(%s) → STG(%s) → CURATED(%s)", raw_path, stg_path, curated_path)
    logger.info("=" * 70)

    try:
        # ── Phase 2a: RAW → STG ──
        logger.info("━" * 50)
        logger.info(" Phase 2a: RAW → STG")
        logger.info("━" * 50)
        stg_df = transform_raw_to_stg(
            spark=spark,
            raw_path=raw_path,
            stg_path=stg_path,
            quarantine_path=quarantine_path,
        )

        # ── Phase 2b: STG → CURATED ──
        logger.info("━" * 50)
        logger.info(" Phase 2b: STG → CURATED")
        logger.info("━" * 50)
        curated_df = transform_stg_to_curated(
            spark=spark,
            stg_path=stg_path,
            curated_path=curated_path,
        )

        logger.info("=" * 70)
        logger.info(" ✅ FULL TRANSFORMATION PIPELINE COMPLETE")
        logger.info(" Final schema: %d columns, %d records", len(curated_df.columns), curated_df.count())
        logger.info("=" * 70)

        return curated_df

    except TransformationError:
        raise
    except Exception as e:
        raise TransformationError(
            f"Full transformation pipeline failed: {e}",
            layer="ORCHESTRATOR",
            details={"error": str(e)},
        )


# =============================================================================
# Standalone Execution
# =============================================================================
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="IBRD Full ETL Transformation")
    parser.add_argument("--raw-path", default="./data/raw")
    parser.add_argument("--stg-path", default="./data/staging")
    parser.add_argument("--curated-path", default="./data/curated")
    parser.add_argument("--quarantine-path", default="./data/quarantine")
    args = parser.parse_args()

    spark = get_spark_session()
    try:
        df = run_full_transformation(
            spark=spark,
            raw_path=args.raw_path,
            stg_path=args.stg_path,
            curated_path=args.curated_path,
            quarantine_path=args.quarantine_path,
        )
        print("\nFinal Curated Schema:")
        df.printSchema()
        df.show(10, truncate=False)
    except TransformationError as e:
        logger.error("Full transformation FAILED: %s", e)
        sys.exit(1)
    finally:
        spark.stop()
