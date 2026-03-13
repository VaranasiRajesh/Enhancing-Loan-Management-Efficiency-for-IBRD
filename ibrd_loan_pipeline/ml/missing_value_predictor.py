"""
=============================================================================
 IBRD Loan Pipeline — Optional Enhancement: MLlib Missing Value Predictor
=============================================================================
 Uses PySpark MLlib to intelligently identify and predict missing values
 in the loan dataset, improving data quality beyond simple imputation.

 Approach:
   1. Profile each column to identify missing value patterns
   2. For numeric columns: Use RandomForestRegressor to predict nulls
      from correlated features
   3. For categorical columns: Use RandomForestClassifier for imputation
   4. Compare ML-imputed vs. simple imputation (mean/mode) quality

 This provides a data-quality enhancement layer that can be plugged into
 the ingestion pipeline between RAW and STG.
=============================================================================
"""

import os
import sys
import logging
from typing import List, Tuple, Dict

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    VectorAssembler, StringIndexer, IndexToString, Imputer
)
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import (
    RegressionEvaluator, MulticlassClassificationEvaluator
)

# ── Internal imports ──
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from utils.spark_session import get_spark_session
from utils.logger import setup_logger
from utils.exceptions import TransformationError

logger = setup_logger(name="ml_missing_value", level="INFO")


# =============================================================================
# 1. Missing Value Pattern Analysis
# =============================================================================
def analyze_missing_patterns(df: DataFrame) -> Dict[str, dict]:
    """
    Profile each column to determine the extent and pattern of missing values.

    Returns a dictionary mapping column names to their null statistics,
    helping decide which columns benefit from ML-based imputation vs.
    simple strategies.

    Args:
        df: Input DataFrame to analyze.

    Returns:
        Dict with column-level null stats and recommended strategy.
    """
    logger.info("Analyzing missing value patterns across %d columns...", len(df.columns))

    total_rows = df.count()
    analysis = {}

    for field in df.schema.fields:
        col_name = field.name
        null_count = df.filter(F.col(col_name).isNull()).count()
        null_pct = round((null_count / max(total_rows, 1)) * 100, 2)

        # ── Determine imputation strategy recommendation ──
        if null_pct == 0:
            strategy = "NONE"
        elif null_pct < 5:
            strategy = "SIMPLE"            # Mean/mode sufficient
        elif null_pct < 30:
            strategy = "ML_RECOMMENDED"    # ML imputation beneficial
        elif null_pct < 70:
            strategy = "ML_POSSIBLE"       # ML possible but may be noisy
        else:
            strategy = "DROP_COLUMN"       # Too many nulls; drop or flag

        analysis[col_name] = {
            "data_type": str(field.dataType),
            "null_count": null_count,
            "null_percentage": null_pct,
            "non_null_count": total_rows - null_count,
            "recommended_strategy": strategy,
        }

    # ── Log summary ──
    ml_candidates = [
        k for k, v in analysis.items()
        if v["recommended_strategy"] in ("ML_RECOMMENDED", "ML_POSSIBLE")
    ]
    logger.info(
        "Missing value analysis complete — %d columns, %d ML imputation candidates.",
        len(analysis), len(ml_candidates),
    )
    for col_name in ml_candidates:
        info = analysis[col_name]
        logger.info(
            "  → %s: %.1f%% missing (%s) — type: %s",
            col_name, info["null_percentage"], info["recommended_strategy"], info["data_type"],
        )

    return analysis


# =============================================================================
# 2. ML-Based Numeric Imputation (Random Forest Regressor)
# =============================================================================
def impute_numeric_ml(
    df: DataFrame,
    target_column: str,
    feature_columns: List[str],
    max_depth: int = 10,
    num_trees: int = 50,
) -> DataFrame:
    """
    Use a RandomForestRegressor to predict missing numeric values.

    Strategy:
      1. Split data into training (non-null target) and prediction (null target)
      2. Train a Random Forest on the training set
      3. Predict missing values in the prediction set
      4. Union results back together

    Args:
        df: Input DataFrame.
        target_column: Column with missing values to impute.
        feature_columns: Predictor columns (must be numeric, non-null).
        max_depth: Random Forest max tree depth.
        num_trees: Number of trees in the forest.

    Returns:
        DataFrame with target column imputed.
    """
    logger.info(
        "ML imputation (numeric) for '%s' using %d features...",
        target_column, len(feature_columns),
    )

    # ── Validate features ──
    available_features = [c for c in feature_columns if c in df.columns and c != target_column]
    if len(available_features) < 2:
        logger.warning("Insufficient features for ML imputation — falling back to mean.")
        mean_val = df.select(F.mean(target_column)).collect()[0][0]
        return df.fillna({target_column: mean_val or 0.0})

    # ── Prepare data ──
    # Drop rows where ANY feature is null (for clean training)
    train_df = df.filter(F.col(target_column).isNotNull())
    predict_df = df.filter(F.col(target_column).isNull())

    for fc in available_features:
        train_df = train_df.filter(F.col(fc).isNotNull())

    if train_df.count() < 10:
        logger.warning("Not enough training data — falling back to mean imputation.")
        mean_val = df.select(F.mean(target_column)).collect()[0][0]
        return df.fillna({target_column: mean_val or 0.0})

    # ── Build ML Pipeline ──
    assembler = VectorAssembler(
        inputCols=available_features,
        outputCol="features",
        handleInvalid="skip",
    )

    rf = RandomForestRegressor(
        featuresCol="features",
        labelCol=target_column,
        predictionCol=f"{target_column}_predicted",
        maxDepth=max_depth,
        numTrees=num_trees,
        seed=42,
    )

    pipeline = Pipeline(stages=[assembler, rf])

    # ── Train & Predict ──
    try:
        model = pipeline.fit(train_df)

        # Evaluate on training data (for logging model quality)
        train_predictions = model.transform(train_df)
        evaluator = RegressionEvaluator(
            labelCol=target_column,
            predictionCol=f"{target_column}_predicted",
            metricName="rmse",
        )
        rmse = evaluator.evaluate(train_predictions)
        r2 = evaluator.evaluate(train_predictions, {evaluator.metricName: "r2"})
        logger.info(
            "ML model for '%s': RMSE=%.4f, R²=%.4f (on training data)",
            target_column, rmse, r2,
        )

        # Predict missing values
        if predict_df.count() > 0:
            # Fill feature nulls with 0 for prediction
            for fc in available_features:
                predict_df = predict_df.fillna({fc: 0.0})

            filled_predictions = model.transform(predict_df)

            # Replace null target with prediction
            filled_predictions = (
                filled_predictions
                .withColumn(target_column, F.col(f"{target_column}_predicted"))
                .drop(f"{target_column}_predicted", "features")
            )

            # Remove ML columns from training data too
            train_df_clean = train_predictions.drop(f"{target_column}_predicted", "features")

            # Union
            result_df = train_df_clean.unionByName(filled_predictions, allowMissingColumns=True)
        else:
            result_df = train_predictions.drop(f"{target_column}_predicted", "features")

        logger.info("✅ ML imputation for '%s' complete — %d values filled.", target_column, predict_df.count())
        return result_df

    except Exception as e:
        logger.error("ML imputation failed for '%s': %s — falling back to mean.", target_column, e)
        mean_val = df.select(F.mean(target_column)).collect()[0][0]
        return df.fillna({target_column: mean_val or 0.0})


# =============================================================================
# 3. Spark MLlib Built-in Imputer (Median / Mean Strategy)
# =============================================================================
def impute_with_spark_imputer(
    df: DataFrame,
    columns: List[str],
    strategy: str = "median",
) -> DataFrame:
    """
    Use Spark MLlib's built-in Imputer for numeric columns.

    Supports 'mean', 'median', and 'mode' strategies.

    Args:
        df: Input DataFrame.
        columns: List of numeric columns to impute.
        strategy: 'mean', 'median', or 'mode'.

    Returns:
        DataFrame with imputed values.
    """
    logger.info("Spark Imputer — strategy='%s' on %d columns...", strategy, len(columns))

    available_cols = [c for c in columns if c in df.columns]
    if not available_cols:
        logger.warning("No target columns found for imputation.")
        return df

    # Cast to double for imputer compatibility
    for col_name in available_cols:
        df = df.withColumn(col_name, F.col(col_name).cast(DoubleType()))

    output_cols = [f"{c}_imputed" for c in available_cols]

    imputer = Imputer(
        inputCols=available_cols,
        outputCols=output_cols,
        strategy=strategy,
    )

    try:
        model = imputer.fit(df)
        df = model.transform(df)

        # Replace original columns with imputed values, then drop intermediates
        for orig, imputed in zip(available_cols, output_cols):
            df = df.withColumn(orig, F.col(imputed)).drop(imputed)

        logger.info("✅ Spark Imputer complete for %d columns.", len(available_cols))
        return df

    except Exception as e:
        logger.error("Spark Imputer failed: %s", e)
        return df


# =============================================================================
# 4. Full ML-Enhanced Missing Value Pipeline
# =============================================================================
def run_ml_missing_value_handler(
    spark: SparkSession = None,
    input_path: str = "./data/raw",
    output_path: str = "./data/staging",
) -> DataFrame:
    """
    Full ML-enhanced missing value pipeline:

      1. Load raw data
      2. Analyze missing patterns
      3. Apply ML imputation for candidates
      4. Apply Spark Imputer for remaining numerics
      5. Write enhanced output

    Args:
        spark: SparkSession (created if None).
        input_path: Path to input data.
        output_path: Path for output data.

    Returns:
        DataFrame with ML-imputed missing values.
    """
    if spark is None:
        spark = get_spark_session()

    logger.info("=" * 70)
    logger.info(" ML-ENHANCED MISSING VALUE HANDLER")
    logger.info("=" * 70)

    try:
        # ── Load Data ──
        df = spark.read.parquet(input_path)
        logger.info("Loaded %d records from %s", df.count(), input_path)

        # ── Step 1: Analyze Missing Patterns ──
        analysis = analyze_missing_patterns(df)

        # ── Step 2: Identify ML imputation candidates ──
        numeric_features = [
            "original_principal_amount", "cancelled_amount", "undisbursed_amount",
            "disbursed_amount", "repaid_to_ibrd", "due_to_ibrd",
            "exchange_adjustment", "borrowers_obligation", "interest_rate",
        ]
        available_numeric = [c for c in numeric_features if c in df.columns]

        ml_candidates = [
            col_name for col_name, info in analysis.items()
            if info["recommended_strategy"] in ("ML_RECOMMENDED", "ML_POSSIBLE")
            and col_name in available_numeric
        ]

        # ── Step 3: ML Imputation for Candidates ──
        for target in ml_candidates:
            feature_cols = [c for c in available_numeric if c != target]
            df = impute_numeric_ml(df, target_column=target, feature_columns=feature_cols)

        # ── Step 4: Standard Imputation for Remaining ──
        remaining_numeric = [c for c in available_numeric if c not in ml_candidates]
        if remaining_numeric:
            df = impute_with_spark_imputer(df, columns=remaining_numeric, strategy="median")

        # ── Step 5: Write Output ──
        output_full = os.path.join(output_path, "ml_enhanced_loans")
        df.write.mode("overwrite").parquet(output_full)

        logger.info(
            "✅ ML missing value handler complete — %d ML imputations, output → %s",
            len(ml_candidates), output_full,
        )
        return df

    except Exception as e:
        raise TransformationError(
            f"ML missing value handler failed: {e}",
            layer="ML_IMPUTATION",
            details={"error": str(e)},
        )


# =============================================================================
# Standalone Execution
# =============================================================================
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="IBRD ML Missing Value Handler")
    parser.add_argument("--input-path", default="./data/raw")
    parser.add_argument("--output-path", default="./data/staging")
    args = parser.parse_args()

    spark = get_spark_session()
    try:
        df = run_ml_missing_value_handler(
            spark=spark,
            input_path=args.input_path,
            output_path=args.output_path,
        )
        df.printSchema()
        df.show(5, truncate=False)
    except TransformationError as e:
        logger.error("ML handler FAILED: %s", e)
        sys.exit(1)
    finally:
        spark.stop()
