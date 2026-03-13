"""
=============================================================================
 IBRD Loan Pipeline — Spark Session Factory
=============================================================================
 Provides a singleton SparkSession builder with:
   • Configurable master/app-name via pipeline_config.yaml
   • Delta Lake / Hive support toggles
   • Adaptive query execution (AQE) enabled by default
   • Graceful shutdown hooks
=============================================================================
"""

import os
import yaml
import logging
import atexit
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

# Module-level singleton
_spark_session = None

# Path to the central YAML configuration
_CONFIG_PATH = os.path.join(
    os.path.dirname(os.path.dirname(__file__)), "config", "pipeline_config.yaml"
)


def _load_config() -> dict:
    """
    Load the pipeline configuration YAML file.

    Returns:
        Parsed dictionary of pipeline settings.

    Raises:
        FileNotFoundError: If the config file is missing.
    """
    if not os.path.exists(_CONFIG_PATH):
        raise FileNotFoundError(
            f"[SparkSessionFactory] Configuration file not found at: {_CONFIG_PATH}"
        )
    with open(_CONFIG_PATH, "r", encoding="utf-8") as fh:
        config = yaml.safe_load(fh)
    logger.info("[SparkSessionFactory] Loaded config from %s", _CONFIG_PATH)
    return config


def get_spark_session(
    app_name: str = None,
    master: str = None,
    enable_hive: bool = False,
    extra_config: dict = None,
) -> SparkSession:
    """
    Get or create the singleton SparkSession.

    Args:
        app_name: Override application name (default from config).
        master: Override Spark master URL (default from config).
        enable_hive: If True, enable Hive support in the session.
        extra_config: Additional Spark config key-value pairs.

    Returns:
        Configured SparkSession instance.
    """
    global _spark_session

    if _spark_session is not None and not _spark_session._sc._jsc.sc().isStopped():
        logger.debug("[SparkSessionFactory] Returning existing SparkSession.")
        return _spark_session

    # ── Load YAML config ──
    config = _load_config()
    spark_cfg = config.get("spark", {})

    resolved_app_name = app_name or spark_cfg.get("app_name", "IBRD_Loan_Pipeline")
    resolved_master = master or spark_cfg.get("master", "local[*]")
    spark_configs = spark_cfg.get("config", {})

    # Merge any extra config provided at call-site
    if extra_config:
        spark_configs.update(extra_config)

    # ── Build SparkSession ──
    builder = (
        SparkSession.builder
        .appName(resolved_app_name)
        .master(resolved_master)
    )

    # Apply all key-value config pairs from YAML + overrides
    for key, value in spark_configs.items():
        builder = builder.config(key, str(value))

    # Enable Hive support if requested (for Databricks / on-prem Hive)
    if enable_hive:
        builder = builder.enableHiveSupport()
        logger.info("[SparkSessionFactory] Hive support ENABLED.")

    _spark_session = builder.getOrCreate()

    # ── Configure log level ──
    log_level = config.get("pipeline", {}).get("log_level", "INFO")
    _spark_session.sparkContext.setLogLevel(log_level)

    # ── Register shutdown hook for clean teardown ──
    atexit.register(_shutdown_spark)

    logger.info(
        "[SparkSessionFactory] SparkSession created — app=%s master=%s",
        resolved_app_name, resolved_master,
    )
    return _spark_session


def _shutdown_spark():
    """Gracefully stop the SparkSession on interpreter exit."""
    global _spark_session
    if _spark_session is not None:
        try:
            _spark_session.stop()
            logger.info("[SparkSessionFactory] SparkSession stopped gracefully.")
        except Exception as exc:
            logger.warning("[SparkSessionFactory] Error stopping Spark: %s", exc)
        finally:
            _spark_session = None
