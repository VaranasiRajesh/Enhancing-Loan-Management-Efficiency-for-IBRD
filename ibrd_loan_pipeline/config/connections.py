"""
=============================================================================
 IBRD Loan Pipeline — Secure Connection Manager
=============================================================================
 Provides reusable, secure connection factories for:
   • Azure SQL (JDBC)
   • Snowflake (JDBC / Spark Connector)
   • Hive Metastore
   • Azure Data Lake Storage Gen2 (ADLS)
   • AWS S3

 Security:
   - Credentials are NEVER hard-coded; they are resolved from environment
     variables or Azure Key Vault at runtime.
   - All JDBC URLs use encrypted transport (TLS/SSL).
=============================================================================
"""

import os
import logging
from typing import Dict, Optional

logger = logging.getLogger(__name__)


# =============================================================================
# Helper — Environment Variable Resolver
# =============================================================================
def _resolve_env(key: str, default: Optional[str] = None) -> str:
    """
    Resolve an environment variable. Raises ValueError if mandatory and missing.

    Args:
        key: Environment variable name.
        default: Fallback value; if None the variable is mandatory.

    Returns:
        Resolved string value.
    """
    value = os.environ.get(key, default)
    if value is None:
        raise ValueError(
            f"[ConnectionManager] Required environment variable '{key}' is not set. "
            f"Set it or use Azure Key Vault / AWS Secrets Manager."
        )
    return value


# =============================================================================
# Azure SQL — JDBC Connection Properties
# =============================================================================
def get_azure_sql_jdbc_properties() -> Dict[str, str]:
    """
    Build JDBC connection properties for Azure SQL Database.

    Returns:
        Dictionary with 'url', 'user', 'password', 'driver', and tuning props.

    Example usage with PySpark:
        props = get_azure_sql_jdbc_properties()
        df = spark.read.jdbc(url=props['url'], table='loans', properties=props)
    """
    host = _resolve_env("AZURE_SQL_HOST", "ibrd-sql-server.database.windows.net")
    port = _resolve_env("AZURE_SQL_PORT", "1433")
    database = _resolve_env("AZURE_SQL_DATABASE", "IBRDLoansDB")
    user = _resolve_env("AZURE_SQL_USER")
    password = _resolve_env("AZURE_SQL_PASSWORD")

    jdbc_url = (
        f"jdbc:sqlserver://{host}:{port};"
        f"databaseName={database};"
        f"encrypt=true;"
        f"trustServerCertificate=false;"
        f"loginTimeout=30"
    )

    properties = {
        "url": jdbc_url,
        "user": user,
        "password": password,
        "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        "fetchsize": "10000",
        "batchsize": "5000",
        "isolationLevel": "READ_COMMITTED",
    }

    logger.info(
        "[ConnectionManager] Azure SQL JDBC properties built for host=%s db=%s",
        host, database,
    )
    return properties


# =============================================================================
# Snowflake — Connection Options
# =============================================================================
def get_snowflake_options() -> Dict[str, str]:
    """
    Build Snowflake connection options for the Spark Snowflake connector.

    Returns:
        Dictionary of Snowflake connection options.

    Example usage:
        opts = get_snowflake_options()
        df = spark.read.format("snowflake").options(**opts).option("query", sql).load()
    """
    options = {
        "sfURL": f"{_resolve_env('SNOWFLAKE_ACCOUNT')}.snowflakecomputing.com",
        "sfUser": _resolve_env("SNOWFLAKE_USER"),
        "sfPassword": _resolve_env("SNOWFLAKE_PASSWORD"),
        "sfDatabase": _resolve_env("SNOWFLAKE_DATABASE", "IBRD_LOANS_DB"),
        "sfSchema": _resolve_env("SNOWFLAKE_SCHEMA", "PUBLIC"),
        "sfWarehouse": _resolve_env("SNOWFLAKE_WAREHOUSE", "IBRD_WH"),
        "sfRole": _resolve_env("SNOWFLAKE_ROLE", "DATA_ENGINEER"),
    }

    logger.info(
        "[ConnectionManager] Snowflake options built for account=%s warehouse=%s",
        options["sfURL"], options["sfWarehouse"],
    )
    return options


# =============================================================================
# Hive Metastore — Configuration
# =============================================================================
def get_hive_config() -> Dict[str, str]:
    """
    Return Hive metastore connection parameters.

    Returns:
        Dictionary of Hive configuration settings.
    """
    config = {
        "hive.metastore.uris": _resolve_env(
            "HIVE_METASTORE_URI", "thrift://hive-metastore:9083"
        ),
        "hive.metastore.warehouse.dir": _resolve_env(
            "HIVE_WAREHOUSE_DIR", "/user/hive/warehouse"
        ),
        "spark.sql.catalogImplementation": "hive",
    }
    logger.info("[ConnectionManager] Hive config — metastore=%s", config["hive.metastore.uris"])
    return config


# =============================================================================
# ADLS Gen2 — Spark Hadoop Configuration Setter
# =============================================================================
def configure_adls(spark_session) -> None:
    """
    Inject ADLS Gen2 credentials into the Spark Hadoop configuration.

    Uses OAuth2 / Service Principal authentication for production security.

    Args:
        spark_session: Active SparkSession instance.
    """
    storage_account = _resolve_env("ADLS_STORAGE_ACCOUNT", "ibrdloansdatalake")
    client_id = _resolve_env("ADLS_CLIENT_ID")
    client_secret = _resolve_env("ADLS_CLIENT_SECRET")
    tenant_id = _resolve_env("ADLS_TENANT_ID")

    hadoop_conf = spark_session.sparkContext._jsc.hadoopConfiguration()

    # OAuth2 Service Principal authentication
    hadoop_conf.set(
        f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net",
        "OAuth",
    )
    hadoop_conf.set(
        f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net",
        "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
    )
    hadoop_conf.set(
        f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net",
        client_id,
    )
    hadoop_conf.set(
        f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net",
        client_secret,
    )
    hadoop_conf.set(
        f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net",
        f"https://login.microsoftonline.com/{tenant_id}/oauth2/token",
    )

    logger.info(
        "[ConnectionManager] ADLS Gen2 configured for storage_account=%s",
        storage_account,
    )


# =============================================================================
# AWS S3 — Spark Hadoop Configuration Setter
# =============================================================================
def configure_s3(spark_session) -> None:
    """
    Inject AWS S3 credentials into the Spark Hadoop configuration.

    Args:
        spark_session: Active SparkSession instance.
    """
    access_key = _resolve_env("AWS_ACCESS_KEY_ID")
    secret_key = _resolve_env("AWS_SECRET_ACCESS_KEY")
    region = _resolve_env("AWS_REGION", "us-east-1")

    hadoop_conf = spark_session.sparkContext._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.access.key", access_key)
    hadoop_conf.set("fs.s3a.secret.key", secret_key)
    hadoop_conf.set("fs.s3a.endpoint", f"s3.{region}.amazonaws.com")
    hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    hadoop_conf.set("fs.s3a.connection.ssl.enabled", "true")

    logger.info("[ConnectionManager] AWS S3 configured for region=%s", region)


# =============================================================================
# JDBC Reader / Writer — Reusable Blocks
# =============================================================================
def read_jdbc_table(spark_session, table_name: str, target: str = "azure_sql"):
    """
    Generic JDBC table reader supporting Azure SQL and Snowflake.

    Args:
        spark_session: Active SparkSession.
        table_name: Fully-qualified table name or sub-query.
        target: 'azure_sql' or 'snowflake'.

    Returns:
        PySpark DataFrame.
    """
    if target == "azure_sql":
        props = get_azure_sql_jdbc_properties()
        df = (
            spark_session.read
            .format("jdbc")
            .option("url", props["url"])
            .option("dbtable", table_name)
            .option("user", props["user"])
            .option("password", props["password"])
            .option("driver", props["driver"])
            .option("fetchsize", props["fetchsize"])
            .load()
        )
    elif target == "snowflake":
        opts = get_snowflake_options()
        df = (
            spark_session.read
            .format("snowflake")
            .options(**opts)
            .option("dbtable", table_name)
            .load()
        )
    else:
        raise ValueError(f"Unsupported JDBC target: {target}")

    logger.info("[ConnectionManager] Read %d rows from %s.%s", df.count(), target, table_name)
    return df


def write_jdbc_table(df, table_name: str, mode: str = "append", target: str = "azure_sql"):
    """
    Generic JDBC table writer supporting Azure SQL and Snowflake.

    Args:
        df: PySpark DataFrame to write.
        table_name: Target table name.
        mode: Write mode — 'append', 'overwrite', 'ignore', 'error'.
        target: 'azure_sql' or 'snowflake'.
    """
    if target == "azure_sql":
        props = get_azure_sql_jdbc_properties()
        (
            df.write
            .format("jdbc")
            .option("url", props["url"])
            .option("dbtable", table_name)
            .option("user", props["user"])
            .option("password", props["password"])
            .option("driver", props["driver"])
            .option("batchsize", props["batchsize"])
            .mode(mode)
            .save()
        )
    elif target == "snowflake":
        opts = get_snowflake_options()
        (
            df.write
            .format("snowflake")
            .options(**opts)
            .option("dbtable", table_name)
            .mode(mode)
            .save()
        )
    else:
        raise ValueError(f"Unsupported JDBC target: {target}")

    logger.info("[ConnectionManager] Wrote to %s.%s (mode=%s)", target, table_name, mode)
