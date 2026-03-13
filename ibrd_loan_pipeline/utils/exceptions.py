"""
=============================================================================
 IBRD Loan Pipeline — Custom Exception Hierarchy
=============================================================================
 Structured exception classes for enterprise-grade error handling across
 all pipeline phases: ingestion, transformation, analytics, and orchestration.
=============================================================================
"""


class PipelineError(Exception):
    """Base exception for all IBRD pipeline errors."""

    def __init__(self, message: str, phase: str = "UNKNOWN", details: dict = None):
        self.phase = phase
        self.details = details or {}
        super().__init__(f"[{phase}] {message}")


# ── Ingestion Exceptions ─────────────────────────────────────────────────────

class IngestionError(PipelineError):
    """Raised when data ingestion fails."""

    def __init__(self, message: str, source: str = "UNKNOWN", details: dict = None):
        self.source = source
        super().__init__(message, phase="INGESTION", details=details)


class BatchIngestionError(IngestionError):
    """Raised when batch data ingestion fails (API, file, JDBC)."""

    def __init__(self, message: str, source: str = "BATCH", details: dict = None):
        super().__init__(message, source=source, details=details)


class StreamIngestionError(IngestionError):
    """Raised when streaming data ingestion fails."""

    def __init__(self, message: str, source: str = "STREAM", details: dict = None):
        super().__init__(message, source=source, details=details)


# ── Transformation Exceptions ────────────────────────────────────────────────

class TransformationError(PipelineError):
    """Raised when data transformation or cleansing fails."""

    def __init__(self, message: str, layer: str = "UNKNOWN", details: dict = None):
        self.layer = layer
        super().__init__(message, phase="TRANSFORMATION", details=details)


class DataQualityError(TransformationError):
    """Raised when data quality checks fail thresholds."""

    def __init__(self, message: str, column: str = None, details: dict = None):
        self.column = column
        details = details or {}
        details["column"] = column
        super().__init__(message, layer="DATA_QUALITY", details=details)


class SchemaValidationError(TransformationError):
    """Raised when incoming data does not match expected schema."""

    def __init__(self, message: str, expected_schema=None, actual_schema=None):
        details = {
            "expected_schema": str(expected_schema),
            "actual_schema": str(actual_schema),
        }
        super().__init__(message, layer="SCHEMA_VALIDATION", details=details)


# ── Analytics Exceptions ─────────────────────────────────────────────────────

class AnalyticsError(PipelineError):
    """Raised when business query execution fails."""

    def __init__(self, message: str, query_name: str = "UNKNOWN", details: dict = None):
        self.query_name = query_name
        details = details or {}
        details["query_name"] = query_name
        super().__init__(message, phase="ANALYTICS", details=details)


# ── Connection Exceptions ────────────────────────────────────────────────────

class ConnectionError(PipelineError):
    """Raised when a database or cloud service connection fails."""

    def __init__(self, message: str, target: str = "UNKNOWN", details: dict = None):
        self.target = target
        details = details or {}
        details["target"] = target
        super().__init__(message, phase="CONNECTION", details=details)


# ── Configuration Exceptions ─────────────────────────────────────────────────

class ConfigurationError(PipelineError):
    """Raised when pipeline configuration is invalid or missing."""

    def __init__(self, message: str, config_key: str = None, details: dict = None):
        self.config_key = config_key
        details = details or {}
        details["config_key"] = config_key
        super().__init__(message, phase="CONFIGURATION", details=details)
