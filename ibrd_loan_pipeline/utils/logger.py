"""
=============================================================================
 IBRD Loan Pipeline — Enterprise Logging Framework
=============================================================================
 Configures structured, multi-handler logging with:
   • Console output (color-coded by level)
   • Rotating file output (max 10 MB × 5 backups)
   • JSON-formatted audit log for pipeline observability
   • Correlation ID support for distributed tracing
=============================================================================
"""

import os
import sys
import json
import uuid
import logging
import logging.handlers
from datetime import datetime, timezone


# =============================================================================
# Constants
# =============================================================================
LOG_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "logs")
LOG_FILE = os.path.join(LOG_DIR, "pipeline.log")
AUDIT_LOG_FILE = os.path.join(LOG_DIR, "audit.jsonl")
MAX_BYTES = 10 * 1024 * 1024   # 10 MB per log file
BACKUP_COUNT = 5                # Keep 5 rotated copies


# =============================================================================
# JSON Audit Formatter
# =============================================================================
class JsonAuditFormatter(logging.Formatter):
    """Formats log records as single-line JSON for machine-parseable audit logs."""

    def format(self, record):
        log_entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "function": record.funcName,
            "line": record.lineno,
            "correlation_id": getattr(record, "correlation_id", None),
        }
        if record.exc_info:
            log_entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_entry)


# =============================================================================
# Pipeline Logger Setup
# =============================================================================
def setup_logger(
    name: str = "ibrd_pipeline",
    level: str = "INFO",
    correlation_id: str = None,
) -> logging.Logger:
    """
    Configure and return a structured logger.

    Args:
        name: Logger name (default: 'ibrd_pipeline').
        level: Logging level string — DEBUG, INFO, WARN, ERROR.
        correlation_id: Optional trace ID for distributed pipeline runs.

    Returns:
        Configured logging.Logger instance.
    """
    # Ensure log directory exists
    os.makedirs(LOG_DIR, exist_ok=True)

    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))

    # Avoid adding handlers on repeated calls
    if logger.handlers:
        return logger

    # Generate correlation ID if not provided
    corr_id = correlation_id or str(uuid.uuid4())[:8]

    # ── Console Handler (human-readable) ──
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(logging.DEBUG)
    console_fmt = logging.Formatter(
        f"%(asctime)s │ %(levelname)-8s │ [{corr_id}] %(name)s.%(funcName)s:%(lineno)d │ %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    console_handler.setFormatter(console_fmt)
    logger.addHandler(console_handler)

    # ── Rotating File Handler ──
    file_handler = logging.handlers.RotatingFileHandler(
        LOG_FILE, maxBytes=MAX_BYTES, backupCount=BACKUP_COUNT, encoding="utf-8"
    )
    file_handler.setLevel(logging.DEBUG)
    file_fmt = logging.Formatter(
        f"%(asctime)s | %(levelname)-8s | [{corr_id}] %(name)s.%(funcName)s:%(lineno)d | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    file_handler.setFormatter(file_fmt)
    logger.addHandler(file_handler)

    # ── JSON Audit Log Handler ──
    audit_handler = logging.handlers.RotatingFileHandler(
        AUDIT_LOG_FILE, maxBytes=MAX_BYTES, backupCount=BACKUP_COUNT, encoding="utf-8"
    )
    audit_handler.setLevel(logging.INFO)
    audit_handler.setFormatter(JsonAuditFormatter())
    logger.addHandler(audit_handler)

    logger.info("Logger initialized — name=%s level=%s correlation_id=%s", name, level, corr_id)
    return logger
