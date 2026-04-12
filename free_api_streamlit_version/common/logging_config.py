"""
Structured Logging Configuration for Supply Chain Pipeline.

This module provides Google Cloud Logging integration with structured JSON logging
to track observability metrics like:
- Record Latency: time from event to processing
- API Success Rate: percentage of successful API calls
- Throughput: records per second
"""

import logging
import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from google.cloud import logging as gcp_logging
from google.cloud.logging_v2.handlers import CloudLoggingHandler
from google.cloud.logging_v2.resource import Resource


class StructuredLogger:
    """
    Structured JSON logger for supply chain pipeline observability.

    Produces JSON logs in Cloud Logging format:
    {
        "timestamp": "2024-01-01T12:00:00Z",
        "severity": "INFO",
        "component": "producer",
        "operation": "fetch_flights",
        "metrics": {
            "record_count": 150,
            "latency_ms": 250,
            "api_success_rate": 0.98
        },
        "trace_id": "abc123",
        "span_id": "def456"
    }
    """

    def __init__(
        self,
        component: str,
        project_id: Optional[str] = None,
        log_name: str = "supply-chain-pipeline",
    ):
        self.component = component
        self.project_id = project_id or os.getenv("GCP_PROJECT", "dev-project")
        self.log_name = log_name
        self._logger = self._setup_logger()
        self._metrics_buffer: list[Dict] = []

    def _setup_logger(self) -> logging.Logger:
        """Setup Cloud Logging handler."""
        logger = logging.getLogger(self.component)
        logger.setLevel(logging.INFO)
        logger.propagate = False

        # Only add handler if not in test mode
        if self.project_id != "test-project":
            try:
                client = gcp_logging.Client(project=self.project_id)
                handler = CloudLoggingHandler(
                    client,
                    name=self.log_name,
                    resource=Resource(
                        type="cloud.google.com/project",
                        labels={"project_id": self.project_id},
                    ),
                )
                logger.addHandler(handler)
            except Exception:
                # Fallback to console
                handler = logging.StreamHandler()
                handler.setFormatter(
                    logging.Formatter("%(asctime)s %(levelname)s %(message)s")
                )
                logger.addHandler(handler)
        else:
            handler = logging.StreamHandler()
            handler.setFormatter(
                logging.Formatter("%(asctime)s %(levelname)s %(message)s")
            )
            logger.addHandler(handler)

        return logger

    def log(
        self,
        severity: str,
        operation: str,
        message: str,
        metrics: Optional[Dict[str, Any]] = None,
        trace_id: Optional[str] = None,
        **kwargs: Any,
    ) -> None:
        """
        Log a structured message.

        Args:
            severity: INFO, WARNING, ERROR, CRITICAL
            operation: Name of operation (e.g., "fetch_flights")
            message: Log message
            metrics: Dictionary of metrics to track
            trace_id: Trace ID for request correlation
            **kwargs: Additional fields
        """
        log_entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "severity": severity,
            "component": self.component,
            "operation": operation,
            "message": message,
            "metrics": metrics or {},
        }

        if trace_id:
            log_entry["trace_id"] = trace_id

        log_entry.update(kwargs)

        # Log to Cloud Logging
        getattr(self._logger, severity.lower())(json.dumps(log_entry))

        # Also buffer for batch metrics
        if metrics:
            self._metrics_buffer.append(
                {
                    "timestamp": log_entry["timestamp"],
                    "operation": operation,
                    "metrics": metrics,
                }
            )

    def info(self, operation: str, message: str, **kwargs: Any) -> None:
        self.log("INFO", operation, message, **kwargs)

    def warning(self, operation: str, message: str, **kwargs: Any) -> None:
        self.log("WARNING", operation, message, **kwargs)

    def error(self, operation: str, message: str, **kwargs: Any) -> None:
        self.log("ERROR", operation, message, **kwargs)

    def critical(self, operation: str, message: str, **kwargs: Any) -> None:
        self.log("CRITICAL", operation, message, **kwargs)

    def log_latency(
        self,
        operation: str,
        start_time: datetime,
        record_count: int = 0,
        trace_id: Optional[str] = None,
    ) -> None:
        """Log record latency metric."""
        latency_ms = (datetime.now(timezone.utc) - start_time).total_seconds() * 1000
        self.log(
            "INFO",
            operation,
            f"Completed {operation}",
            metrics={
                "latency_ms": round(latency_ms, 2),
                "record_count": record_count,
                "records_per_second": round(record_count / (latency_ms / 1000), 2)
                if latency_ms > 0
                else 0,
            },
            trace_id=trace_id,
        )

    def log_api_success(
        self,
        operation: str,
        success_count: int,
        total_count: int,
        trace_id: Optional[str] = None,
    ) -> None:
        """Log API success rate metric."""
        success_rate = success_count / total_count if total_count > 0 else 0
        self.log(
            "INFO",
            operation,
            f"API call completed",
            metrics={
                "api_success_rate": round(success_rate, 4),
                "success_count": success_count,
                "failure_count": total_count - success_count,
            },
            trace_id=trace_id,
        )

    def get_buffered_metrics(self) -> list[Dict]:
        """Get and clear buffered metrics."""
        metrics = self._metrics_buffer.copy()
        self._metrics_buffer.clear()
        return metrics


def get_logger(component: str) -> StructuredLogger:
    """Factory function for getting loggers."""
    return StructuredLogger(component=component)
