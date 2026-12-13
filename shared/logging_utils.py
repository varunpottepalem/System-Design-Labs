"""Structured JSON logging with X-Trace-Id propagation across services."""

from __future__ import annotations

import contextvars
import json
import logging
import sys
import uuid
from datetime import datetime, timezone
from typing import Any

trace_id_var: contextvars.ContextVar[str] = contextvars.ContextVar("trace_id", default="")


def get_trace_id() -> str:
    """Return the active trace_id or generate a new short correlation ID."""
    current = trace_id_var.get()
    if not current:
        current = uuid.uuid4().hex[:16]
        trace_id_var.set(current)
    return current


def set_trace_id(trace_id: str | None) -> str:
    """Set the current context trace_id (generating one if absent)."""
    resolved = trace_id.strip() if trace_id and trace_id.strip() else uuid.uuid4().hex[:16]
    trace_id_var.set(resolved)
    return resolved


class JsonFormatter(logging.Formatter):
    """Emit single-line structured JSON logs with timestamp, service, and trace_id."""

    def __init__(self, service_name: str) -> None:
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "service": self.service_name,
            "trace_id": trace_id_var.get() or None,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        extra_fields = getattr(record, "extra_fields", None)
        if isinstance(extra_fields, dict):
            payload.update(extra_fields)
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def get_logger(service_name: str, level: int = logging.INFO) -> logging.Logger:
    """Create or return a configured JSON logger for a service."""
    logger = logging.getLogger(service_name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter(service_name))
        logger.addHandler(handler)
        logger.propagate = False
    logger.setLevel(level)
    return logger
