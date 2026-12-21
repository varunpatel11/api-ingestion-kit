"""API ingestion OTLP span event alerting and sync telemetry wrappers."""

from __future__ import annotations

import logging
from typing import Any

from opentelemetry import trace

logger = logging.getLogger(__name__)
_TRACER = trace.get_tracer("source_kit.alerts")


def emit_alert_event(name: str, attributes: dict[str, Any]) -> bool:
    """Emit an OTLP span event for Alertmanager routing; never raises."""
    try:
        span = trace.get_current_span()
        if span is not None and span.get_span_context().is_valid:
            span.add_event(name, attributes=attributes)
        else:
            with _TRACER.start_as_current_span(name) as new_span:
                new_span.add_event(name, attributes=attributes)
        return True
    except Exception:  # pragma: no cover - best effort alerting
        logger.debug("Alert emission suppressed error", exc_info=True)
        return False
