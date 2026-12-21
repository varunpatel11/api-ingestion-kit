"""Best-effort OpenTelemetry run telemetry wrapper."""

from __future__ import annotations

from typing import Any

from opentelemetry import trace

_TRACER = trace.get_tracer("source_kit.telemetry")


def emit_run_summary(service_name: str, summary: dict[str, Any]) -> bool:
    """Emit a run-summary span event; degrades cleanly to a no-op."""
    try:
        with _TRACER.start_as_current_span("source_kit.ingest.run") as span:
            span.set_attribute("service.name", service_name)
            span.add_event(
                "source.sync",
                attributes={
                    "dataset": str(summary.get("dataset", "")),
                    "outcome": str(summary.get("outcome", "")),
                    "rows": int(summary.get("rows", 0)),
                    "quota_calls": int(summary.get("quota_calls", 0)),
                },
            )
        return True
    except Exception:  # pragma: no cover
        return False
