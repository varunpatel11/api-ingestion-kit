"""Sample source alerting producer: OTLP span event -> Alertmanager."""

from __future__ import annotations

import os
from typing import Any

from source_kit.alerts import emit_alert_event

INGEST_RUN_FAILED = "AcmeSampleIngestRunFailed"
RUNBOOK_BASE = "https://runbooks.example.com"


def _flag(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


def alert(summary: dict[str, Any]) -> bool:
    if not _flag("OTEL_ALERT_ENABLED"):
        return False
    attrs: dict[str, Any] = {
        "severity": "critical" if summary.get("outcome") == "failed" else "warning",
        "service.name": os.environ.get("OTEL_SERVICE_NAME", "acme-source-sample"),
        "summary": f"Acme sample run {summary.get('run_date')} {summary.get('outcome')}",
        "runbook_url": f"{RUNBOOK_BASE}/runbook-{INGEST_RUN_FAILED.lower()}.html",
    }
    if _flag("OTEL_ALERT_PAGE_ENABLED"):
        attrs["otel.alert"] = True
    return emit_alert_event(INGEST_RUN_FAILED, attrs)
