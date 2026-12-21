"""Thin Temporal activity bindings for acme-source-sample."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from api_connectors.registry import default_registry
from source_kit.spec.models import SourceConfig
from source_kit.temporal.activities import fail_fast, make_activities
from temporalio import activity


def build_sample_activities(
    cfg: SourceConfig,
    *,
    alert: Callable[[dict[str, Any]], bool],
    s3_client_factory: Callable[[], Any],
    secrets_client_factory: Callable[[], Any],
    transport_factory: Callable[[str], Any] | None = None,
    download_transport_factory: Callable[[], Any] | None = None,
    refresh_handler: Callable[[list[str]], dict[str, Any]] | None = None,
) -> list[Callable[..., Any]]:
    raw = make_activities(
        cfg,
        connectors=default_registry(),
        alert=alert,
        s3_client_factory=s3_client_factory,
        secrets_client_factory=secrets_client_factory,
        transport_factory=transport_factory,
        download_transport_factory=download_transport_factory,
        refresh_handler=refresh_handler,
    )
    return [
        activity.defn(name="plan_units_activity")(raw["plan_units"]),
        activity.defn(name="land_unit_activity")(fail_fast(raw["land_unit"])),
        activity.defn(name="write_manifest_activity")(raw["write_manifest"]),
        activity.defn(name="refresh_silver_activity")(raw["refresh_silver"]),
        activity.defn(name="emit_run_telemetry_activity")(raw["emit_run_telemetry"]),
        activity.defn(name="alert_run_failed_activity")(raw["alert_run_failed"]),
    ]
