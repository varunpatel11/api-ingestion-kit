"""Sandbox-safe Temporal workflow dataclasses and activity names (stdlib only)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class IngestRequest:
    run_date: str | None = None
    mode: str = "scheduled"
    datasets: list[str] | None = None
    window_start: str | None = None
    window_end: str | None = None
    force: bool = False
    refresh_silver: bool | None = None


@dataclass(frozen=True)
class ActivityNames:
    plan: str = "plan_units_activity"
    land: str = "land_unit_activity"
    manifest: str = "write_manifest_activity"
    refresh: str = "refresh_silver_activity"
    telemetry: str = "emit_run_telemetry_activity"
    alert: str = "alert_run_failed_activity"
