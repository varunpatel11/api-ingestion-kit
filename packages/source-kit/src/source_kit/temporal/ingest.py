"""Sandbox-safe Temporal ingest workflow body (imports temporalio + stdlib only)."""

from __future__ import annotations

from dataclasses import asdict
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ActivityError, ApplicationError

from source_kit.temporal.policies import Policies
from source_kit.temporal.types import ActivityNames, IngestRequest

_STOP_RUN_ERROR_TYPES = frozenset(
    {
        "AuthenticationError",
        "AuthorizationError",
        "QuotaExhaustedError",
        "LandingAccessDenied",
    }
)


def _extract_error_info(exc: BaseException) -> tuple[str, str]:
    if isinstance(exc, ActivityError) and isinstance(exc.cause, ApplicationError):
        return (exc.cause.type or "ActivityError", str(exc.cause))
    if isinstance(exc, ApplicationError):
        return (exc.type or "ApplicationError", str(exc))
    return (type(exc).__name__, str(exc))


_DEFAULT_NAMES = ActivityNames()


async def run_ingest_workflow(
    req: IngestRequest,
    *,
    policies: Policies,
    names: ActivityNames = _DEFAULT_NAMES,
) -> dict[str, Any]:
    """Orchestrate plan -> land units -> manifest -> telemetry -> silver refresh -> alert."""
    info = workflow.info()
    run_date = req.run_date or info.start_time.strftime("%Y-%m-%d")
    run_id = info.run_id

    plan_result: dict[str, Any] = await workflow.execute_activity(
        names.plan,
        args=[asdict(req), run_date],
        start_to_close_timeout=policies.plan_attempt,
    )
    planned_units: list[dict[str, Any]] = plan_result.get("units", [])

    unit_results: list[dict[str, Any]] = []
    stopped_early = False

    for unit_payload in planned_units:
        spends_quota = bool(unit_payload.get("spends_quota", False))
        retry_policy = policies.unit_retry_quota if spends_quota else policies.unit_retry
        try:
            u_res: dict[str, Any] = await workflow.execute_activity(
                names.land,
                args=[unit_payload, run_id, run_date, req.force],
                start_to_close_timeout=policies.unit_attempt,
                schedule_to_close_timeout=policies.unit_deadline,
                retry_policy=retry_policy,
            )
            unit_results.append(u_res)
        except Exception as exc:
            err_type, err_msg = _extract_error_info(exc)
            unit_results.append(
                {
                    "unit_id": unit_payload["unit_id"],
                    "dataset": unit_payload["dataset"],
                    "status": "failed",
                    "rows": 0,
                    "calls": 0,
                    "quota_calls": 0,
                    "throttled_calls": 0,
                    "files": [],
                    "error": f"{err_type}: {err_msg}"[:300],
                }
            )
            if err_type in _STOP_RUN_ERROR_TYPES:
                stopped_early = True
                break

    manifest_summary: dict[str, Any] = await workflow.execute_activity(
        names.manifest,
        args=[planned_units, unit_results, run_id, run_date, stopped_early],
        start_to_close_timeout=policies.manifest_attempt,
        retry_policy=policies.manifest_retry,
    )

    try:
        await workflow.execute_activity(
            names.telemetry,
            args=[manifest_summary],
            start_to_close_timeout=policies.telemetry_attempt,
            retry_policy=policies.telemetry_retry,
        )
    except Exception:
        pass

    landed_datasets = manifest_summary.get("landed_datasets", [])
    should_refresh = (
        policies.silver_refresh_in_workflow
        and req.refresh_silver is not False
        and len(landed_datasets) > 0
    )
    if should_refresh:
        await workflow.execute_activity(
            names.refresh,
            args=[landed_datasets],
            start_to_close_timeout=policies.refresh_attempt,
            retry_policy=policies.refresh_retry,
        )

    if manifest_summary.get("outcome") != "exported":
        try:
            await workflow.execute_activity(
                names.alert,
                args=[manifest_summary],
                start_to_close_timeout=policies.telemetry_attempt,
                retry_policy=policies.telemetry_retry,
            )
        except Exception:
            pass
        raise ApplicationError(
            f"Ingest run incomplete (outcome={manifest_summary.get('outcome')})",
            type="RunIncomplete",
            non_retryable=True,
        )

    return manifest_summary
