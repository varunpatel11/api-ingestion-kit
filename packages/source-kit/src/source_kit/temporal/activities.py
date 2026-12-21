"""Temporal activity factories and fail-fast error redaction wrapper."""

from __future__ import annotations

import functools
import json
from collections.abc import Callable
from datetime import date
from typing import Any

from temporalio.exceptions import ApplicationError

from source_kit.errors import DeterministicError, error_detail
from source_kit.extract import land_unit
from source_kit.http.ratelimit import QuotaBudget
from source_kit.landing.layout import manifest_key, parse_bucket_name
from source_kit.landing.manifest import RunManifest, UnitRecord, compute_outcome
from source_kit.landing.s3 import S3Lander
from source_kit.secrets import SecretLoader
from source_kit.spec.models import SourceConfig
from source_kit.state import S3StateStore
from source_kit.telemetry import emit_run_summary
from source_kit.units import UnitSpec, plan_units
from source_kit.windows import Window


def fail_fast[F: Callable[..., Any]](fn: F) -> F:
    """Wrap sync activity to redact errors and preserve exception class name for Temporal."""

    @functools.wraps(fn)
    def _wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            return fn(*args, **kwargs)
        except ApplicationError:
            raise
        except Exception as exc:
            err_type = type(exc).__name__
            non_retryable = isinstance(exc, DeterministicError)
            raise ApplicationError(
                error_detail(exc),
                type=err_type,
                non_retryable=non_retryable,
            ) from None

    return _wrapper  # type: ignore[return-value]


def make_activities(
    cfg: SourceConfig,
    *,
    connectors: Any,
    alert: Callable[[dict[str, Any]], bool],
    s3_client_factory: Callable[[], Any],
    secrets_client_factory: Callable[[], Any],
    transport_factory: Callable[[str], Any] | None = None,
    download_transport_factory: Callable[[], Any] | None = None,
    refresh_handler: Callable[[list[str]], dict[str, Any]] | None = None,
) -> dict[str, Callable[..., Any]]:
    """Build plain sync functions for a source repository to bind with @activity.defn."""
    bucket = parse_bucket_name(cfg.landing.bucket)

    def plan_units_fn(req_dict: dict[str, Any], run_date_str: str) -> dict[str, Any]:
        run_d = date.fromisoformat(run_date_str)
        override_w: Window | None = None
        if req_dict.get("window_start") and req_dict.get("window_end"):
            override_w = Window(
                start=date.fromisoformat(req_dict["window_start"]),
                end=date.fromisoformat(req_dict["window_end"]),
            )
        units = plan_units(
            cfg,
            run_date=run_d,
            datasets=req_dict.get("datasets"),
            override_window=override_w,
        )
        connector = connectors.get(cfg.source.connector)
        streams = connector.streams()
        payloads: list[dict[str, Any]] = []
        for u in units:
            stream_spec = streams[u.stream]
            payloads.append(
                {
                    "unit_id": u.unit_id,
                    "dataset": u.dataset,
                    "stream": u.stream,
                    "window_start": u.window.start.isoformat(),
                    "window_end": u.window.end.isoformat(),
                    "fan_out": u.fan_out,
                    "unit_slug": u.unit_slug,
                    "spends_quota": stream_spec.spends_quota,
                }
            )
        return {"units": payloads}

    def land_unit_fn(
        unit_payload: dict[str, Any],
        run_id: str,
        run_date_str: str,
        force: bool = False,
    ) -> dict[str, Any]:
        s3 = s3_client_factory()
        lander = S3Lander(bucket=bucket, s3_client=s3)
        state_store = S3StateStore(bucket=bucket, s3_client=s3)

        secrets = SecretLoader(
            region_name=cfg.source.secret.region,
            allowed_prefixes=cfg.source.allowed_secret_prefixes,
            client=secrets_client_factory(),
        )
        secret_vals = secrets.load_secret(cfg.source.secret.name)

        ds_cfg = cfg.dataset_map()[unit_payload["dataset"]]
        max_calls = ds_cfg.extract.max_calls_per_run or cfg.defaults.max_calls_per_run
        quota_budget = QuotaBudget(max_calls=max_calls)

        connector = connectors.get(cfg.source.connector)
        transport = transport_factory(cfg.source.connector) if transport_factory else None
        dl_transport = download_transport_factory() if download_transport_factory else None

        unit = UnitSpec(
            dataset=unit_payload["dataset"],
            stream=unit_payload["stream"],
            window=Window(
                start=date.fromisoformat(unit_payload["window_start"]),
                end=date.fromisoformat(unit_payload["window_end"]),
            ),
            fan_out=dict(unit_payload["fan_out"]),
            unit_slug=unit_payload["unit_slug"],
        )

        session = connector.open(
            secret=secret_vals,
            transport=transport,
            download_transport=dl_transport,
            quota_budget=quota_budget,
        )
        try:
            record = land_unit(
                cfg=cfg,
                unit=unit,
                session=session,
                lander=lander,
                run_id=run_id,
                run_date=run_date_str,
                batch_id=f"{run_id}:{unit.unit_id}",
                force=force,
                state_store=state_store,
            )
            return record.model_dump()
        finally:
            session.close()

    def write_manifest_fn(
        planned_units: list[dict[str, Any]],
        unit_results: list[dict[str, Any]],
        run_id: str,
        run_date_str: str,
        stopped_early: bool,
    ) -> dict[str, Any]:
        s3 = s3_client_factory()
        lander = S3Lander(bucket=bucket, s3_client=s3)
        connector = connectors.get(cfg.source.connector)

        by_dataset_planned: dict[str, int] = {}
        for u in planned_units:
            by_dataset_planned[u["dataset"]] = by_dataset_planned.get(u["dataset"], 0) + 1

        by_dataset_records: dict[str, list[UnitRecord]] = {}
        for r in unit_results:
            rec = UnitRecord.model_validate(r)
            by_dataset_records.setdefault(rec.dataset, []).append(rec)

        all_records = [UnitRecord.model_validate(r) for r in unit_results]
        landed_datasets: list[str] = []

        for ds_name, planned_count in by_dataset_planned.items():
            ds_recs = by_dataset_records.get(ds_name, [])
            outcome = compute_outcome(ds_recs, planned=planned_count)
            if any(u.status == "landed" for u in ds_recs):
                landed_datasets.append(ds_name)

            manifest = RunManifest(
                dataset=ds_name,
                source=cfg.source.name,
                run_date=run_date_str,
                run_id=run_id,
                outcome=outcome,
                units_planned=planned_count,
                landed=sum(1 for u in ds_recs if u.status == "landed"),
                skipped_existing=sum(1 for u in ds_recs if u.status == "skipped_existing"),
                empty=sum(1 for u in ds_recs if u.status == "empty"),
                failed=sum(1 for u in ds_recs if u.status == "failed"),
                stopped_early=stopped_early,
                rows=sum(u.rows for u in ds_recs),
                calls=sum(u.calls for u in ds_recs),
                quota_calls=sum(u.quota_calls for u in ds_recs),
                throttled_calls=sum(u.throttled_calls for u in ds_recs),
                connector_version=str(connector.version),
                units=ds_recs,
            )
            m_key = manifest_key(
                cfg.landing_layout, dataset=ds_name, run_date=run_date_str, run_id=run_id
            )
            lander.put_bytes(
                m_key,
                json.dumps(manifest.model_dump(), indent=2, sort_keys=True).encode("utf-8"),
                layer="bronze",
                content_type="application/json",
            )

        overall_outcome = compute_outcome(all_records, planned=len(planned_units))
        return {
            "source": cfg.source.name,
            "run_date": run_date_str,
            "run_id": run_id,
            "outcome": overall_outcome,
            "stopped_early": stopped_early,
            "units_planned": len(planned_units),
            "landed": sum(1 for u in all_records if u.status == "landed"),
            "skipped_existing": sum(1 for u in all_records if u.status == "skipped_existing"),
            "empty": sum(1 for u in all_records if u.status == "empty"),
            "failed": sum(1 for u in all_records if u.status == "failed"),
            "rows": sum(u.rows for u in all_records),
            "calls": sum(u.calls for u in all_records),
            "quota_calls": sum(u.quota_calls for u in all_records),
            "throttled_calls": sum(u.throttled_calls for u in all_records),
            "landed_datasets": sorted(landed_datasets),
        }

    def refresh_silver_fn(datasets: list[str]) -> dict[str, Any]:
        if refresh_handler is not None:
            return refresh_handler(datasets)
        return {"refreshed": datasets}

    def emit_run_telemetry_fn(summary: dict[str, Any]) -> bool:
        return emit_run_summary(cfg.source.name, summary)

    def alert_run_failed_fn(summary: dict[str, Any]) -> bool:
        return alert(summary)

    return {
        "plan_units": plan_units_fn,
        "land_unit": land_unit_fn,
        "write_manifest": write_manifest_fn,
        "refresh_silver": refresh_silver_fn,
        "emit_run_telemetry": emit_run_telemetry_fn,
        "alert_run_failed": alert_run_failed_fn,
    }
