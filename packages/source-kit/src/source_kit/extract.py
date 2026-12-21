"""Unit extraction orchestrator: connector pages -> raw bytes + bronze JSONL + FileRecords."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from source_kit.landing.layout import bronze_key, raw_key
from source_kit.landing.manifest import FileRecord, UnitRecord
from source_kit.landing.s3 import S3Lander
from source_kit.records import stamp_and_validate_records
from source_kit.spec.models import SourceConfig
from source_kit.units import UnitSpec


def land_unit(
    *,
    cfg: SourceConfig,
    unit: UnitSpec,
    session: Any,
    lander: S3Lander,
    run_id: str,
    run_date: str,
    batch_id: str,
    force: bool = False,
    state_store: Any | None = None,
) -> UnitRecord:
    """Extract one UnitSpec through a ConnectorSession and land raw + bronze JSONL in S3."""
    ds_cfg = cfg.dataset_map()[unit.dataset]
    b_key = bronze_key(
        cfg.landing_layout,
        dataset=unit.dataset,
        run_date=run_date,
        unit_slug=unit.unit_slug,
        window_label=unit.window.label,
    )

    if not force and lander.exists(b_key):
        return UnitRecord(
            unit_id=unit.unit_id,
            dataset=unit.dataset,
            status="skipped_existing",
            rows=0,
            calls=0,
            quota_calls=0,
        )

    base_stamps: dict[str, str] = {
        "_run_id": run_id,
        "_run_date": run_date,
        "_extracted_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "_batch_id": batch_id,
        "_window_start": unit.window.start.isoformat(),
        "_window_end": unit.window.end.isoformat(),
    }
    for k, v in unit.fan_out.items():
        base_stamps[f"_{k}"] = v

    render_ctx: dict[str, Any] = {
        "run_date": run_date,
        "run_id": run_id,
        "window": unit.window,
        "unit": unit.fan_out,
    }
    scope = f"{unit.window.label}__{unit.unit_slug}"
    if force:
        scope = f"{scope}__{run_id}"
    marker_key = f"_state/exports/{unit.dataset}/{run_date}/{scope}.json"

    calls_before = session.http.calls
    quota_before = session.http.quota_calls
    throttled_before = session.http.throttled_calls

    files: list[FileRecord] = []
    all_rows: list[dict[str, Any]] = []
    stream_spec = session.streams()[unit.stream]

    for page in session.read(
        unit.stream,
        params=ds_cfg.extract.params,
        render_ctx=render_ctx,
        state_store=state_store,
        marker_key=marker_key,
        reserved_stamps=set(base_stamps.keys()),
    ):
        if ds_cfg.extract.keep_raw and page.raw_bytes:
            ext = "csv" if "csv" in page.content_type else "json"
            r_key = raw_key(
                cfg.landing_layout,
                dataset=unit.dataset,
                run_date=run_date,
                unit_slug=unit.unit_slug,
                window_label=unit.window.label,
                part=page.page_number,
                ext=ext,
            )
            files.append(
                lander.put_bytes(
                    r_key,
                    page.raw_bytes,
                    layer="raw",
                    content_type=page.content_type,
                )
            )
        stamped = stamp_and_validate_records(
            page.records,
            required_fields=stream_spec.required_fields,
            stamps=base_stamps,
        )
        all_rows.extend(stamped)

    calls_used = session.http.calls - calls_before
    quota_used = session.http.quota_calls - quota_before
    throttled_used = session.http.throttled_calls - throttled_before

    jsonl_bytes = "".join(json.dumps(r, sort_keys=True) + "\n" for r in all_rows).encode("utf-8")
    files.append(
        lander.put_bytes(b_key, jsonl_bytes, layer="bronze", content_type="application/x-ndjson")
    )

    return UnitRecord(
        unit_id=unit.unit_id,
        dataset=unit.dataset,
        status="landed" if all_rows else "empty",
        rows=len(all_rows),
        calls=calls_used,
        quota_calls=quota_used,
        throttled_calls=throttled_used,
        files=files,
    )
