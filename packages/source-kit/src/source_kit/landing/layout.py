"""Deterministic S3 object key layout builders."""

from __future__ import annotations

from source_kit.spec.models import LandingLayoutConfig
from source_kit.spec.render import render_template


def parse_bucket_name(bucket_uri: str) -> str:
    return bucket_uri.removeprefix("s3://").split("/", 1)[0]


def bronze_key(
    layout: LandingLayoutConfig,
    *,
    dataset: str,
    run_date: str,
    unit_slug: str,
    window_label: str,
) -> str:
    safe_unit = f"{window_label}__{unit_slug}".replace("/", "_").replace(",", "_")
    return render_template(
        layout.bronze_template,
        {"dataset": dataset, "run_date": run_date, "unit": safe_unit},
    )


def raw_key(
    layout: LandingLayoutConfig,
    *,
    dataset: str,
    run_date: str,
    unit_slug: str,
    window_label: str,
    part: int,
    ext: str,
) -> str:
    safe_unit = f"{window_label}__{unit_slug}".replace("/", "_").replace(",", "_")
    return f"raw/{dataset}/run_date={run_date}/{safe_unit}/part-{part:04d}.{ext}"


def manifest_key(
    layout: LandingLayoutConfig,
    *,
    dataset: str,
    run_date: str,
    run_id: str,
) -> str:
    return render_template(
        layout.runs_template,
        {"dataset": dataset, "run_date": run_date, "run_id": run_id},
    )
