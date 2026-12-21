"""Deterministic unit planning: datasets x windows x fan-out Cartesian product."""

from __future__ import annotations

import itertools
from dataclasses import dataclass
from datetime import date

from source_kit.spec.models import DatasetConfig, SourceConfig
from source_kit.spec.render import render_template
from source_kit.windows import Window, plan_windows


@dataclass(frozen=True)
class UnitSpec:
    dataset: str
    stream: str
    window: Window
    fan_out: dict[str, str]
    unit_slug: str

    @property
    def unit_id(self) -> str:
        return f"{self.dataset}/{self.window.label}/{self.unit_slug}"


def _build_slug(fan_out: dict[str, str], template: str | None) -> str:
    if not fan_out:
        return "all"
    if template:
        return render_template(template, dict(fan_out))
    return ",".join(f"{k}={fan_out[k]}" for k in sorted(fan_out))


def plan_units(
    cfg: SourceConfig,
    *,
    run_date: date,
    datasets: list[str] | None = None,
    override_window: Window | None = None,
) -> list[UnitSpec]:
    """Expand enabled datasets into deterministic UnitSpec extraction items."""
    selected = set(datasets) if datasets else None
    units: list[UnitSpec] = []

    for ds in cfg.datasets:
        if not ds.enabled:
            continue
        if selected is not None and ds.dataset not in selected:
            continue

        windows = (
            [override_window]
            if override_window
            else plan_windows(ds.extract.window, run_date=run_date)
        )
        fan_items = _expand_fan_out(ds)
        for w in windows:
            for fo in fan_items:
                slug = _build_slug(fo, ds.extract.unit_template)
                units.append(
                    UnitSpec(
                        dataset=ds.dataset,
                        stream=ds.extract.stream,
                        window=w,
                        fan_out=fo,
                        unit_slug=slug,
                    )
                )
    return units


def _expand_fan_out(ds: DatasetConfig) -> list[dict[str, str]]:
    if not ds.extract.fan_out:
        return [{}]
    keys = list(ds.extract.fan_out.keys())
    value_lists = [ds.extract.fan_out[k] for k in keys]
    return [dict(zip(keys, combo, strict=True)) for combo in itertools.product(*value_lists)]
