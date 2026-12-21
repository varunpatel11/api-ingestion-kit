"""Thin Temporal schedule definitions for acme-source-sample."""

from __future__ import annotations

from source_kit.spec.models import SourceConfig
from source_kit.temporal.schedules import build_schedule
from temporalio.client import Schedule


def build_sample_schedules(cfg: SourceConfig) -> dict[str, Schedule]:
    return {
        s.id: build_schedule(s, task_queue=cfg.temporal.task_queue) for s in cfg.temporal.schedules
    }
