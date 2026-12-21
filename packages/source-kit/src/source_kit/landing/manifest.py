"""Run manifest Pydantic models (counts, keys, and SHA-256 checksums only)."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field


class FileRecord(BaseModel):
    key: str
    layer: Literal["raw", "bronze"]
    bytes: int = Field(ge=0)
    sha256: str


class UnitRecord(BaseModel):
    unit_id: str
    dataset: str
    status: Literal["landed", "skipped_existing", "empty", "failed"]
    rows: int = Field(default=0, ge=0)
    calls: int = Field(default=0, ge=0)
    quota_calls: int = Field(default=0, ge=0)
    throttled_calls: int = Field(default=0, ge=0)
    files: list[FileRecord] = Field(default_factory=list)
    error: str | None = None


class RunManifest(BaseModel):
    dataset: str
    source: str
    run_date: str
    run_id: str
    outcome: Literal["exported", "partial", "failed"]
    units_planned: int = Field(ge=0)
    landed: int = Field(ge=0)
    skipped_existing: int = Field(ge=0)
    empty: int = Field(ge=0)
    failed: int = Field(ge=0)
    stopped_early: bool = False
    rows: int = Field(ge=0)
    calls: int = Field(ge=0)
    quota_calls: int = Field(ge=0)
    throttled_calls: int = Field(ge=0)
    connector_version: str
    units: list[UnitRecord] = Field(default_factory=list)


def compute_outcome(
    units: list[UnitRecord], *, planned: int
) -> Literal["exported", "partial", "failed"]:
    """Determine exported | partial | failed according to API ingestion run semantics."""
    if planned == 0:
        return "exported"
    ok_count = sum(1 for u in units if u.status in ("landed", "skipped_existing", "empty"))
    if ok_count == planned:
        return "exported"
    if ok_count == 0:
        return "failed"
    return "partial"
