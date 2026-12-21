"""Pydantic v2 schemas for ConnectorSpec, SourceConfig, and Dataset Contracts."""

from __future__ import annotations

import re
from typing import Any, Literal

from pydantic import BaseModel, Field, model_validator

_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")


class RetryConfig(BaseModel):
    max_attempts: int = Field(default=4, ge=1, le=10)
    backoff_initial_s: float = Field(default=1.0, ge=0.0)
    backoff_max_s: float = Field(default=30.0, ge=0.0)
    max_retry_after_s: float = Field(default=60.0, ge=0.0)


class QuotaMarker(BaseModel):
    status: int = 429
    json_path: str
    equals: str


class LimitsSpec(BaseModel):
    rate_per_s: float = Field(default=5.0, gt=0.0)
    burst: int = Field(default=2, ge=1)
    timeout_s: float = Field(default=60.0, gt=0.0)
    max_response_bytes: int = Field(default=50 * 1024 * 1024, gt=0)
    retry: RetryConfig = Field(default_factory=RetryConfig)
    quota_markers: list[QuotaMarker] = Field(default_factory=list)


class AllowRule(BaseModel):
    method: Literal["GET", "POST", "HEAD"]
    path: str


class ReadOnlySpec(BaseModel):
    allow: list[AllowRule] = Field(default_factory=list)


class AuthSpec(BaseModel):
    type: Literal[
        "none",
        "api_key",
        "bearer",
        "basic",
        "oauth2_client_credentials",
        "oauth2_refresh_token",
    ]
    header_name: str = "Authorization"
    header_format: str = "{token}"
    query_param: str | None = None
    token_url: str | None = None
    client_auth: Literal["body", "basic"] = "body"
    refresh_margin_s: int = Field(default=60, ge=0)
    secret_fields: dict[str, str] = Field(default_factory=dict)


class RequestSpec(BaseModel):
    method: Literal["GET", "POST"] = "GET"
    path: str
    params: dict[str, Any] = Field(default_factory=dict)
    json_body: dict[str, Any] | None = Field(default=None, alias="json")
    headers: dict[str, str] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}


class PaginationSpec(BaseModel):
    type: Literal[
        "none",
        "offset",
        "page",
        "cursor",
        "link_header",
        "next_url",
        "time_window",
    ]
    offset_param: str = "offset"
    page_param: str = "page"
    limit_param: str = "limit"
    size_param: str = "limit"
    cursor_param: str = "cursor"
    page_size: int = Field(default=100, ge=1)
    max_pages: int = Field(default=500, ge=1)
    records_path: str = "data"
    total_path: str | None = None
    total_pages_path: str | None = None
    verify_total: bool = False
    cursor_path: str | None = None
    has_more_path: str | None = None
    next_url_path: str | None = None
    start_param: str = "start"
    end_param: str = "end"


class ExportSpec(BaseModel):
    create: RequestSpec
    id_path: str = "export_id"
    poll: RequestSpec
    status_path: str = "status"
    done_values: list[str] = Field(default_factory=lambda: ["completed"])
    failed_values: list[str] = Field(default_factory=lambda: ["failed"])
    download_url_path: str = "download_url"
    download_url_ttl_s: int = Field(default=600, gt=0)
    poll_interval_s: float = Field(default=1.0, ge=0.0)
    poll_timeout_s: float = Field(default=900.0, gt=0.0)
    format: Literal["json", "csv"] = "csv"


class StreamSpec(BaseModel):
    request: RequestSpec | None = None
    pagination: PaginationSpec | None = None
    export: ExportSpec | None = None
    records_path: str = "data"
    record_shape: Literal["json_object", "csv_row_by_header"] = "json_object"
    required_fields: list[str] = Field(default_factory=list)
    spends_quota: bool = False

    @model_validator(mode="after")
    def _validate_mode(self) -> StreamSpec:
        if self.pagination is not None and self.export is not None:
            raise ValueError("StreamSpec cannot set both 'pagination' and 'export'")
        if self.export is None and self.request is None:
            raise ValueError("StreamSpec requires 'request' when 'export' is not set")
        return self


class ConnectorSpec(BaseModel):
    name: str
    version: int = Field(ge=1)
    base_url: str
    auth: AuthSpec
    limits: LimitsSpec = Field(default_factory=LimitsSpec)
    read_only: ReadOnlySpec = Field(default_factory=ReadOnlySpec)
    download_hosts: list[str] = Field(default_factory=list)
    streams: dict[str, StreamSpec]

    @model_validator(mode="after")
    def _validate_spec(self) -> ConnectorSpec:
        if not _NAME_RE.match(self.name):
            raise ValueError(f"Invalid connector name '{self.name}'")
        if not self.base_url.startswith("https://"):
            raise ValueError("Connector base_url must use https://")
        return self


class SecretRef(BaseModel):
    name: str
    region: str = "ap-southeast-2"
    writable: bool = False


class SourceMeta(BaseModel):
    name: str
    system: str
    connector: str
    secret: SecretRef
    allowed_secret_prefixes: list[str] = Field(default_factory=list)
    aws_region: str = "ap-southeast-2"

    @model_validator(mode="after")
    def _check_secret_prefix(self) -> SourceMeta:
        prefixes = self.allowed_secret_prefixes or [f"{self.name}/"]
        self.allowed_secret_prefixes = prefixes
        if not any(self.secret.name.startswith(p) for p in prefixes):
            raise ValueError(f"Secret '{self.secret.name}' must start with one of {prefixes}")
        return self


class LandingConfig(BaseModel):
    bucket: str
    external_location: str = "landing"


class LandingLayoutConfig(BaseModel):
    format: Literal["jsonl"] = "jsonl"
    common_stamps: list[str] = Field(
        default_factory=lambda: [
            "_run_id",
            "_run_date",
            "_extracted_at",
            "_batch_id",
            "_window_start",
            "_window_end",
        ]
    )
    raw_template: str = "raw/{dataset}/run_date={run_date}/{unit}/part-{part:04d}.{ext}"
    bronze_template: str = "bronze/{dataset}/run_date={run_date}/{unit}.jsonl"
    runs_template: str = "_runs/run_date={run_date}/{dataset}-{run_id}.json"


class ScheduleConfig(BaseModel):
    id: str
    cron: str
    tz: str = "UTC"
    datasets: list[str]
    enabled: bool = False
    catchup: str = "1d"


class TemporalConfig(BaseModel):
    namespace: str | None = None
    task_queue: str
    workflow: str = "IngestWorkflow"
    max_parallel_units: int = Field(default=1, ge=1)
    silver_refresh: Literal["workflow", "schedule"] = "workflow"
    schedules: list[ScheduleConfig] = Field(default_factory=list)


class WindowSpec(BaseModel):
    granularity: Literal["snapshot", "day", "week_sun", "week_mon", "month"] = "snapshot"
    lag_days: int = Field(default=0, ge=0)
    lookback_days: int = Field(default=0, ge=0)
    max_window_days: int = Field(default=31, ge=1)
    earliest: str | None = None
    backfill_chunk: Literal["day", "week", "month"] = "month"


class ExtractConfig(BaseModel):
    stream: str
    params: dict[str, Any] = Field(default_factory=dict)
    window: WindowSpec = Field(default_factory=WindowSpec)
    fan_out: dict[str, list[str]] = Field(default_factory=dict)
    unit_template: str | None = None
    keep_raw: bool = True
    max_calls_per_run: int | None = Field(default=None, ge=1)


class DatasetConfig(BaseModel):
    dataset: str
    contract: str
    enabled: bool = True
    bronze_table: str
    silver_table: str
    landing_prefix: str
    grain: list[str]
    cadence_cron: str = "0 5 * * *"
    max_age: str = "48h"
    extract: ExtractConfig


class DefaultsConfig(BaseModel):
    keep_raw: bool = True
    max_calls_per_run: int = Field(default=500, ge=1)


class SourceConfig(BaseModel):
    catalog: str
    source: SourceMeta
    landing: LandingConfig
    landing_layout: LandingLayoutConfig = Field(default_factory=LandingLayoutConfig)
    temporal: TemporalConfig
    defaults: DefaultsConfig = Field(default_factory=DefaultsConfig)
    datasets: list[DatasetConfig]

    def dataset_map(self) -> dict[str, DatasetConfig]:
        return {d.dataset: d for d in self.datasets}


class ContractColumn(BaseModel):
    name: str
    type: str
    nullable: bool = True


class ContractTarget(BaseModel):
    catalog: str
    bronze_table: str
    silver_table: str


class ContractLoad(BaseModel):
    mode: Literal["append_snapshot", "append_incremental"]
    grain: list[str]


class ContractSpec(BaseModel):
    dataset: str
    description: str
    target: ContractTarget
    load: ContractLoad
    columns: list[ContractColumn]
