"""Idempotent async export lifecycle backed by conditional S3 state markers."""

from __future__ import annotations

import csv
import io
import time
from collections.abc import Callable
from typing import Any

import httpx

from source_kit.errors import (
    DownloadError,
    ExportFailedError,
    ExportPendingError,
    SourceContractError,
)
from source_kit.http.client import HttpClient, select_json_path
from source_kit.http.download import DownloadedPayload, download_presigned
from source_kit.pagination.strategies import Page
from source_kit.spec.models import ExportSpec
from source_kit.spec.render import render_mapping, render_template


def parse_csv_by_header(raw_bytes: bytes, *, reserved_stamps: set[str]) -> list[dict[str, Any]]:
    """Parse CSV strictly by header name, never by column position."""
    text = raw_bytes.decode("utf-8")
    reader = csv.reader(io.StringIO(text))
    rows_iter = iter(reader)
    try:
        headers = next(rows_iter)
    except StopIteration:
        return []

    seen: set[str] = set()
    for h in headers:
        if not h or not h.strip():
            raise SourceContractError("Blank CSV header column is forbidden")
        if h.startswith("_") or h in reserved_stamps:
            raise SourceContractError(f"CSV header '{h}' collides with reserved stamp prefix")
        if h in seen:
            raise SourceContractError(f"Duplicate CSV header '{h}' is forbidden")
        seen.add(h)

    parsed: list[dict[str, Any]] = []
    for row_idx, values in enumerate(rows_iter, start=2):
        if len(values) > len(headers):
            raise SourceContractError(
                f"CSV row {row_idx} has {len(values)} columns, expected at most {len(headers)}"
            )
        padded = values + [None] * (len(headers) - len(values))
        record = {
            h: (None if (v == "" or v is None) else v) for h, v in zip(headers, padded, strict=True)
        }
        parsed.append(record)
    return parsed


def run_async_export(
    *,
    client: HttpClient,
    export_spec: ExportSpec,
    render_ctx: dict[str, Any],
    download_hosts: list[str],
    state_store: Any,
    marker_key: str,
    spends_quota: bool,
    record_shape: str,
    reserved_stamps: set[str],
    download_transport: httpx.BaseTransport | None = None,
    clock: Callable[[], float] | None = None,
    sleeper: Callable[[float], None] | None = None,
) -> Page:
    """Execute or resume a stateful async export without ever creating a duplicate export."""
    clk = clock or time.monotonic
    slp = sleeper or time.sleep

    existing = state_store.read_json(marker_key)
    export_id: str | None = existing.get("export_id") if existing else None

    if not export_id:
        # Step 1: Claim idempotency slot before spending quota / creating export
        marker_etag = state_store.put_marker_if_absent(marker_key, {"status": "creating"})
        c_req = export_spec.create
        c_path = render_template(c_req.path, render_ctx)
        c_params = render_mapping(c_req.params, render_ctx)
        c_body = render_mapping(c_req.json_body, render_ctx) if c_req.json_body else None
        c_resp = client.request(
            c_req.method,
            c_path,
            params=c_params,
            json_body=c_body,
            headers=c_req.headers,
            spends_quota=spends_quota,
        )
        export_id_val = select_json_path(c_resp.json(), export_spec.id_path)
        if not export_id_val:
            raise ExportFailedError("Async export creation did not return export_id")
        export_id = str(export_id_val)
        state_store.write_json(
            marker_key,
            {"status": "created", "export_id": export_id},
            expected_etag=marker_etag,
        )

    poll_ctx = {**render_ctx, "export_id": export_id}
    p_req = export_spec.poll
    p_path = render_template(p_req.path, poll_ctx)

    def _poll_until_ready() -> str:
        deadline = clk() + export_spec.poll_timeout_s
        while True:
            p_resp = client.request(p_req.method, p_path, headers=p_req.headers, spends_quota=False)
            body = p_resp.json()
            status = str(select_json_path(body, export_spec.status_path) or "")
            if status in export_spec.done_values:
                dl_url = select_json_path(body, export_spec.download_url_path)
                if not dl_url:
                    raise ExportFailedError("Completed export missing download_url")
                return str(dl_url)
            if status in export_spec.failed_values:
                raise ExportFailedError(f"Vendor export '{export_id}' failed")
            if clk() >= deadline:
                raise ExportPendingError(f"Export '{export_id}' still '{status}' at poll timeout")
            slp(export_spec.poll_interval_s)

    dl_url = _poll_until_ready()
    try:
        downloaded: DownloadedPayload = download_presigned(
            dl_url, allowed_hosts=download_hosts, transport=download_transport
        )
    except DownloadError as exc:
        if "expired" in str(exc).lower() or "403" in str(exc) or "410" in str(exc):
            # Re-poll for a fresh URL without ever calling create again
            dl_url = _poll_until_ready()
            downloaded = download_presigned(
                dl_url, allowed_hosts=download_hosts, transport=download_transport
            )
        else:
            raise

    if record_shape == "csv_row_by_header":
        records = parse_csv_by_header(downloaded.data, reserved_stamps=reserved_stamps)
        ctype = "text/csv"
    else:
        import json

        parsed_json = json.loads(downloaded.data.decode("utf-8"))
        records = (
            [dict(r) for r in parsed_json] if isinstance(parsed_json, list) else [dict(parsed_json)]
        )
        ctype = "application/json"

    return Page(
        raw_bytes=downloaded.data,
        content_type=ctype,
        records=records,
        page_number=1,
    )
