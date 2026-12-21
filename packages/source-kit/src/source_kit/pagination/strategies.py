"""All seven pagination strategies plus strict truncation/loop guards."""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

from source_kit.errors import PaginationError
from source_kit.http.client import HttpClient, select_json_path
from source_kit.spec.models import PaginationSpec

_LINK_NEXT_RE = re.compile(r'<([^>]+)>\s*;\s*rel=["\']?next["\']?', re.IGNORECASE)


@dataclass(frozen=True)
class Page:
    raw_bytes: bytes
    content_type: str
    records: list[dict[str, Any]]
    page_number: int


def _extract_records(body: Any, path: str) -> list[dict[str, Any]]:
    extracted = select_json_path(body, path)
    if extracted is None:
        return []
    if not isinstance(extracted, list):
        raise PaginationError(
            f"Expected list at records_path '{path}', got {type(extracted).__name__}"
        )
    return [dict(r) for r in extracted]


def iterate_paginated(
    *,
    client: HttpClient,
    method: str,
    path: str,
    params: dict[str, Any],
    json_body: dict[str, Any] | None,
    headers: dict[str, str],
    spec: PaginationSpec | None,
    records_path: str,
    spends_quota: bool = False,
) -> Iterator[Page]:
    """Yield Page objects across all configured pagination strategies."""
    if spec is None or spec.type == "none":
        resp = client.request(
            method,
            path,
            params=params,
            json_body=json_body,
            headers=headers,
            spends_quota=spends_quota,
        )
        recs = _extract_records(resp.json(), records_path)
        yield Page(
            raw_bytes=resp.content,
            content_type=resp.headers.get("content-type", "application/json"),
            records=recs,
            page_number=1,
        )
        return

    strategy = spec.type
    rec_path = spec.records_path or records_path

    if strategy == "offset":
        offset = 0
        total_fetched = 0
        expected_total: int | None = None
        for page_num in range(1, spec.max_pages + 1):
            p = {**params, spec.offset_param: offset, spec.limit_param: spec.page_size}
            resp = client.request(
                method,
                path,
                params=p,
                json_body=json_body,
                headers=headers,
                spends_quota=spends_quota,
            )
            body = resp.json()
            recs = _extract_records(body, rec_path)
            if expected_total is None and spec.total_path:
                raw_tot = select_json_path(body, spec.total_path)
                if raw_tot is not None:
                    expected_total = int(raw_tot)
            total_fetched += len(recs)
            yield Page(resp.content, "application/json", recs, page_num)
            if not recs or len(recs) < spec.page_size:
                if (
                    spec.verify_total
                    and expected_total is not None
                    and total_fetched < expected_total
                ):
                    raise PaginationError(
                        f"Short read: fetched {total_fetched} of {expected_total} records"
                    )
                return
            offset += len(recs)
            if expected_total is not None and total_fetched >= expected_total:
                return
        raise PaginationError(f"Exceeded max_pages={spec.max_pages} in offset pagination")

    if strategy == "page":
        for page_num in range(1, spec.max_pages + 1):
            p = {**params, spec.page_param: page_num, spec.size_param: spec.page_size}
            resp = client.request(
                method,
                path,
                params=p,
                json_body=json_body,
                headers=headers,
                spends_quota=spends_quota,
            )
            body = resp.json()
            recs = _extract_records(body, rec_path)
            yield Page(resp.content, "application/json", recs, page_num)
            total_pages = (
                select_json_path(body, spec.total_pages_path) if spec.total_pages_path else None
            )
            if total_pages is not None and page_num >= int(total_pages):
                return
            if not recs or len(recs) < spec.page_size:
                return
        raise PaginationError(f"Exceeded max_pages={spec.max_pages} in page pagination")

    if strategy == "cursor":
        seen_cursors: set[str] = set()
        cursor: str | None = None
        for page_num in range(1, spec.max_pages + 1):
            p = {**params, spec.size_param: spec.page_size}
            if cursor is not None:
                p[spec.cursor_param] = cursor
            resp = client.request(
                method,
                path,
                params=p,
                json_body=json_body,
                headers=headers,
                spends_quota=spends_quota,
            )
            body = resp.json()
            recs = _extract_records(body, rec_path)
            has_more = (
                bool(select_json_path(body, spec.has_more_path)) if spec.has_more_path else None
            )
            next_cursor = select_json_path(body, spec.cursor_path) if spec.cursor_path else None
            if not recs and has_more:
                raise PaginationError("Cursor pagination returned empty page with has_more=true")
            yield Page(resp.content, "application/json", recs, page_num)
            if has_more is False or not next_cursor:
                return
            next_str = str(next_cursor)
            if next_str in seen_cursors:
                raise PaginationError(f"Repeated cursor '{next_str}' detected")
            seen_cursors.add(next_str)
            cursor = next_str
        raise PaginationError(f"Exceeded max_pages={spec.max_pages} in cursor pagination")

    if strategy == "link_header":
        next_target: str | None = path
        current_params: dict[str, Any] | None = {**params, spec.size_param: spec.page_size}
        for page_num in range(1, spec.max_pages + 1):
            if next_target is None:
                return
            resp = client.request(
                method,
                next_target,
                params=current_params,
                json_body=json_body,
                headers=headers,
                spends_quota=spends_quota,
            )
            recs = _extract_records(resp.json(), rec_path)
            yield Page(resp.content, "application/json", recs, page_num)
            link_hdr = resp.headers.get("Link") or resp.headers.get("link") or ""
            m = _LINK_NEXT_RE.search(link_hdr)
            if not m:
                return
            next_url = m.group(1)
            parsed = urlparse(next_url)
            if parsed.hostname and parsed.hostname != client.base_host:
                raise PaginationError(f"Foreign host '{parsed.hostname}' in Link header")
            next_target = next_url
            current_params = None
        raise PaginationError(f"Exceeded max_pages={spec.max_pages} in link_header pagination")

    if strategy == "next_url":
        next_target = path
        current_params = {**params, spec.size_param: spec.page_size}
        for page_num in range(1, spec.max_pages + 1):
            resp = client.request(
                method,
                next_target,
                params=current_params,
                json_body=json_body,
                headers=headers,
                spends_quota=spends_quota,
            )
            body = resp.json()
            recs = _extract_records(body, rec_path)
            yield Page(resp.content, "application/json", recs, page_num)
            nxt = select_json_path(body, spec.next_url_path or "next")
            if not nxt:
                return
            next_url = str(nxt)
            parsed = urlparse(next_url)
            if parsed.hostname and parsed.hostname != client.base_host:
                raise PaginationError(f"Foreign host '{parsed.hostname}' in next_url")
            next_target = next_url
            current_params = None
        raise PaginationError(f"Exceeded max_pages={spec.max_pages} in next_url pagination")

    if strategy == "time_window":
        seen_windows: set[str] = set()
        cur_start = str(params.get(spec.start_param, ""))
        for page_num in range(1, spec.max_pages + 1):
            if cur_start in seen_windows:
                raise PaginationError("Time-window pagination stalled on repeated start")
            seen_windows.add(cur_start)
            p = {**params, spec.start_param: cur_start}
            resp = client.request(
                method,
                path,
                params=p,
                json_body=json_body,
                headers=headers,
                spends_quota=spends_quota,
            )
            body = resp.json()
            recs = _extract_records(body, rec_path)
            yield Page(resp.content, "application/json", recs, page_num)
            nxt = select_json_path(body, spec.next_url_path or "next_start")
            if not nxt:
                return
            cur_start = str(nxt)
        raise PaginationError(f"Exceeded max_pages={spec.max_pages} in time_window pagination")

    raise PaginationError(f"Unknown pagination strategy '{strategy}'")
