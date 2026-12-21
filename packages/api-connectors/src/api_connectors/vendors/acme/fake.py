"""Deterministic in-memory Acme Retail API simulator with fault injection."""

from __future__ import annotations

import csv
import io
import json
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qs, urlparse


@dataclass
class AcmeFake:
    """Deterministic fake backend for Acme Retail API (RFC 2606 .example host)."""

    valid_client_id: str = "acme-test-client-id"
    valid_client_secret: str = "acme-test-client-secret"
    quota_remaining: int = 50
    fault: str | None = None
    rate_limit_failures_remaining: int = 0
    token_counter: int = 0
    active_tokens: set[str] = field(default_factory=set)
    exports: dict[str, dict[str, Any]] = field(default_factory=dict)
    export_seq: int = 0
    expired_dl_once: bool = False

    stores_data: list[dict[str, Any]] = field(
        default_factory=lambda: [
            {"store_id": "ST-01", "name": "Auckland Central", "region": "north", "currency": "NZD"},
            {"store_id": "ST-02", "name": "Sydney Harbour", "region": "south", "currency": "AUD"},
            {"store_id": "ST-03", "name": "Wellington Quay", "region": "north", "currency": "NZD"},
            {"store_id": "ST-04", "name": "Melbourne Dock", "region": "south", "currency": "AUD"},
        ]
    )
    products_data: list[dict[str, Any]] = field(
        default_factory=lambda: [
            {
                "product_id": "PR-101",
                "sku": "SKU-101",
                "title": "AeroPulse Earbuds",
                "category": "Audio",
            },
            {
                "product_id": "PR-102",
                "sku": "SKU-102",
                "title": "NovaBlock Robotics",
                "category": "Toys",
            },
            {
                "product_id": "PR-103",
                "sku": "SKU-103",
                "title": "HydroPeak Flask",
                "category": "Outdoors",
            },
        ]
    )
    orders_data: list[dict[str, Any]] = field(
        default_factory=lambda: [
            {
                "order_id": "ORD-1001",
                "store_id": "ST-01",
                "updated_at": "2026-11-29T10:00:00Z",
                "status": "completed",
                "lines": [
                    {"line_number": 1, "product_id": "PR-101", "qty": 2, "unit_price": 149.5}
                ],
            },
            {
                "order_id": "ORD-1002",
                "store_id": "ST-02",
                "updated_at": "2026-11-30T11:30:00Z",
                "status": "completed",
                "lines": [{"line_number": 1, "product_id": "PR-102", "qty": 1, "unit_price": 89.0}],
            },
            {
                "order_id": "ORD-1003",
                "store_id": "ST-03",
                "updated_at": "2026-12-01T09:15:00Z",
                "status": "completed",
                "lines": [{"line_number": 1, "product_id": "PR-103", "qty": 3, "unit_price": 34.0}],
            },
        ]
    )

    def __post_init__(self) -> None:
        if self.fault == "rate_limit" and self.rate_limit_failures_remaining == 0:
            self.rate_limit_failures_remaining = 3

    def handle_api(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        body_bytes: bytes = b"",
    ) -> tuple[int, dict[str, str], bytes]:
        hdrs = {k.lower(): v for k, v in (headers or {}).items()}
        parsed = urlparse(url)
        path = parsed.path
        qs = parse_qs(parsed.query)

        if method == "POST" and path == "/oauth/token":
            form = parse_qs(body_bytes.decode("utf-8"))
            cid = form.get("client_id", [""])[0]
            csec = form.get("client_secret", [""])[0]
            if cid != self.valid_client_id or csec != self.valid_client_secret:
                return 401, {"content-type": "application/json"}, b'{"error":"invalid_client"}'
            self.token_counter += 1
            tok = f"acme-tok-{self.token_counter}"
            self.active_tokens.add(tok)
            payload = json.dumps({"access_token": tok, "expires_in": 3600}).encode("utf-8")
            return 200, {"content-type": "application/json"}, payload

        auth_val = hdrs.get("authorization", "")
        token_ok = (
            auth_val.startswith("Bearer ")
            and auth_val.removeprefix("Bearer ") in self.active_tokens
        )
        if not token_ok:
            return 401, {"content-type": "application/json"}, b'{"error":"unauthorized"}'

        if self.rate_limit_failures_remaining > 0:
            self.rate_limit_failures_remaining -= 1
            return (
                429,
                {"content-type": "application/json", "Retry-After": "0.01"},
                b'{"error":"rate_limited"}',
            )

        if method == "GET" and path == "/v1/stores":
            offset = int(qs.get("offset", ["0"])[0])
            limit = int(qs.get("limit", ["100"])[0])
            slice_rows = self.stores_data[offset : offset + limit]
            body = json.dumps({"data": slice_rows, "total": len(self.stores_data)}).encode("utf-8")
            return 200, {"content-type": "application/json"}, body

        if method == "GET" and path == "/v1/products":
            page = int(qs.get("page", ["1"])[0])
            per_page = int(qs.get("per_page", ["50"])[0])
            start = (page - 1) * per_page
            slice_rows = self.products_data[start : start + per_page]
            resp_hdrs = {"content-type": "application/json"}
            if start + per_page < len(self.products_data):
                next_url = (
                    f"https://api.acme.example/v1/products?page={page + 1}&per_page={per_page}"
                )
                resp_hdrs["Link"] = f'<{next_url}>; rel="next"'
            return 200, resp_hdrs, json.dumps(slice_rows).encode("utf-8")

        if method == "GET" and path == "/v1/orders":
            since = qs.get("updated_since", [""])[0]
            until = qs.get("updated_until", ["9999"])[0]
            filtered = [
                o
                for o in self.orders_data
                if (not since or o["updated_at"] >= since) and o["updated_at"] < until
            ]
            limit = int(qs.get("limit", ["200"])[0])
            cursor_str = qs.get("cursor", ["0"])[0]
            idx = int(cursor_str)
            slice_rows = filtered[idx : idx + limit]
            has_more = (idx + limit) < len(filtered)
            next_c = str(idx + limit) if has_more else None
            body = json.dumps(
                {"data": slice_rows, "next_cursor": next_c, "has_more": has_more}
            ).encode("utf-8")
            return 200, {"content-type": "application/json"}, body

        if method == "POST" and path == "/v1/exports":
            if self.quota_remaining <= 0:
                return (
                    429,
                    {"content-type": "application/json"},
                    b'{"error":"quota_exhausted"}',
                )
            self.quota_remaining -= 1
            self.export_seq += 1
            req_json = json.loads(body_bytes.decode("utf-8") or "{}")
            exp_id = f"exp-{self.export_seq:04d}"
            self.exports[exp_id] = {
                "export_id": exp_id,
                "date_from": req_json.get("date_from", "2026-11-30"),
                "store_region": req_json.get("store_region", "north"),
                "polls": 0,
            }
            return (
                202,
                {"content-type": "application/json"},
                json.dumps({"export_id": exp_id}).encode("utf-8"),
            )

        if method == "GET" and path.startswith("/v1/exports/"):
            exp_id = path.rsplit("/", 1)[-1]
            exp_rec = self.exports.get(exp_id)
            if not exp_rec:
                return 404, {"content-type": "application/json"}, b'{"error":"not_found"}'
            exp_rec["polls"] += 1
            if self.fault == "export_fail":
                return (
                    200,
                    {"content-type": "application/json"},
                    json.dumps({"export_id": exp_id, "status": "failed"}).encode("utf-8"),
                )
            if exp_rec["polls"] == 1:
                return (
                    200,
                    {"content-type": "application/json"},
                    json.dumps({"export_id": exp_id, "status": "running"}).encode("utf-8"),
                )
            dl_url = f"https://files.acme.example/downloads/{exp_id}.csv?v={exp_rec['polls']}"
            return (
                200,
                {"content-type": "application/json"},
                json.dumps(
                    {"export_id": exp_id, "status": "completed", "download_url": dl_url}
                ).encode("utf-8"),
            )

        return 404, {"content-type": "application/json"}, b'{"error":"unknown_route"}'

    def handle_download(self, url: str, headers: dict[str, str] | None = None) -> tuple[int, bytes]:
        # Presigned download must NOT receive Authorization header
        hdrs = {k.lower(): v for k, v in (headers or {}).items()}
        if "authorization" in hdrs:
            return 400, b"Authorization header forbidden on presigned URL"

        if self.fault == "expired_download_url" and not self.expired_dl_once:
            self.expired_dl_once = True
            return 403, b"Presigned URL expired"

        parsed = urlparse(url)
        exp_id = parsed.path.rsplit("/", 1)[-1].removesuffix(".csv")
        exp_rec = self.exports.get(exp_id, {"date_from": "2026-11-30", "store_region": "north"})
        region = exp_rec["store_region"]
        sale_date = exp_rec["date_from"]

        buf = io.StringIO()
        writer = csv.writer(buf)
        if self.fault == "drop_column" and region == "north":
            # Missing currency column in north (NZ) -> CSV-by-header keeps None, never shifts!
            writer.writerow(["sale_date", "store_id", "product_id", "units", "net_sales"])
            writer.writerow([sale_date, "ST-01", "PR-101", "12", "1794.00"])
        else:
            writer.writerow(
                ["sale_date", "store_id", "product_id", "currency", "units", "net_sales"]
            )
            cur = "NZD" if region == "north" else "AUD"
            st = "ST-01" if region == "north" else "ST-02"
            writer.writerow([sale_date, st, "PR-101", cur, "12", "1794.00"])
            writer.writerow([sale_date, st, "PR-102", cur, "5", "445.00"])

        return 200, buf.getvalue().encode("utf-8")
