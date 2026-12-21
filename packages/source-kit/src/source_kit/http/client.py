"""Guarded synchronous HTTP client enforcing allowlist, auth, rate, quota, and redaction."""

from __future__ import annotations

import fnmatch
import time
from collections.abc import Callable
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx

from source_kit.auth.base import AuthProvider
from source_kit.auth.static import NoAuth
from source_kit.errors import (
    APIError,
    AuthenticationError,
    AuthorizationError,
    ConfigError,
    NotFoundError,
    PaginationError,
    QuotaExhaustedError,
    RateLimitError,
    RequestRejected,
)
from source_kit.http.ratelimit import QuotaBudget, TokenBucket
from source_kit.http.retry import compute_backoff, is_retryable_status, parse_retry_after
from source_kit.redact import redact
from source_kit.spec.models import LimitsSpec, QuotaMarker, ReadOnlySpec


def select_json_path(payload: Any, path: str) -> Any:
    """Resolve a dotted JSON path such as 'result.items' or '$'."""
    if path == "$":
        return payload
    cur = payload
    for part in path.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return None
    return cur


class HttpClient:
    """Single outbound HTTP path for all connectors."""

    def __init__(
        self,
        *,
        base_url: str,
        auth: AuthProvider | None = None,
        limits: LimitsSpec | None = None,
        read_only: ReadOnlySpec | None = None,
        transport: httpx.BaseTransport | None = None,
        quota_budget: QuotaBudget | None = None,
        rate_limiter: TokenBucket | None = None,
        sleeper: Callable[[float], None] | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.base_host = urlparse(self.base_url).hostname or ""
        self.auth: AuthProvider = auth or NoAuth()
        self.limits = limits or LimitsSpec()
        self.read_only = read_only or ReadOnlySpec()
        self.quota_budget = quota_budget or QuotaBudget()
        self._sleep = sleeper or time.sleep
        self.rate_limiter = rate_limiter or TokenBucket(
            rate_per_s=self.limits.rate_per_s,
            burst=self.limits.burst,
            sleeper=self._sleep,
        )
        self._client = httpx.Client(
            base_url=self.base_url,
            timeout=self.limits.timeout_s,
            transport=transport,
        )
        self.calls = 0
        self.quota_calls = 0
        self.throttled_calls = 0

    def close(self) -> None:
        self._client.close()

    def _check_allowlist(self, method: str, path_or_url: str) -> str:
        parsed = urlparse(path_or_url)
        if parsed.scheme and parsed.hostname and parsed.hostname != self.base_host:
            raise PaginationError(
                f"Refused request to foreign host '{parsed.hostname}' (expected '{self.base_host}')"
            )
        rel_path = parsed.path or "/"
        upper_method = method.upper()
        if not self.read_only.allow:
            return rel_path
        for rule in self.read_only.allow:
            if rule.method == upper_method and fnmatch.fnmatch(rel_path, rule.path):
                return rel_path
        raise ConfigError(f"Read-only allowlist refused ({upper_method} {rel_path})")

    def raw_post(
        self,
        path_or_url: str,
        *,
        data: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> httpx.Response:
        """Internal unauthenticated POST for OAuth2 token exchange (still allowlist-checked)."""
        self._check_allowlist("POST", path_or_url)
        url = (
            path_or_url
            if path_or_url.startswith("https://")
            else urljoin(self.base_url + "/", path_or_url.lstrip("/"))
        )
        self.calls += 1
        return self._client.post(url, data=data, headers=headers)

    def _matches_quota_marker(self, resp: httpx.Response, markers: list[QuotaMarker]) -> bool:
        for m in markers:
            if resp.status_code != m.status:
                continue
            try:
                body = resp.json()
            except ValueError:
                continue
            if str(select_json_path(body, m.json_path)) == m.equals:
                return True
        return False

    def request(
        self,
        method: str,
        path_or_url: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        spends_quota: bool = False,
    ) -> httpx.Response:
        """Execute a policy-checked, rate-limited, redacted HTTP request."""
        self._check_allowlist(method, path_or_url)

        if spends_quota:
            self.quota_budget.reserve(1)

        max_attempts = 1 if spends_quota else self.limits.retry.max_attempts
        replayed_auth = False

        for attempt in range(1, max_attempts + 1):
            req_headers = dict(headers or {})
            req_params = dict(params or {})
            self.auth.apply(req_headers, req_params, client=self)

            self.rate_limiter.acquire()
            self.calls += 1
            if spends_quota and attempt == 1:
                self.quota_calls += 1

            url = (
                path_or_url
                if path_or_url.startswith("https://")
                else urljoin(self.base_url + "/", path_or_url.lstrip("/"))
            )

            try:
                resp = self._client.request(
                    method.upper(),
                    url,
                    params=req_params or None,
                    json=json_body,
                    headers=req_headers or None,
                )
            except httpx.TransportError as exc:
                if attempt < max_attempts:
                    self._sleep(compute_backoff(attempt, self.limits.retry))
                    continue
                raise APIError(f"Transport failure: {redact(str(exc))}") from None

            if len(resp.content) > self.limits.max_response_bytes:
                raise APIError("Response size exceeded max_response_bytes cap")

            if resp.status_code == 401:
                if self.auth.supports_replay and not replayed_auth:
                    replayed_auth = True
                    if self.auth.on_unauthorized(client=self):
                        # Replay immediately within same logical call
                        req_headers_2 = dict(headers or {})
                        req_params_2 = dict(params or {})
                        self.auth.apply(req_headers_2, req_params_2, client=self)
                        self.calls += 1
                        resp = self._client.request(
                            method.upper(),
                            url,
                            params=req_params_2 or None,
                            json=json_body,
                            headers=req_headers_2 or None,
                        )
                        if resp.status_code < 400:
                            return resp
                raise AuthenticationError(f"Unauthorized (HTTP {resp.status_code})")

            if resp.status_code == 403:
                raise AuthorizationError("Forbidden (HTTP 403)")
            if resp.status_code == 404:
                raise NotFoundError(f"Resource not found ({self._check_allowlist(method, url)})")

            if self._matches_quota_marker(resp, self.limits.quota_markers):
                raise QuotaExhaustedError("Vendor quota exhausted")

            if resp.status_code == 429:
                self.throttled_calls += 1
                ra = parse_retry_after(
                    resp.headers.get("Retry-After"),
                    max_s=self.limits.retry.max_retry_after_s,
                )
                if attempt < max_attempts:
                    self._sleep(compute_backoff(attempt, self.limits.retry, retry_after_s=ra))
                    continue
                raise RateLimitError("Rate limited (HTTP 429)", retry_after_s=ra)

            if is_retryable_status(resp.status_code):
                if attempt < max_attempts:
                    self._sleep(compute_backoff(attempt, self.limits.retry))
                    continue
                raise APIError(f"Upstream HTTP {resp.status_code}")

            if 400 <= resp.status_code < 500:
                raise RequestRejected(f"Request rejected (HTTP {resp.status_code})")

            return resp

        raise APIError("Exhausted HTTP attempts")
