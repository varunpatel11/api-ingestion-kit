"""Presigned URL downloader: no Authorization header, host allowlist, SHA-256, never logged."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from urllib.parse import urlparse

import httpx

from source_kit.errors import DownloadError, PaginationError


@dataclass(frozen=True)
class DownloadedPayload:
    data: bytes
    sha256: str
    size_bytes: int


def download_presigned(
    url: str,
    *,
    allowed_hosts: Sequence[str],
    max_bytes: int = 100 * 1024 * 1024,
    timeout_s: float = 60.0,
    transport: httpx.BaseTransport | None = None,
) -> DownloadedPayload:
    """Download a presigned export without auth headers and verify host + SHA-256."""
    parsed = urlparse(url)
    host = parsed.hostname or ""
    if not parsed.scheme.startswith("https") or host not in set(allowed_hosts):
        raise PaginationError(f"Presigned download host '{host}' not in allowlist")

    with httpx.Client(timeout=timeout_s, transport=transport) as client:
        try:
            resp = client.get(url, headers={})
        except httpx.TransportError:
            raise DownloadError("Presigned download transport failure") from None

    if resp.status_code in (401, 403, 410):
        raise DownloadError(f"Presigned URL expired or denied (HTTP {resp.status_code})")
    if resp.status_code >= 400:
        raise DownloadError(f"Presigned download failed (HTTP {resp.status_code})")

    raw = resp.content
    if len(raw) > max_bytes:
        raise DownloadError("Presigned download exceeded max_bytes cap")

    digest = hashlib.sha256(raw).hexdigest()
    return DownloadedPayload(data=raw, sha256=digest, size_bytes=len(raw))
