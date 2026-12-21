"""URL and credential redaction helpers for logs, exceptions, and manifests."""

from __future__ import annotations

import re

_URL_RE = re.compile(r"https?://[^\s'\"<>]+", re.IGNORECASE)
_BEARER_RE = re.compile(r"(Bearer\s+)[A-Za-z0-9._\-~+/=]+", re.IGNORECASE)
_BASIC_RE = re.compile(r"(Basic\s+)[A-Za-z0-9+/=]+", re.IGNORECASE)
_KV_SECRET_RE = re.compile(
    r"((?:client_secret|api_key|apikey|access_token|refresh_token|password|x-amz-signature|signature)"
    r"\s*[=:]\s*)([^\s&,'\"\}]+)",
    re.IGNORECASE,
)
_PREFIXED_TOKEN_RE = re.compile(r"\b(?:sk-|ghp_|gho_)[A-Za-z0-9_\-]+\b")


def redact(text: str) -> str:
    """Scrub URLs, auth headers, query signatures, and secret tokens from text."""
    if not text:
        return text
    out = _BEARER_RE.sub(r"\1<token>", text)
    out = _BASIC_RE.sub(r"\1<token>", out)
    out = _KV_SECRET_RE.sub(r"\1<token>", out)
    out = _PREFIXED_TOKEN_RE.sub("<token>", out)
    out = _URL_RE.sub("<url>", out)
    return out
