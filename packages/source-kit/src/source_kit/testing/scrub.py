"""Fixture scrubber ensuring recorded API payloads contain zero secrets."""

from __future__ import annotations

import re
from pathlib import Path

FORBIDDEN_FIXTURE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("Authorization header", re.compile(r'"authorization"\s*:', re.IGNORECASE)),
    ("Bearer token", re.compile(r"Bearer\s+[A-Za-z0-9._\-]{8,}", re.IGNORECASE)),
    (
        "Credential key/value",
        re.compile(
            r'"(?:api_key|apikey|access_token|refresh_token|client_secret|password)"\s*:\s*"(?!<REDACTED>)[^"]+"',
            re.IGNORECASE,
        ),
    ),
    ("AWS Presigned signature", re.compile(r"(?:X-Amz-Signature|Signature)=", re.IGNORECASE)),
)


def scrub_text(text: str) -> str:
    out = re.sub(
        r'("(?:api_key|apikey|access_token|refresh_token|client_secret|password)"\s*:\s*)"[^"]+"',
        r'\1"<REDACTED>"',
        text,
        flags=re.IGNORECASE,
    )
    out = re.sub(r"Bearer\s+[A-Za-z0-9._\-]+", "Bearer <REDACTED>", out, flags=re.IGNORECASE)
    out = re.sub(
        r"((?:X-Amz-Signature|Signature)=)[^&\s\"]+",
        r"\1<REDACTED>",
        out,
        flags=re.IGNORECASE,
    )
    return out


def find_unscrubbed_secrets(text: str) -> list[str]:
    hits: list[str] = []
    for label, pattern in FORBIDDEN_FIXTURE_PATTERNS:
        if pattern.search(text):
            hits.append(label)
    return hits


def assert_dir_scrubbed(fixtures_dir: Path) -> None:
    for path in sorted(fixtures_dir.rglob("*")):
        if path.is_file():
            content = path.read_text(encoding="utf-8", errors="replace")
            hits = find_unscrubbed_secrets(content)
            if hits:
                raise AssertionError(f"Unscrubbed secret(s) {hits} in fixture {path}")
