"""HTTP status classification and exponential backoff calculation."""

from __future__ import annotations

from source_kit.spec.models import RetryConfig


def is_retryable_status(status_code: int) -> bool:
    return status_code in (408, 429) or 500 <= status_code < 600


def parse_retry_after(header_val: str | None, *, max_s: float) -> float | None:
    if not header_val:
        return None
    try:
        val = float(header_val.strip())
    except ValueError:
        return None
    return max(0.0, min(val, max_s))


def compute_backoff(attempt: int, cfg: RetryConfig, retry_after_s: float | None = None) -> float:
    if retry_after_s is not None:
        return min(retry_after_s, cfg.max_retry_after_s)
    delay = cfg.backoff_initial_s * (2 ** max(0, attempt - 1))
    return float(min(delay, cfg.backoff_max_s))
