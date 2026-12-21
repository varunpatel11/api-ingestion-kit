"""Deterministic extraction window planning and backfill chunking."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

from source_kit.errors import ConfigError
from source_kit.spec.models import WindowSpec


@dataclass(frozen=True)
class Window:
    start: date
    end: date  # exclusive upper bound

    @property
    def end_inclusive(self) -> date:
        return self.end - timedelta(days=1)

    @property
    def label(self) -> str:
        if self.start == self.end_inclusive:
            return self.start.isoformat()
        return f"{self.start.isoformat()}__{self.end_inclusive.isoformat()}"


def _month_bounds(d: date) -> tuple[date, date]:
    start = d.replace(day=1)
    if start.month == 12:
        end = date(start.year + 1, 1, 1)
    else:
        end = date(start.year, start.month + 1, 1)
    return start, end


def _split_max_days(start: date, end: date, max_days: int) -> list[Window]:
    out: list[Window] = []
    cur = start
    while cur < end:
        nxt = min(end, cur + timedelta(days=max_days))
        out.append(Window(start=cur, end=nxt))
        cur = nxt
    return out


def plan_windows(spec: WindowSpec, *, run_date: date) -> list[Window]:
    """Compute ordered extraction windows for run_date respecting lag, lookback, and earliest."""
    target = run_date - timedelta(days=spec.lag_days)
    earliest_d = date.fromisoformat(spec.earliest) if spec.earliest else None

    if spec.granularity == "snapshot":
        return [Window(start=target, end=target + timedelta(days=1))]

    if spec.granularity == "day":
        windows: list[Window] = []
        for offset in range(spec.lookback_days, -1, -1):
            d = target - timedelta(days=offset)
            if earliest_d and d < earliest_d:
                continue
            windows.append(Window(start=d, end=d + timedelta(days=1)))
        return windows

    if spec.granularity in ("week_sun", "week_mon"):
        # weekday(): Mon=0..Sun=6
        start_wd = 6 if spec.granularity == "week_sun" else 0
        days_since = (target.weekday() - start_wd) % 7
        w_start = target - timedelta(days=days_since)
        weeks: list[Window] = []
        for offset in range(spec.lookback_days, -1, -1):
            s = w_start - timedelta(days=7 * offset)
            e = s + timedelta(days=7)
            if earliest_d and e <= earliest_d:
                continue
            if earliest_d and s < earliest_d:
                s = earliest_d
            weeks.extend(_split_max_days(s, e, spec.max_window_days))
        return weeks

    if spec.granularity == "month":
        m_start, m_end = _month_bounds(target)
        if earliest_d and m_start < earliest_d:
            m_start = earliest_d
        if m_start >= m_end:
            return []
        return _split_max_days(m_start, m_end, spec.max_window_days)

    raise ConfigError(f"Unsupported window granularity '{spec.granularity}'")


def plan_backfill_chunks(start: date, end: date, *, chunk: str = "month") -> list[Window]:
    """Split [start, end) into deterministic chronological backfill chunks."""
    if start >= end:
        raise ConfigError(f"Backfill start {start} must be before end {end}")
    chunks: list[Window] = []
    cur = start
    while cur < end:
        if chunk == "day":
            nxt = min(end, cur + timedelta(days=1))
        elif chunk == "week":
            nxt = min(end, cur + timedelta(days=7))
        elif chunk == "month":
            _, m_end = _month_bounds(cur)
            nxt = min(end, m_end)
        else:
            raise ConfigError(f"Unsupported backfill chunk '{chunk}'")
        chunks.append(Window(start=cur, end=nxt))
        cur = nxt
    return chunks
