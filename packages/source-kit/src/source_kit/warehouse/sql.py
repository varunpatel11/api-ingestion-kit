"""SQL statement splitter and DQ metadata directive parsers."""

from __future__ import annotations

import re

_REQUIRES_RE = re.compile(r"^--\s*requires:\s*(.+)$", re.IGNORECASE | re.MULTILINE)
_TRACKED_RE = re.compile(r"^--\s*tracked:\s*(.+)$", re.IGNORECASE | re.MULTILINE)
_LINE_COMMENT_RE = re.compile(r"--[^\n]*")


def strip_comments(sql: str) -> str:
    return _LINE_COMMENT_RE.sub("", sql).strip()


def split_statements(sql: str) -> list[str]:
    """Split SQL text into executable statements ignoring trailing empty chunks."""
    parts: list[str] = []
    cur: list[str] = []
    in_single = False
    for ch in sql:
        if ch == "'":
            in_single = not in_single
        if ch == ";" and not in_single:
            stmt = "".join(cur).strip()
            if strip_comments(stmt):
                parts.append(stmt)
            cur = []
        else:
            cur.append(ch)
    tail = "".join(cur).strip()
    if strip_comments(tail):
        parts.append(tail)
    return parts


def parse_requires(sql: str) -> list[str]:
    tables: list[str] = []
    for m in _REQUIRES_RE.finditer(sql):
        tables.extend(t.strip() for t in m.group(1).split(",") if t.strip())
    return tables


def parse_tracked(sql: str) -> str | None:
    m = _TRACKED_RE.search(sql)
    return m.group(1).strip() if m else None
