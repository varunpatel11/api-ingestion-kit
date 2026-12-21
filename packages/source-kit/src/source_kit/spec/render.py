"""Safe deterministic brace-token renderer (zero eval, zero Jinja)."""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import Any

from source_kit.errors import ConfigError

_TOKEN_RE = re.compile(r"\{([^{}]+)\}")


def _format_value(val: Any, fmt: str | None) -> str:
    if fmt is not None:
        if isinstance(val, (date, datetime)):
            return val.strftime(fmt)
        raise ConfigError(f"Format specifier ':{fmt}' is only valid for date/datetime tokens")
    if isinstance(val, datetime):
        return val.strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(val, date):
        return val.strftime("%Y-%m-%d")
    return str(val)


def render_template(template: str, ctx: dict[str, Any]) -> str:
    """Render allowlisted brace tokens like {window.start:%Y-%m-%d} or {unit.region}."""

    def _replace(match: re.Match[str]) -> str:
        raw_expr = match.group(1).strip()
        if ":" in raw_expr:
            key, fmt = raw_expr.split(":", 1)
        else:
            key, fmt = raw_expr, None

        if key in ctx:
            return _format_value(ctx[key], fmt)

        if "." in key:
            prefix, subkey = key.split(".", 1)
            container = ctx.get(prefix)
            if isinstance(container, dict) and subkey in container:
                return _format_value(container[subkey], fmt)
            if hasattr(container, subkey):
                return _format_value(getattr(container, subkey), fmt)

        raise ConfigError(f"Unknown or disallowed template token '{{{raw_expr}}}'")

    return _TOKEN_RE.sub(_replace, template)


def render_mapping(data: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
    """Recursively render string values inside a parameter/JSON mapping."""
    out: dict[str, Any] = {}
    for k, v in data.items():
        if isinstance(v, str):
            out[k] = render_template(v, ctx)
        elif isinstance(v, dict):
            out[k] = render_mapping(v, ctx)
        else:
            out[k] = v
    return out
