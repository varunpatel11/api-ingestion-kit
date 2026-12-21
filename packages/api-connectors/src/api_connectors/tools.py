"""Read-only GET stream tool wrappers for AI agents and MCP servers."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import httpx
from source_kit.spec.models import StreamSpec

from api_connectors.registry import default_registry


def make_tools(
    connector_name: str,
    *,
    secret: dict[str, Any],
    transport: httpx.BaseTransport | None = None,
) -> dict[str, Callable[..., str]]:
    """Build JSON-returning read-only GET tool functions (excludes quota-spending exports)."""
    connector = default_registry().get(connector_name)
    tools: dict[str, Callable[..., str]] = {}

    for stream_name, stream_spec in connector.streams().items():
        if stream_spec.spends_quota or stream_spec.export is not None:
            continue
        if stream_spec.request is None or stream_spec.request.method != "GET":
            continue

        def _make_fn(
            s_name: str = stream_name,
            _spec: StreamSpec = stream_spec,
        ) -> Callable[..., str]:
            def _tool(
                window_start: str | None = None,
                window_end: str | None = None,
                limit: int = 100,
            ) -> str:
                capped = max(1, min(limit, 1000))
                ctx: dict[str, Any] = {}
                if window_start and window_end:
                    from datetime import date

                    from source_kit.windows import Window

                    ctx["window"] = Window(
                        start=date.fromisoformat(window_start),
                        end=date.fromisoformat(window_end),
                    )
                session = connector.open(secret=secret, transport=transport)
                try:
                    rows: list[dict[str, Any]] = []
                    for page in session.read(s_name, render_ctx=ctx):
                        rows.extend(page.records)
                        if len(rows) >= capped:
                            break
                    return json.dumps(rows[:capped], sort_keys=True)
                finally:
                    session.close()

            _tool.__name__ = f"{connector_name}_{s_name}"
            _tool.__doc__ = f"Read-only GET stream '{s_name}' from connector '{connector_name}'."
            return _tool

        fn = _make_fn()
        tools[fn.__name__] = fn

    return tools
