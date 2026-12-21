"""DeclarativeRestConnector and DeclarativeSession."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
from source_kit.auth.base import build_auth
from source_kit.errors import ConfigError
from source_kit.http.client import HttpClient
from source_kit.http.ratelimit import QuotaBudget
from source_kit.pagination.async_export import run_async_export
from source_kit.pagination.strategies import Page, iterate_paginated
from source_kit.spec.loader import load_connector_spec
from source_kit.spec.models import ConnectorSpec, StreamSpec
from source_kit.spec.render import render_mapping, render_template


class DeclarativeSession:
    """Open connector session bound to credentials, transports, and quota budget."""

    def __init__(
        self,
        *,
        spec: ConnectorSpec,
        http: HttpClient,
        download_transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.spec = spec
        self.http = http
        self.download_transport = download_transport

    def streams(self) -> dict[str, StreamSpec]:
        return self.spec.streams

    def read(
        self,
        stream_name: str,
        *,
        params: dict[str, Any] | None = None,
        render_ctx: dict[str, Any] | None = None,
        state_store: Any | None = None,
        marker_key: str | None = None,
        reserved_stamps: set[str] | None = None,
    ) -> Iterator[Page]:
        if stream_name not in self.spec.streams:
            raise ConfigError(f"Unknown stream '{stream_name}' on connector '{self.spec.name}'")
        stream = self.spec.streams[stream_name]
        ctx = render_ctx or {}

        if stream.export is not None:
            if state_store is None or marker_key is None:
                raise ConfigError("Async export stream requires state_store and marker_key")
            page = run_async_export(
                client=self.http,
                export_spec=stream.export,
                render_ctx=ctx,
                download_hosts=self.spec.download_hosts,
                state_store=state_store,
                marker_key=marker_key,
                spends_quota=stream.spends_quota,
                record_shape=stream.record_shape,
                reserved_stamps=reserved_stamps or set(),
                download_transport=self.download_transport,
            )
            yield page
            return

        assert stream.request is not None
        req = stream.request
        path = render_template(req.path, ctx)
        merged_params = {**req.params, **(params or {})}
        rendered_params = render_mapping(merged_params, ctx)
        rendered_body = render_mapping(req.json_body, ctx) if req.json_body else None

        yield from iterate_paginated(
            client=self.http,
            method=req.method,
            path=path,
            params=rendered_params,
            json_body=rendered_body,
            headers=req.headers,
            spec=stream.pagination,
            records_path=stream.records_path,
            spends_quota=stream.spends_quota,
        )

    def close(self) -> None:
        self.http.close()


class DeclarativeRestConnector:
    """Connector instantiated directly from a validated connector.yaml specification."""

    def __init__(self, spec: ConnectorSpec) -> None:
        self.spec = spec
        self.name = spec.name
        self.version = spec.version

    @classmethod
    def from_yaml(cls, path: str | Path) -> DeclarativeRestConnector:
        return cls(load_connector_spec(path))

    def streams(self) -> dict[str, StreamSpec]:
        return self.spec.streams

    def open(
        self,
        *,
        secret: dict[str, Any],
        transport: httpx.BaseTransport | None = None,
        download_transport: httpx.BaseTransport | None = None,
        quota_budget: QuotaBudget | None = None,
    ) -> DeclarativeSession:
        auth = build_auth(self.spec.auth, secret)
        http = HttpClient(
            base_url=self.spec.base_url,
            auth=auth,
            limits=self.spec.limits,
            read_only=self.spec.read_only,
            transport=transport,
            quota_budget=quota_budget,
        )
        return DeclarativeSession(
            spec=self.spec,
            http=http,
            download_transport=download_transport,
        )
