"""Static credential providers (never replay on 401)."""

from __future__ import annotations

import base64
from typing import Any


class NoAuth:
    supports_replay = False

    def apply(self, headers: dict[str, str], params: dict[str, Any], *, client: Any = None) -> None:
        return None

    def on_unauthorized(self, *, client: Any = None) -> bool:
        return False


class ApiKeyAuth:
    supports_replay = False

    def __init__(
        self,
        *,
        api_key: str,
        header_name: str = "X-API-Key",
        header_format: str = "{token}",
        query_param: str | None = None,
    ) -> None:
        self.api_key = api_key
        self.header_name = header_name
        self.header_format = header_format
        self.query_param = query_param

    def apply(self, headers: dict[str, str], params: dict[str, Any], *, client: Any = None) -> None:
        if self.query_param:
            params[self.query_param] = self.api_key
        else:
            headers[self.header_name] = self.header_format.format(token=self.api_key)

    def on_unauthorized(self, *, client: Any = None) -> bool:
        return False


class BearerAuth:
    supports_replay = False

    def __init__(self, *, token: str) -> None:
        self.token = token

    def apply(self, headers: dict[str, str], params: dict[str, Any], *, client: Any = None) -> None:
        headers["Authorization"] = f"Bearer {self.token}"

    def on_unauthorized(self, *, client: Any = None) -> bool:
        return False


class BasicAuth:
    supports_replay = False

    def __init__(self, *, username: str, password: str) -> None:
        raw = f"{username}:{password}".encode()
        self._encoded = base64.b64encode(raw).decode("ascii")

    def apply(self, headers: dict[str, str], params: dict[str, Any], *, client: Any = None) -> None:
        headers["Authorization"] = f"Basic {self._encoded}"

    def on_unauthorized(self, *, client: Any = None) -> bool:
        return False
