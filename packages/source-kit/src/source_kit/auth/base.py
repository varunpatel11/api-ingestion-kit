"""AuthProvider protocol and factory."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol

from source_kit.auth.oauth2 import OAuth2ClientCredentialsAuth, OAuth2RefreshTokenAuth
from source_kit.auth.static import ApiKeyAuth, BasicAuth, BearerAuth, NoAuth
from source_kit.errors import ConfigError
from source_kit.spec.models import AuthSpec


class AuthProvider(Protocol):
    supports_replay: bool

    def apply(
        self,
        headers: dict[str, str],
        params: dict[str, Any],
        *,
        client: Any = None,
    ) -> None:
        """Attach authentication to outbound request headers/params."""

    def on_unauthorized(self, *, client: Any = None) -> bool:
        """Attempt recovery after a 401; return True if caller should replay once."""


def build_auth(
    spec: AuthSpec,
    secret: dict[str, Any],
    *,
    clock: Callable[[], float] | None = None,
    on_rotate: Callable[[dict[str, Any]], None] | None = None,
) -> AuthProvider:
    """Instantiate an AuthProvider from AuthSpec and secret values."""

    def _field(name: str) -> str:
        key = spec.secret_fields.get(name, name)
        val = secret.get(key)
        if not val:
            raise ConfigError(f"Missing required secret field '{key}' for auth type '{spec.type}'")
        return str(val)

    if spec.type == "none":
        return NoAuth()
    if spec.type == "api_key":
        return ApiKeyAuth(
            api_key=_field("api_key"),
            header_name=spec.header_name,
            header_format=spec.header_format,
            query_param=spec.query_param,
        )
    if spec.type == "bearer":
        return BearerAuth(token=_field("token"))
    if spec.type == "basic":
        return BasicAuth(username=_field("username"), password=_field("password"))
    if spec.type == "oauth2_client_credentials":
        if not spec.token_url:
            raise ConfigError("oauth2_client_credentials requires token_url")
        return OAuth2ClientCredentialsAuth(
            token_url=spec.token_url,
            client_id=_field("client_id"),
            client_secret=_field("client_secret"),
            client_auth=spec.client_auth,
            refresh_margin_s=spec.refresh_margin_s,
            clock=clock,
        )
    if spec.type == "oauth2_refresh_token":
        if not spec.token_url:
            raise ConfigError("oauth2_refresh_token requires token_url")
        return OAuth2RefreshTokenAuth(
            token_url=spec.token_url,
            client_id=_field("client_id"),
            client_secret=_field("client_secret"),
            refresh_token=_field("refresh_token"),
            refresh_margin_s=spec.refresh_margin_s,
            clock=clock,
            on_rotate=on_rotate,
        )
    raise ConfigError(f"Unsupported auth type '{spec.type}'")
