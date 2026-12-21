"""OAuth2 client-credentials and rotating-refresh-token auth providers."""

from __future__ import annotations

import base64
import time
from collections.abc import Callable
from typing import Any

from source_kit.errors import AuthenticationError


class OAuth2ClientCredentialsAuth:
    """Proactively refreshes OAuth2 token at expires_in - margin; replays once on 401."""

    supports_replay = True

    def __init__(
        self,
        *,
        token_url: str,
        client_id: str,
        client_secret: str,
        client_auth: str = "body",
        refresh_margin_s: int = 60,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.token_url = token_url
        self.client_id = client_id
        self.client_secret = client_secret
        self.client_auth = client_auth
        self.refresh_margin_s = refresh_margin_s
        self._clock = clock or time.monotonic
        self._access_token: str | None = None
        self._expires_at: float = 0.0

    def _needs_refresh(self) -> bool:
        if self._access_token is None:
            return True
        return self._clock() >= (self._expires_at - self.refresh_margin_s)

    def _fetch_token(self, client: Any) -> None:
        if client is None:
            raise AuthenticationError("OAuth2 token exchange requires an HTTP client")
        headers: dict[str, str] = {}
        data: dict[str, str] = {"grant_type": "client_credentials"}
        if self.client_auth == "basic":
            creds = base64.b64encode(f"{self.client_id}:{self.client_secret}".encode()).decode()
            headers["Authorization"] = f"Basic {creds}"
        else:
            data["client_id"] = self.client_id
            data["client_secret"] = self.client_secret

        resp = client.raw_post(self.token_url, data=data, headers=headers)
        if resp.status_code in (401, 403):
            raise AuthenticationError("OAuth2 client credentials rejected")
        if resp.status_code >= 400:
            raise AuthenticationError(f"OAuth2 token request failed with status {resp.status_code}")
        body = resp.json()
        token = body.get("access_token")
        if not token:
            raise AuthenticationError("OAuth2 token response missing access_token")
        expires_in = float(body.get("expires_in", 3600))
        self._access_token = str(token)
        self._expires_at = self._clock() + expires_in

    def apply(self, headers: dict[str, str], params: dict[str, Any], *, client: Any = None) -> None:
        if self._needs_refresh():
            self._fetch_token(client)
        headers["Authorization"] = f"Bearer {self._access_token}"

    def on_unauthorized(self, *, client: Any = None) -> bool:
        self._access_token = None
        self._fetch_token(client)
        return True


class OAuth2RefreshTokenAuth:
    """OAuth2 refresh_token grant with single-replay and rotation persistence hook."""

    supports_replay = True

    def __init__(
        self,
        *,
        token_url: str,
        client_id: str,
        client_secret: str,
        refresh_token: str,
        refresh_margin_s: int = 60,
        clock: Callable[[], float] | None = None,
        on_rotate: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.token_url = token_url
        self.client_id = client_id
        self.client_secret = client_secret
        self.refresh_token = refresh_token
        self.refresh_margin_s = refresh_margin_s
        self._clock = clock or time.monotonic
        self._on_rotate = on_rotate
        self._access_token: str | None = None
        self._expires_at: float = 0.0

    def _fetch_token(self, client: Any) -> None:
        if client is None:
            raise AuthenticationError("OAuth2 refresh requires an HTTP client")
        resp = client.raw_post(
            self.token_url,
            data={
                "grant_type": "refresh_token",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "refresh_token": self.refresh_token,
            },
        )
        if resp.status_code in (400, 401, 403):
            raise AuthenticationError("OAuth2 refresh token rejected")
        body = resp.json()
        token = body.get("access_token")
        if not token:
            raise AuthenticationError("OAuth2 refresh response missing access_token")
        self._access_token = str(token)
        self._expires_at = self._clock() + float(body.get("expires_in", 3600))
        new_refresh = body.get("refresh_token")
        if new_refresh and new_refresh != self.refresh_token:
            self.refresh_token = str(new_refresh)
            if self._on_rotate is not None:
                self._on_rotate(
                    {
                        "client_id": self.client_id,
                        "client_secret": self.client_secret,
                        "refresh_token": self.refresh_token,
                    }
                )

    def apply(self, headers: dict[str, str], params: dict[str, Any], *, client: Any = None) -> None:
        expired = self._clock() >= (self._expires_at - self.refresh_margin_s)
        if self._access_token is None or expired:
            self._fetch_token(client)
        headers["Authorization"] = f"Bearer {self._access_token}"

    def on_unauthorized(self, *, client: Any = None) -> bool:
        self._access_token = None
        self._fetch_token(client)
        return True
