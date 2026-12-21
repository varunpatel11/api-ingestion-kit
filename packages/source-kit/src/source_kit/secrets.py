"""AWS Secrets Manager reader/rotator with prefix allowlist enforcement."""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

import boto3
from botocore.exceptions import ClientError

from source_kit.errors import AuthenticationError


def _ensure_prefix(secret_name: str, allowed_prefixes: Sequence[str]) -> None:
    if allowed_prefixes and not any(secret_name.startswith(p) for p in allowed_prefixes):
        raise AuthenticationError(
            f"Secret '{secret_name}' is outside allowed prefixes {list(allowed_prefixes)}"
        )


class SecretLoader:
    """Loads JSON or string secrets from AWS Secrets Manager by name."""

    def __init__(
        self,
        *,
        region_name: str = "ap-southeast-2",
        allowed_prefixes: Sequence[str] = (),
        client: Any | None = None,
    ) -> None:
        self.region_name = region_name
        self.allowed_prefixes = tuple(allowed_prefixes)
        self._client = client

    def _sm(self) -> Any:
        if self._client is None:
            self._client = boto3.client("secretsmanager", region_name=self.region_name)
        return self._client

    def load_secret(self, secret_name: str) -> dict[str, Any]:
        """Fetch a secret dict by name without logging its contents."""
        _ensure_prefix(secret_name, self.allowed_prefixes)
        try:
            resp = self._sm().get_secret_value(SecretId=secret_name)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "ClientError")
            raise AuthenticationError(f"Failed to load secret '{secret_name}' ({code})") from None

        raw = resp.get("SecretString")
        if raw is None:
            raise AuthenticationError(f"Secret '{secret_name}' has no SecretString payload")
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                return parsed
            return {"value": str(parsed)}
        except json.JSONDecodeError:
            return {"value": raw}

    def persist_rotated_secret(
        self,
        secret_name: str,
        payload: dict[str, Any],
        *,
        writable: bool = False,
    ) -> None:
        """Persist rotated refresh tokens only when explicitly marked writable."""
        _ensure_prefix(secret_name, self.allowed_prefixes)
        if not writable:
            raise AuthenticationError(f"Refused to rotate secret '{secret_name}': writable=False")
        try:
            self._sm().put_secret_value(SecretId=secret_name, SecretString=json.dumps(payload))
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "ClientError")
            raise AuthenticationError(
                f"Failed to persist rotated secret '{secret_name}' ({code})"
            ) from None
