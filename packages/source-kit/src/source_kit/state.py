"""Conditional S3 state stores for async export markers and watermarks."""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Any

from botocore.exceptions import ClientError

from source_kit.errors import ConfigError, LandingAccessDenied, StateConflictError


def _parse_watermark(value: str) -> tuple[int, Any]:
    """Return a comparable key so ISO dates/timestamps compare chronologically."""
    try:
        return (1, date.fromisoformat(value))
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return (0, dt)
    except ValueError:
        pass
    return (2, value)


class S3StateStore:
    """Manages conditional JSON markers in S3 (`IfNoneMatch='*'`, optimistic ETag swaps)."""

    def __init__(self, *, bucket: str, s3_client: Any) -> None:
        self.bucket = bucket
        self.s3 = s3_client

    def read_json(self, key: str) -> dict[str, Any] | None:
        try:
            resp = self.s3.get_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("NoSuchKey", "404", "NotFound"):
                return None
            if code in ("AccessDenied", "403"):
                raise LandingAccessDenied(f"Access denied reading state marker '{key}'") from None
            raise
        data = json.loads(resp["Body"].read().decode("utf-8"))
        return dict(data)

    def read_with_etag(self, key: str) -> tuple[dict[str, Any] | None, str | None]:
        try:
            resp = self.s3.get_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("NoSuchKey", "404", "NotFound"):
                return None, None
            if code in ("AccessDenied", "403"):
                raise LandingAccessDenied(f"Access denied reading state '{key}'") from None
            raise
        return dict(json.loads(resp["Body"].read().decode("utf-8"))), resp.get("ETag")

    def put_marker_if_absent(self, key: str, payload: dict[str, Any]) -> str | None:
        body = json.dumps(payload, sort_keys=True).encode("utf-8")
        try:
            resp = self.s3.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=body,
                ContentType="application/json",
                IfNoneMatch="*",
            )
            return resp.get("ETag") if isinstance(resp, dict) else None
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("PreconditionFailed", "ConditionalRequestConflict", "412"):
                raise StateConflictError(f"State marker '{key}' already exists") from None
            if code in ("AccessDenied", "403"):
                raise LandingAccessDenied(f"Access denied writing state marker '{key}'") from None
            raise

    def write_json(
        self,
        key: str,
        payload: dict[str, Any],
        *,
        expected_etag: str | None = None,
    ) -> str | None:
        """Conditionally replace an existing JSON marker using `IfMatch=expected_etag`."""
        if not expected_etag:
            raise ConfigError(
                f"Refusing unguarded overwrite of state key '{key}'; pass expected_etag"
            )
        body = json.dumps(payload, sort_keys=True).encode("utf-8")
        try:
            resp = self.s3.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=body,
                ContentType="application/json",
                IfMatch=expected_etag,
            )
            return resp.get("ETag") if isinstance(resp, dict) else None
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("PreconditionFailed", "ConditionalRequestConflict", "412"):
                raise StateConflictError(f"Concurrent state write conflict on '{key}'") from None
            if code in ("AccessDenied", "403"):
                raise LandingAccessDenied(f"Access denied writing state marker '{key}'") from None
            raise


class WatermarkStore:
    """Persists dataset extraction watermarks in S3 using optimistic ETag compare-and-swap."""

    def __init__(self, state_store: S3StateStore, *, dataset: str) -> None:
        self.store = state_store
        self.key = f"_state/watermarks/{dataset}.json"

    def get(self, *, default: str) -> tuple[str, str | None]:
        data, etag = self.store.read_with_etag(self.key)
        if data is None:
            return default, None
        return str(data.get("watermark", default)), etag

    def advance(self, new_watermark: str, *, expected_etag: str | None) -> None:
        if expected_etag is not None:
            current_data, current_etag = self.store.read_with_etag(self.key)
            if current_etag != expected_etag:
                raise StateConflictError(f"Concurrent watermark advance conflict on '{self.key}'")
            if current_data is not None and "watermark" in current_data:
                current_wm = str(current_data["watermark"])
                new_key = _parse_watermark(new_watermark)
                cur_key = _parse_watermark(current_wm)
                if new_key[0] != cur_key[0]:
                    raise StateConflictError(
                        f"Refusing incompatible watermark format change on '{self.key}': "
                        f"{current_wm!r} -> {new_watermark!r}"
                    )
                if new_key[0] == 0 and (new_key[1].tzinfo is None) != (cur_key[1].tzinfo is None):
                    raise StateConflictError(
                        f"Refusing incompatible watermark timezone change on '{self.key}': "
                        f"{current_wm!r} -> {new_watermark!r}"
                    )
                if new_key[1] < cur_key[1]:
                    raise StateConflictError(
                        f"Refusing regressing watermark on '{self.key}': "
                        f"{new_watermark!r} < {current_wm!r}"
                    )
        payload = json.dumps({"watermark": new_watermark}, sort_keys=True).encode("utf-8")
        kwargs: dict[str, Any] = {
            "Bucket": self.store.bucket,
            "Key": self.key,
            "Body": payload,
            "ContentType": "application/json",
        }
        if expected_etag is None:
            kwargs["IfNoneMatch"] = "*"
        else:
            kwargs["IfMatch"] = expected_etag
        try:
            self.store.s3.put_object(**kwargs)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("PreconditionFailed", "ConditionalRequestConflict", "412"):
                raise StateConflictError(
                    f"Concurrent watermark advance conflict on '{self.key}'"
                ) from None
            if code in ("AccessDenied", "403"):
                raise LandingAccessDenied(f"Access denied writing watermark '{self.key}'") from None
            raise
