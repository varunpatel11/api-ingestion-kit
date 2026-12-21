"""Conditional S3 state stores for async export markers and watermarks."""

from __future__ import annotations

import json
from typing import Any

from botocore.exceptions import ClientError

from source_kit.errors import LandingAccessDenied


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

    def put_marker_if_absent(self, key: str, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, sort_keys=True).encode("utf-8")
        try:
            self.s3.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=body,
                ContentType="application/json",
                IfNoneMatch="*",
            )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("PreconditionFailed", "ConditionalRequestConflict", "412"):
                raise LandingAccessDenied(f"State marker '{key}' already exists") from None
            if code in ("AccessDenied", "403"):
                raise LandingAccessDenied(f"Access denied writing state marker '{key}'") from None
            raise

    def write_json(self, key: str, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, sort_keys=True).encode("utf-8")
        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=body,
            ContentType="application/json",
        )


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
                raise LandingAccessDenied(
                    f"Concurrent watermark advance conflict on '{self.key}'"
                ) from None
            raise
