"""Append-only S3Lander: SHA-256 checksums, 404-only absent check, zero delete methods."""

from __future__ import annotations

import hashlib
from typing import Any, Literal

from botocore.exceptions import ClientError

from source_kit.errors import LandingAccessDenied, StateConflictError
from source_kit.landing.manifest import FileRecord


class S3Lander:
    """Append-only landing writer for raw bytes, bronze JSONL, and _runs manifests."""

    def __init__(self, *, bucket: str, s3_client: Any) -> None:
        self.bucket = bucket
        self.s3 = s3_client

    def exists(self, key: str) -> bool:
        """Return True if object exists; treat only 404/NoSuchKey as absent."""
        try:
            self.s3.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code in ("404", "NoSuchKey", "NotFound") or status == 404:
                return False
            if code in ("403", "AccessDenied") or status == 403:
                raise LandingAccessDenied(f"AccessDenied checking landing key '{key}'") from None
            raise

    def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        layer: Literal["raw", "bronze"],
        content_type: str = "application/json",
        if_absent: bool = False,
    ) -> FileRecord:
        digest = hashlib.sha256(data).hexdigest()
        kwargs: dict[str, Any] = {
            "Bucket": self.bucket,
            "Key": key,
            "Body": data,
            "ContentType": content_type,
            "Metadata": {"sha256": digest},
        }
        if if_absent:
            kwargs["IfNoneMatch"] = "*"
        try:
            self.s3.put_object(**kwargs)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code in ("PreconditionFailed", "ConditionalRequestConflict", "412") or status == 412:
                raise StateConflictError(f"Landing key '{key}' already exists") from None
            if code in ("403", "AccessDenied") or status == 403:
                raise LandingAccessDenied(f"AccessDenied writing landing key '{key}'") from None
            raise
        return FileRecord(key=key, layer=layer, bytes=len(data), sha256=digest)
