"""Core unit tests for source-kit: redaction, secrets, specs, HTTP, landing, windows, policies."""

from __future__ import annotations

import logging
from datetime import date

import boto3
import httpx
import pytest
from moto import mock_aws
from source_kit.auth.oauth2 import OAuth2ClientCredentialsAuth
from source_kit.auth.static import ApiKeyAuth
from source_kit.errors import (
    NON_RETRYABLE_ERROR_TYPES,
    AuthenticationError,
    ConfigError,
    PaginationError,
    QuotaExhaustedError,
    SourceContractError,
    StateConflictError,
    error_detail,
)
from source_kit.http.client import HttpClient
from source_kit.http.download import download_presigned
from source_kit.http.ratelimit import QuotaBudget
from source_kit.landing.s3 import S3Lander
from source_kit.pagination.async_export import parse_csv_by_header
from source_kit.redact import redact
from source_kit.secrets import SecretLoader
from source_kit.spec.models import AllowRule, LimitsSpec, ReadOnlySpec, RetryConfig, WindowSpec
from source_kit.spec.render import render_template
from source_kit.state import S3StateStore, WatermarkStore
from source_kit.temporal.policies import default_policies
from source_kit.windows import Window, plan_backfill_chunks, plan_windows


def test_redact_and_error_detail() -> None:
    raw = (
        "Failed GET https://vendor.example/v1/export?X-Amz-Signature=abc123 "
        "Bearer secret_tok_999 client_secret=topsecret apikey=key123 " + ("x" * 400)
    )
    cleaned = redact(raw)
    assert "secret_tok_999" not in cleaned
    assert "topsecret" not in cleaned
    assert "key123" not in cleaned
    assert "abc123" not in cleaned
    assert "https://vendor.example" not in cleaned

    detail = error_detail(RuntimeError(raw))
    assert len(detail) <= 300
    assert "topsecret" not in detail


@mock_aws
def test_secrets_prefix_and_rotation_isolation(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="source_kit")
    sm = boto3.client("secretsmanager", region_name="ap-southeast-2")
    sm.create_secret(
        Name="acme-source-sample/acme",
        SecretString='{"client_id":"cid","client_secret":"super-secret-value"}',
    )
    loader = SecretLoader(
        region_name="ap-southeast-2",
        allowed_prefixes=["acme-source-sample/"],
        client=sm,
    )
    loaded = loader.load_secret("acme-source-sample/acme")
    assert loaded["client_id"] == "cid"
    assert "super-secret-value" not in caplog.text

    with pytest.raises(AuthenticationError, match="outside allowed prefixes"):
        loader.load_secret("other-team/secret")

    with pytest.raises(AuthenticationError, match="writable=False"):
        loader.persist_rotated_secret("acme-source-sample/acme", {"a": "b"}, writable=False)

    loader.persist_rotated_secret("acme-source-sample/acme", {"refresh_token": "r2"}, writable=True)
    assert loader.load_secret("acme-source-sample/acme")["refresh_token"] == "r2"


def test_template_rendering_and_unknown_token() -> None:
    w = Window(start=date(2026, 11, 1), end=date(2026, 11, 8))
    rendered = render_template(
        "{window.start:%Y-%m-%d}..{window.end_inclusive:%Y-%m-%d}/{unit.region}",
        {"window": w, "unit": {"region": "north"}},
    )
    assert rendered == "2026-11-01..2026-11-07/north"

    with pytest.raises(ConfigError, match="Unknown"):
        render_template("{__import__('os')}", {"window": w})


def test_http_allowlist_host_guard_quota_and_static_no_replay() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if request.url.path == "/v1/auth-fail":
            return httpx.Response(401, json={"error": "bad_key"})
        return httpx.Response(500, json={"error": "boom"})

    client = HttpClient(
        base_url="https://api.acme.example",
        auth=ApiKeyAuth(api_key="bad-key"),
        limits=LimitsSpec(
            rate_per_s=100,
            burst=10,
            retry=RetryConfig(max_attempts=3, backoff_initial_s=0.0, backoff_max_s=0.0),
        ),
        read_only=ReadOnlySpec(allow=[AllowRule(method="GET", path="/v1/*")]),
        transport=httpx.MockTransport(handler),
        quota_budget=QuotaBudget(max_calls=1),
        sleeper=lambda _: None,
    )

    with pytest.raises(ConfigError, match="Read-only allowlist"):
        client.request("DELETE", "/v1/items")
    assert calls == 0

    with pytest.raises(PaginationError, match="foreign host"):
        client.request("GET", "https://evil.example/v1/items")
    assert calls == 0

    with pytest.raises(AuthenticationError):
        client.request("GET", "/v1/auth-fail")
    assert calls == 1  # static credential never replays

    # Quota-spending call sends once on 500 (never retried), then budget blocks next call pre-flight
    with pytest.raises(Exception, match="500"):
        client.request("GET", "/v1/items", spends_quota=True)
    assert calls == 2

    with pytest.raises(QuotaExhaustedError):
        client.request("GET", "/v1/items", spends_quota=True)
    assert calls == 2


def test_oauth2_proactive_refresh_and_single_401_replay() -> None:
    token_calls = 0
    api_calls = 0
    now = 1000.0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal token_calls, api_calls
        if request.url.path == "/oauth/token":
            token_calls += 1
            return httpx.Response(200, json={"access_token": f"t-{token_calls}", "expires_in": 120})
        api_calls += 1
        if api_calls == 1:
            return httpx.Response(401, json={"error": "expired"})
        return httpx.Response(200, json={"ok": True})

    auth = OAuth2ClientCredentialsAuth(
        token_url="/oauth/token",
        client_id="cid",
        client_secret="csec",
        refresh_margin_s=30,
        clock=lambda: now,
    )
    client = HttpClient(
        base_url="https://api.acme.example",
        auth=auth,
        read_only=ReadOnlySpec(
            allow=[
                AllowRule(method="POST", path="/oauth/token"),
                AllowRule(method="GET", path="/v1/*"),
            ]
        ),
        transport=httpx.MockTransport(handler),
    )
    resp = client.request("GET", "/v1/ping")
    assert resp.status_code == 200
    assert token_calls == 2  # initial + 1 replay refresh

    # Advance past expires_in - margin (120 - 30 = 90s) -> proactive refresh
    now += 95.0
    client.request("GET", "/v1/ping")
    assert token_calls == 3


def test_presigned_download_strips_auth_and_guards_host() -> None:
    def dl_handler(request: httpx.Request) -> httpx.Response:
        assert "authorization" not in {k.lower() for k in request.headers}
        return httpx.Response(200, content=b"col1,col2\na,b\n")

    res = download_presigned(
        "https://files.acme.example/report.csv",
        allowed_hosts=["files.acme.example"],
        transport=httpx.MockTransport(dl_handler),
    )
    assert res.size_bytes == len(b"col1,col2\na,b\n")

    with pytest.raises(PaginationError, match="not in allowlist"):
        download_presigned(
            "https://evil.example/report.csv",
            allowed_hosts=["files.acme.example"],
        )


@mock_aws
def test_s3_lander_no_delete_and_watermark_cas() -> None:
    assert not [a for a in dir(S3Lander) if "delete" in a.lower()]
    s3 = boto3.client("s3", region_name="ap-southeast-2")
    s3.create_bucket(
        Bucket="test-landing",
        CreateBucketConfiguration={"LocationConstraint": "ap-southeast-2"},
    )
    lander = S3Lander(bucket="test-landing", s3_client=s3)
    assert lander.exists("missing/key.jsonl") is False
    rec = lander.put_bytes("bronze/test.jsonl", b'{"a":1}\n', layer="bronze", if_absent=True)
    assert rec.bytes == 8
    assert lander.exists("bronze/test.jsonl") is True
    with pytest.raises(StateConflictError, match="already exists"):
        lander.put_bytes("bronze/test.jsonl", b'{"a":2}\n', layer="bronze", if_absent=True)

    store = S3StateStore(bucket="test-landing", s3_client=s3)
    marker_etag = store.put_marker_if_absent("_state/exports/m1.json", {"status": "creating"})
    with pytest.raises(StateConflictError, match="already exists"):
        store.put_marker_if_absent("_state/exports/m1.json", {"status": "creating"})
    with pytest.raises(ConfigError, match="expected_etag"):
        store.write_json("_state/exports/m1.json", {"status": "created"})
    with pytest.raises(StateConflictError, match="conflict"):
        store.write_json("_state/exports/m1.json", {"status": "created"}, expected_etag='"stale"')
    store.write_json(
        "_state/exports/m1.json",
        {"status": "created", "export_id": "exp-1"},
        expected_etag=marker_etag,
    )

    wm = WatermarkStore(store, dataset="orders")
    val, etag = wm.get(default="2026-01-01T00:00:00Z")
    assert val == "2026-01-01T00:00:00Z"
    wm.advance("2026-02-01T00:00:00Z", expected_etag=etag)
    val2, etag2 = wm.get(default="2026-01-01T00:00:00Z")
    assert val2 == "2026-02-01T00:00:00Z"
    with pytest.raises(StateConflictError, match="conflict"):
        wm.advance("2026-03-01T00:00:00Z", expected_etag=etag)
    with pytest.raises(StateConflictError, match="regressing"):
        wm.advance("2026-01-15T00:00:00Z", expected_etag=etag2)
    with pytest.raises(StateConflictError, match="incompatible watermark format"):
        wm.advance("2025-01-01", expected_etag=etag2)
    with pytest.raises(StateConflictError, match="incompatible watermark format"):
        wm.advance("not-a-timestamp", expected_etag=etag2)
    with pytest.raises(StateConflictError, match="incompatible watermark timezone"):
        wm.advance("2026-03-01T00:00:00", expected_etag=etag2)


def test_csv_by_header_guards_and_windows() -> None:
    rows = parse_csv_by_header(
        b"b_col,a_col\n2,1\n3\n",
        reserved_stamps={"_run_id"},
    )
    assert rows == [{"b_col": "2", "a_col": "1"}, {"b_col": "3", "a_col": None}]

    with pytest.raises(SourceContractError, match="Duplicate CSV header"):
        parse_csv_by_header(b"a,a\n1,2\n", reserved_stamps=set())

    with pytest.raises(SourceContractError, match="reserved stamp"):
        parse_csv_by_header(b"_run_id,a\n1,2\n", reserved_stamps={"_run_id"})

    wins = plan_windows(
        WindowSpec(granularity="day", lag_days=1, lookback_days=2, earliest="2026-11-29"),
        run_date=date(2026, 12, 1),
    )
    assert [w.start.isoformat() for w in wins] == ["2026-11-29", "2026-11-30"]

    chunks = plan_backfill_chunks(date(2026, 1, 15), date(2026, 3, 10), chunk="month")
    assert len(chunks) == 3

    policies = default_policies()
    assert policies.unit_retry_quota.maximum_attempts == 1
    assert set(NON_RETRYABLE_ERROR_TYPES).issubset(
        set(policies.unit_retry.non_retryable_error_types or [])
    )
