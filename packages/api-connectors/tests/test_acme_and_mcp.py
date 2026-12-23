"""Contract, fake-behaviour, allowlist, tool/MCP, and fixture-scrubber tests."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import boto3
import jsonschema
import yaml
from api_connectors.mcp_server import mcp as acme_mcp
from api_connectors.mcp_server import register_acme_demo_tools
from api_connectors.registry import default_registry
from api_connectors.tools import make_tools
from api_connectors.vendors.acme.fake import AcmeFake
from api_connectors.vendors.acme.transport import AcmeDownloadTransport, AcmeTransport
from moto import mock_aws
from source_kit.errors import ConfigError
from source_kit.state import S3StateStore
from source_kit.testing.scrub import assert_dir_scrubbed
from source_kit.windows import Window


def _resolve_ref_schema(openapi: dict, schema: dict) -> dict:
    """Resolve local JSON Pointer `$ref` entries inside the OpenAPI document."""
    root = {"components": openapi["components"]}
    if "$ref" in schema:
        name = schema["$ref"].rsplit("/", 1)[-1]
        return {**root, **openapi["components"]["schemas"][name]}
    if "items" in schema and isinstance(schema["items"], dict) and "$ref" in schema["items"]:
        name = schema["items"]["$ref"].rsplit("/", 1)[-1]
        return {**root, **schema, "items": openapi["components"]["schemas"][name]}
    return {**root, **schema}


@mock_aws
def test_acme_contract_against_openapi_and_fixtures_scrubbed() -> None:
    connector = default_registry().get("acme")
    import api_connectors.vendors.acme as acme_pkg

    pkg_dir = Path(acme_pkg.__file__).parent
    openapi = yaml.safe_load((pkg_dir / "openapi.yaml").read_text(encoding="utf-8"))
    schemas = openapi["components"]["schemas"]
    paths = openapi["paths"]
    assert_dir_scrubbed(pkg_dir / "fixtures")

    s3 = boto3.client("s3", region_name="ap-southeast-2")
    s3.create_bucket(
        Bucket="test-contract-state",
        CreateBucketConfiguration={"LocationConstraint": "ap-southeast-2"},
    )
    state_store = S3StateStore(bucket="test-contract-state", s3_client=s3)

    fake = AcmeFake()
    # 1. Validate raw HTTP status codes and response envelopes against OpenAPI paths
    _, _, tok_body = fake.handle_api(
        "POST",
        "https://api.acme.example/oauth/token",
        body_bytes=b"client_id=acme-test-client-id&client_secret=acme-test-client-secret",
    )
    tok = json.loads(tok_body)["access_token"]
    auth_hdr = {"Authorization": f"Bearer {tok}"}

    status, _, body = fake.handle_api("GET", "https://api.acme.example/v1/stores?offset=0&limit=2")
    assert status == 401
    for path_key, url in (
        ("/v1/stores", "https://api.acme.example/v1/stores?offset=0&limit=2"),
        ("/v1/products", "https://api.acme.example/v1/products?page=1&per_page=2"),
        ("/v1/orders", "https://api.acme.example/v1/orders?limit=2"),
    ):
        status, hdrs, body = fake.handle_api("GET", url, headers=auth_hdr)
        assert status == 200
        assert hdrs["content-type"] == "application/json"
        if path_key == "/v1/products":
            assert 'rel="next"' in hdrs["Link"]
        resp_schema = paths[path_key]["get"]["responses"]["200"]["content"]["application/json"][
            "schema"
        ]
        jsonschema.validate(
            instance=json.loads(body),
            schema=_resolve_ref_schema(openapi, resp_schema),
        )

    status, _, exp_body = fake.handle_api(
        "POST",
        "https://api.acme.example/v1/exports",
        headers=auth_hdr,
        body_bytes=b'{"date_from":"2026-11-30","store_region":"north"}',
    )
    assert status == 202
    exp_payload = json.loads(exp_body)
    exp_create_schema = paths["/v1/exports"]["post"]["responses"]["202"]["content"][
        "application/json"
    ]["schema"]
    jsonschema.validate(instance=exp_payload, schema=exp_create_schema)

    exp_status_schema = paths["/v1/exports/{export_id}"]["get"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]
    for expected_state in ("running", "completed"):
        status, _, poll_body = fake.handle_api(
            "GET",
            f"https://api.acme.example/v1/exports/{exp_payload['export_id']}",
            headers=auth_hdr,
        )
        assert status == 200
        poll_payload = json.loads(poll_body)
        assert poll_payload["status"] == expected_state
        jsonschema.validate(instance=poll_payload, schema=exp_status_schema)

    status, _, _ = fake.handle_api(
        "GET", "https://api.acme.example/v1/exports/exp-missing", headers=auth_hdr
    )
    assert status == 404

    # 2. Validate connector records for ALL 4 streams (including daily_sales)
    session = connector.open(
        secret={"client_id": "acme-test-client-id", "client_secret": "acme-test-client-secret"},
        transport=AcmeTransport(fake),
        download_transport=AcmeDownloadTransport(fake),
    )
    try:
        for stream_name, schema_name in (
            ("stores", "Store"),
            ("products", "Product"),
            ("orders", "Order"),
            ("daily_sales", "DailySaleRow"),
        ):
            extra = (
                {
                    "state_store": state_store,
                    "marker_key": "_state/exports/daily_sales/contract.json",
                    "reserved_stamps": {"_run_id"},
                }
                if stream_name == "daily_sales"
                else {}
            )
            pages = list(
                session.read(
                    stream_name,
                    render_ctx={
                        "window": Window(date(2026, 11, 28), date(2026, 12, 2)),
                        "unit": {"store_region": "north"},
                    },
                    **extra,
                )
            )
            assert pages
            for p in pages:
                for rec in p.records:
                    jsonschema.validate(instance=rec, schema=schemas[schema_name])
    finally:
        session.close()


@mock_aws
def test_acme_async_export_expired_download_url_never_recreates() -> None:
    s3 = boto3.client("s3", region_name="ap-southeast-2")
    s3.create_bucket(
        Bucket="test-state",
        CreateBucketConfiguration={"LocationConstraint": "ap-southeast-2"},
    )
    state_store = S3StateStore(bucket="test-state", s3_client=s3)

    fake = AcmeFake(quota_remaining=5, fault="expired_download_url")
    connector = default_registry().get("acme")
    session = connector.open(
        secret={"client_id": "acme-test-client-id", "client_secret": "acme-test-client-secret"},
        transport=AcmeTransport(fake),
        download_transport=AcmeDownloadTransport(fake),
    )
    try:
        pages = list(
            session.read(
                "daily_sales",
                render_ctx={
                    "window": Window(date(2026, 11, 30), date(2026, 12, 1)),
                    "unit": {"store_region": "north"},
                },
                state_store=state_store,
                marker_key="_state/exports/daily_sales/exp.json",
                reserved_stamps={"_run_id"},
            )
        )
        assert len(pages) == 1
        assert len(pages[0].records) == 2
        assert fake.quota_remaining == 4  # created ONCE, re-polled for fresh download URL!
    finally:
        session.close()


def test_acme_read_only_and_mcp_tools_exclude_quota_streams() -> None:
    fake = AcmeFake()
    connector = default_registry().get("acme")
    session = connector.open(
        secret={"client_id": "acme-test-client-id", "client_secret": "acme-test-client-secret"},
        transport=AcmeTransport(fake),
    )
    try:
        try:
            session.http.request("DELETE", "/v1/stores")
            raise AssertionError("Expected ConfigError")
        except ConfigError:
            pass
    finally:
        session.close()

    tools = make_tools(
        "acme",
        secret={"client_id": "acme-test-client-id", "client_secret": "acme-test-client-secret"},
        transport=AcmeTransport(fake),
    )
    assert set(tools.keys()) == {"acme_stores", "acme_products", "acme_orders"}
    stores_json = tools["acme_stores"](limit=2)
    assert len(json.loads(stores_json)) == 2


def test_mcp_server_registers_only_non_quota_tools() -> None:
    registered = register_acme_demo_tools()
    assert registered == ["acme_orders", "acme_products", "acme_stores"]
    assert "acme_daily_sales" not in registered
    assert acme_mcp.name == "api-connectors"
