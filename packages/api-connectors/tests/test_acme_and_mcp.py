"""Contract, fake-behaviour, allowlist, tool/MCP, and fixture-scrubber tests."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import boto3
import jsonschema
import yaml
from api_connectors.registry import default_registry
from api_connectors.tools import make_tools
from api_connectors.vendors.acme.fake import AcmeFake
from api_connectors.vendors.acme.transport import AcmeDownloadTransport, AcmeTransport
from moto import mock_aws
from source_kit.errors import ConfigError
from source_kit.state import S3StateStore
from source_kit.testing.scrub import assert_dir_scrubbed
from source_kit.windows import Window


def test_acme_contract_against_openapi_and_fixtures_scrubbed() -> None:
    connector = default_registry().get("acme")
    vendor_dir = Path(connector.spec.name)
    _ = vendor_dir
    import api_connectors.vendors.acme as acme_pkg

    pkg_dir = Path(acme_pkg.__file__).parent
    openapi = yaml.safe_load((pkg_dir / "openapi.yaml").read_text(encoding="utf-8"))
    schemas = openapi["components"]["schemas"]
    assert_dir_scrubbed(pkg_dir / "fixtures")

    fake = AcmeFake()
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
        ):
            pages = list(
                session.read(
                    stream_name,
                    render_ctx={"window": Window(date(2026, 11, 28), date(2026, 12, 2))},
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
