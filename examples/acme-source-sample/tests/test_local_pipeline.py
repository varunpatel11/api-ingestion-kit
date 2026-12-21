"""End-to-end tests for acme-source-sample: contracts, Temporal, moto S3, DuckDB, and DQ."""

from __future__ import annotations

import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
import pytest
from moto import mock_aws
from temporalio.client import WorkflowFailureError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

SAMPLE_ROOT = Path(__file__).resolve().parents[1]
if str(SAMPLE_ROOT) not in sys.path:
    sys.path.insert(0, str(SAMPLE_ROOT))

from api_connectors.vendors.acme.fake import AcmeFake  # noqa: E402
from api_connectors.vendors.acme.transport import AcmeDownloadTransport, AcmeTransport  # noqa: E402
from ingest import alerts  # noqa: E402
from ingest.temporal.activities import build_sample_activities  # noqa: E402
from ingest.temporal.schedules import build_sample_schedules  # noqa: E402
from ingest.temporal.workflows import IngestWorkflow  # noqa: E402
from source_kit.contracts.validate import validate_repo  # noqa: E402
from source_kit.landing.layout import parse_bucket_name  # noqa: E402
from source_kit.spec.loader import load_source_config  # noqa: E402
from source_kit.temporal.types import IngestRequest  # noqa: E402
from source_kit.warehouse.duckdb_local import DuckDbWarehouse, sync_s3_bucket_to_local  # noqa: E402

BUCKET = "acme-source-sample-landing"


def _seed_aws() -> tuple[object, object]:
    s3 = boto3.client("s3", region_name="ap-southeast-2")
    s3.create_bucket(
        Bucket=BUCKET,
        CreateBucketConfiguration={"LocationConstraint": "ap-southeast-2"},
    )
    sm = boto3.client("secretsmanager", region_name="ap-southeast-2")
    sm.create_secret(
        Name="acme-source-sample/acme",
        SecretString=json.dumps(
            {
                "client_id": "acme-test-client-id",
                "client_secret": "acme-test-client-secret",
            }
        ),
    )
    return s3, sm


def test_sample_contracts_and_schedules() -> None:
    datasets = validate_repo(SAMPLE_ROOT)
    assert datasets == ["stores", "products", "orders", "daily_sales"]
    cfg = load_source_config(SAMPLE_ROOT / "conf" / "datasets.yaml")
    schedules = build_sample_schedules(cfg)
    assert "acme-source-sample-daily" in schedules
    assert schedules["acme-source-sample-daily"].state.paused is True


@pytest.mark.asyncio
async def test_e2e_temporal_s3_duckdb_dq_and_fault_modes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    with mock_aws():
        await _run_e2e(tmp_path, monkeypatch, caplog)


async def _run_e2e(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("OTEL_ALERT_ENABLED", "true")
    monkeypatch.setenv("OTEL_ALERT_PAGE_ENABLED", "true")
    s3, sm = _seed_aws()
    cfg = load_source_config(SAMPLE_ROOT / "conf" / "datasets.yaml")

    async with await WorkflowEnvironment.start_time_skipping() as env:
        with ThreadPoolExecutor(max_workers=4) as pool:
            # 1. Happy path: 7 units (stores, products, 3 orders windows, 2 daily_sales regions)
            fake = AcmeFake(quota_remaining=50)
            activities = build_sample_activities(
                cfg,
                alert=alerts.alert,
                s3_client_factory=lambda: s3,
                secrets_client_factory=lambda: sm,
                transport_factory=lambda _: AcmeTransport(fake),
                download_transport_factory=lambda: AcmeDownloadTransport(fake),
            )
            async with Worker(
                env.client,
                task_queue=cfg.temporal.task_queue,
                workflows=[IngestWorkflow],
                activities=activities,
                activity_executor=pool,
            ):
                summary = await env.client.execute_workflow(
                    IngestWorkflow.run,
                    IngestRequest(run_date="2026-12-01"),
                    id="e2e-happy-1",
                    task_queue=cfg.temporal.task_queue,
                )
                assert summary["outcome"] == "exported"
                assert (
                    summary["units_planned"] == 7
                )  # stores(1)+products(1)+orders(3)+daily_sales(2)
                assert summary["landed"] == 7
                assert summary["quota_calls"] == 2

                # 2. Second run on same run_date -> all skipped_existing, quota_calls == 0
                summary_rerun = await env.client.execute_workflow(
                    IngestWorkflow.run,
                    IngestRequest(run_date="2026-12-01"),
                    id="e2e-rerun-2",
                    task_queue=cfg.temporal.task_queue,
                )
                assert summary_rerun["outcome"] == "exported"
                assert summary_rerun["skipped_existing"] == 7
                assert summary_rerun["quota_calls"] == 0

                # 3. Sync moto S3 -> DuckDB -> deploy schemas, bronze, silver -> run DQ SQL checks
                landing_dir = tmp_path / "landing"
                sync_s3_bucket_to_local(
                    s3,
                    bucket=parse_bucket_name(cfg.landing.bucket),
                    dest_dir=landing_dir,
                )
                wh = DuckDbWarehouse(tmp_path / "local.duckdb", local_landing_dir=landing_dir)
                schemas_sql = (SAMPLE_ROOT / "bronze" / "sql" / "000_schemas.sql").read_text(
                    "utf-8"
                )
                wh.deploy_schemas(schemas_sql)
                bronze_files = [
                    p
                    for p in (SAMPLE_ROOT / "bronze" / "sql").glob("*.sql")
                    if p.name != "000_schemas.sql"
                ]
                wh.deploy_bronze(bronze_files)
                wh.deploy_silver(list((SAMPLE_ROOT / "silver" / "sql").glob("*.sql")))
                dq = wh.run_dq(list((SAMPLE_ROOT / "tests" / "silver").glob("*.sql")))
                assert dq["passed"] is True, dq

            # 4. Fault mode: drop_column on force rerun -> NZ has currency=None, not shifted
            fake_drop = AcmeFake(quota_remaining=10, fault="drop_column")
            acts_drop = build_sample_activities(
                cfg,
                alert=alerts.alert,
                s3_client_factory=lambda: s3,
                secrets_client_factory=lambda: sm,
                transport_factory=lambda _: AcmeTransport(fake_drop),
                download_transport_factory=lambda: AcmeDownloadTransport(fake_drop),
            )
            async with Worker(
                env.client,
                task_queue=cfg.temporal.task_queue,
                workflows=[IngestWorkflow],
                activities=acts_drop,
                activity_executor=pool,
            ):
                drop_summary = await env.client.execute_workflow(
                    IngestWorkflow.run,
                    IngestRequest(run_date="2026-12-01", datasets=["daily_sales"], force=True),
                    id="e2e-drop-col",
                    task_queue=cfg.temporal.task_queue,
                )
                assert drop_summary["outcome"] == "exported"
                landing_dir2 = tmp_path / "landing_drop"
                sync_s3_bucket_to_local(s3, bucket=BUCKET, dest_dir=landing_dir2)
                wh2 = DuckDbWarehouse(tmp_path / "drop.duckdb", local_landing_dir=landing_dir2)
                wh2.deploy_schemas(
                    (SAMPLE_ROOT / "bronze" / "sql" / "000_schemas.sql").read_text("utf-8")
                )
                wh2.deploy_bronze([SAMPLE_ROOT / "bronze" / "sql" / "040_daily_sales.sql"])
                wh2.deploy_silver([SAMPLE_ROOT / "silver" / "sql" / "040_daily_sales.sql"])
                import duckdb

                with duckdb.connect(str(tmp_path / "drop.duckdb")) as con:
                    flags = con.execute(
                        "SELECT dq_flags FROM silver.daily_sales WHERE dq_flags IS NOT NULL"
                    ).fetchall()
                    assert flags == [("missing_currency",)]

            # 5. Fault mode: rate_limit (3 x 429) still succeeds via retries
            fake_rl = AcmeFake(quota_remaining=10, fault="rate_limit")
            acts_rl = build_sample_activities(
                cfg,
                alert=alerts.alert,
                s3_client_factory=lambda: s3,
                secrets_client_factory=lambda: sm,
                transport_factory=lambda _: AcmeTransport(fake_rl),
                download_transport_factory=lambda: AcmeDownloadTransport(fake_rl),
            )
            async with Worker(
                env.client,
                task_queue=cfg.temporal.task_queue,
                workflows=[IngestWorkflow],
                activities=acts_rl,
                activity_executor=pool,
            ):
                rl_summary = await env.client.execute_workflow(
                    IngestWorkflow.run,
                    IngestRequest(run_date="2026-12-02", datasets=["stores"]),
                    id="e2e-rate-limit",
                    task_queue=cfg.temporal.task_queue,
                )
                assert rl_summary["outcome"] == "exported"
                assert rl_summary["throttled_calls"] >= 3

            # 6. Fault mode: export_fail -> partial outcome, RunIncomplete raised, alert triggered
            alert_calls: list[dict] = []

            def _spy_alert(summary: dict) -> bool:
                alert_calls.append(summary)
                return alerts.alert(summary)

            fake_fail = AcmeFake(quota_remaining=10, fault="export_fail")
            acts_fail = build_sample_activities(
                cfg,
                alert=_spy_alert,
                s3_client_factory=lambda: s3,
                secrets_client_factory=lambda: sm,
                transport_factory=lambda _: AcmeTransport(fake_fail),
                download_transport_factory=lambda: AcmeDownloadTransport(fake_fail),
            )
            async with Worker(
                env.client,
                task_queue=cfg.temporal.task_queue,
                workflows=[IngestWorkflow],
                activities=acts_fail,
                activity_executor=pool,
            ):
                with pytest.raises(WorkflowFailureError):
                    await env.client.execute_workflow(
                        IngestWorkflow.run,
                        IngestRequest(run_date="2026-12-03", datasets=["stores", "daily_sales"]),
                        id="e2e-export-fail",
                        task_queue=cfg.temporal.task_queue,
                    )
                assert len(alert_calls) == 1
                assert alert_calls[0]["outcome"] == "partial"

            # 7. Quota exhausted stops run early and still writes manifest
            fake_q = AcmeFake(quota_remaining=1)
            acts_q = build_sample_activities(
                cfg,
                alert=alerts.alert,
                s3_client_factory=lambda: s3,
                secrets_client_factory=lambda: sm,
                transport_factory=lambda _: AcmeTransport(fake_q),
                download_transport_factory=lambda: AcmeDownloadTransport(fake_q),
            )
            async with Worker(
                env.client,
                task_queue=cfg.temporal.task_queue,
                workflows=[IngestWorkflow],
                activities=acts_q,
                activity_executor=pool,
            ):
                with pytest.raises(WorkflowFailureError):
                    await env.client.execute_workflow(
                        IngestWorkflow.run,
                        IngestRequest(run_date="2026-12-04", datasets=["daily_sales"]),
                        id="e2e-quota-exhausted",
                        task_queue=cfg.temporal.task_queue,
                    )

    # 8. Assert zero secret leakage across all S3 manifests and captured logs
    assert "acme-test-client-secret" not in caplog.text
    for obj in s3.list_objects_v2(Bucket=BUCKET, Prefix="_runs/").get("Contents", []):
        body = s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read().decode("utf-8")
        assert "acme-test-client-secret" not in body
        assert "acme-tok-" not in body
