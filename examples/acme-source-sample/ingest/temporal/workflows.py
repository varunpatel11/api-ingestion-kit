"""Thin Temporal workflow binding for acme-source-sample."""

from __future__ import annotations

from typing import Any

from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from source_kit.temporal.ingest import run_ingest_workflow
    from source_kit.temporal.policies import default_policies
    from source_kit.temporal.types import IngestRequest

POLICIES = default_policies(silver_refresh_in_workflow=True)


@workflow.defn(name="IngestWorkflow")
class IngestWorkflow:
    """Land all planned units, write manifest, refresh silver, alert if incomplete."""

    @workflow.run
    async def run(self, req: IngestRequest) -> dict[str, Any]:
        return await run_ingest_workflow(req, policies=POLICIES)
