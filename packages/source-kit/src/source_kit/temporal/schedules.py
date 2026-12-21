"""Temporal schedule builder and safe in-place reconciliation (never deletes)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from temporalio.client import (
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleSpec,
    ScheduleState,
    ScheduleUpdate,
    ScheduleUpdateInput,
)
from temporalio.service import RPCError, RPCStatusCode

from source_kit.spec.models import ScheduleConfig
from source_kit.temporal.types import IngestRequest


@dataclass(frozen=True)
class ReconcileResult:
    schedule_id: str
    action: str  # create | update | noop | orphan
    paused: bool


def build_schedule(
    s: ScheduleConfig,
    *,
    task_queue: str,
    workflow: str = "IngestWorkflow",
) -> Schedule:
    """Build a Temporal Schedule created PAUSED by default with overlap SKIP."""
    return Schedule(
        action=ScheduleActionStartWorkflow(
            workflow,
            IngestRequest(datasets=list(s.datasets)),
            id=f"{s.id}-run",
            task_queue=task_queue,
        ),
        spec=ScheduleSpec(cron_expressions=[s.cron], time_zone_name=s.tz),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
        state=ScheduleState(paused=True),
    )


async def reconcile(
    client: Any,
    schedules: Mapping[str, Schedule],
    *,
    apply: bool = False,
    unpause: Sequence[str] = (),
) -> list[ReconcileResult]:
    """Create or update schedules in place; keep paused unless in unpause; never delete."""
    results: list[ReconcileResult] = []
    unpause_set = set(unpause)

    for sid, target in schedules.items():
        should_pause = sid not in unpause_set
        handle = client.get_schedule_handle(sid)
        try:
            desc = await handle.describe()
            current_paused = bool(desc.schedule.state.paused)
            next_paused = current_paused if sid not in unpause_set else False
            if apply:

                async def _updater(
                    inp: ScheduleUpdateInput,
                    tgt: Schedule = target,
                    p_flag: bool = next_paused,
                ) -> ScheduleUpdate:
                    return ScheduleUpdate(
                        schedule=Schedule(
                            action=tgt.action,
                            spec=tgt.spec,
                            policy=tgt.policy,
                            state=ScheduleState(paused=p_flag),
                        )
                    )

                await handle.update(_updater)
            results.append(ReconcileResult(schedule_id=sid, action="update", paused=next_paused))
        except RPCError as exc:
            if exc.status != RPCStatusCode.NOT_FOUND:
                raise
            desired = Schedule(
                action=target.action,
                spec=target.spec,
                policy=target.policy,
                state=ScheduleState(paused=should_pause),
            )
            if apply:
                await client.create_schedule(sid, desired)
            results.append(ReconcileResult(schedule_id=sid, action="create", paused=should_pause))

    return results
