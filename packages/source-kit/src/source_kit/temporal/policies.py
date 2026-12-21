"""Named Temporal retry policies enforcing single-attempt quota safety."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

from temporalio.common import RetryPolicy

from source_kit.errors import NON_RETRYABLE_ERROR_TYPES


@dataclass(frozen=True)
class Policies:
    unit_attempt: timedelta
    unit_deadline: timedelta
    unit_retry: RetryPolicy
    unit_retry_quota: RetryPolicy
    plan_attempt: timedelta
    manifest_attempt: timedelta
    manifest_retry: RetryPolicy
    refresh_attempt: timedelta
    refresh_retry: RetryPolicy
    telemetry_attempt: timedelta
    telemetry_retry: RetryPolicy
    silver_refresh_in_workflow: bool = True


def default_policies(*, silver_refresh_in_workflow: bool = True) -> Policies:
    """Build API ingestion Temporal retry policies."""
    non_retryable = list(NON_RETRYABLE_ERROR_TYPES)
    return Policies(
        unit_attempt=timedelta(minutes=15),
        unit_deadline=timedelta(minutes=30),
        unit_retry=RetryPolicy(
            maximum_attempts=3,
            initial_interval=timedelta(seconds=30),
            backoff_coefficient=2.0,
            non_retryable_error_types=non_retryable,
        ),
        unit_retry_quota=RetryPolicy(
            maximum_attempts=1,
            non_retryable_error_types=non_retryable,
        ),
        plan_attempt=timedelta(minutes=2),
        manifest_attempt=timedelta(minutes=2),
        manifest_retry=RetryPolicy(
            maximum_attempts=3,
            initial_interval=timedelta(seconds=5),
            non_retryable_error_types=non_retryable,
        ),
        refresh_attempt=timedelta(minutes=10),
        refresh_retry=RetryPolicy(
            maximum_attempts=2,
            initial_interval=timedelta(seconds=10),
            non_retryable_error_types=non_retryable,
        ),
        telemetry_attempt=timedelta(seconds=30),
        telemetry_retry=RetryPolicy(maximum_attempts=1),
        silver_refresh_in_workflow=silver_refresh_in_workflow,
    )
