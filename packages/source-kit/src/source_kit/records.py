"""Record validation, stamp collision checks, and provenance stamping."""

from __future__ import annotations

from typing import Any

from source_kit.errors import SourceContractError


def stamp_and_validate_records(
    records: list[dict[str, Any]],
    *,
    required_fields: list[str],
    stamps: dict[str, str],
) -> list[dict[str, Any]]:
    """Verify required fields, reject stamp key collisions, and attach provenance stamps."""
    stamp_keys = set(stamps.keys())
    stamped: list[dict[str, Any]] = []
    for idx, rec in enumerate(records):
        collisions = stamp_keys & set(rec.keys())
        if collisions:
            raise SourceContractError(
                f"Record {idx} contains reserved stamp column(s): {sorted(collisions)}"
            )
        missing = [f for f in required_fields if f not in rec or rec[f] is None]
        if missing:
            raise SourceContractError(f"Record {idx} missing required field(s): {missing}")
        stamped.append({**rec, **stamps})
    return stamped
