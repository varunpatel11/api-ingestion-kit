"""Validate alignment across conf/datasets.yaml, contracts/*.yaml, and bronze/silver SQL."""

from __future__ import annotations

import re
from pathlib import Path

from source_kit.errors import ConfigError
from source_kit.spec.loader import load_contract_spec, load_source_config

_DROP_RE = re.compile(r"\bDROP\s+(?:TABLE|VIEW|MATERIALIZED\s+VIEW|SCHEMA)\b", re.IGNORECASE)


def validate_repo(repo_dir: str | Path) -> list[str]:
    """Validate contracts, dataset registry alignment, and no-DROP-in-silver guardrails."""
    root = Path(repo_dir)
    cfg = load_source_config(root / "conf" / "datasets.yaml")
    errors: list[str] = []

    for ds in cfg.datasets:
        c_path = root / ds.contract
        if not c_path.exists():
            errors.append(f"Missing contract file '{ds.contract}' for dataset '{ds.dataset}'")
            continue
        contract = load_contract_spec(c_path)
        if contract.dataset != ds.dataset:
            errors.append(
                f"Contract dataset '{contract.dataset}' != registry dataset '{ds.dataset}'"
            )
        if contract.target.catalog != cfg.catalog:
            errors.append(
                f"Contract catalog '{contract.target.catalog}' != '{cfg.catalog}' in {ds.contract}"
            )
        if contract.target.bronze_table != ds.bronze_table:
            errors.append(
                f"Bronze table mismatch for '{ds.dataset}': "
                f"{contract.target.bronze_table} != {ds.bronze_table}"
            )
        if contract.target.silver_table != ds.silver_table:
            errors.append(
                f"Silver table mismatch for '{ds.dataset}': "
                f"{contract.target.silver_table} != {ds.silver_table}"
            )
        if contract.load.grain != ds.grain:
            errors.append(f"Grain mismatch for '{ds.dataset}': {contract.load.grain} != {ds.grain}")

    silver_dir = root / "silver" / "sql"
    if silver_dir.exists():
        for sql_file in sorted(silver_dir.glob("*.sql")):
            text = sql_file.read_text(encoding="utf-8")
            if _DROP_RE.search(text):
                errors.append(f"Forbidden DROP statement in silver SQL: {sql_file.name}")

    if errors:
        raise ConfigError("Repository validation failed:\n- " + "\n- ".join(errors))
    return [ds.dataset for ds in cfg.datasets]
