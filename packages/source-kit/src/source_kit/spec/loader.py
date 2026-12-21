"""YAML loaders for SourceConfig, ConnectorSpec, and ContractSpec."""

from __future__ import annotations

from pathlib import Path

import yaml
from pydantic import ValidationError

from source_kit.errors import ConfigError
from source_kit.spec.models import ConnectorSpec, ContractSpec, SourceConfig


def _read_yaml(path: Path) -> dict:
    if not path.exists():
        raise ConfigError(f"YAML file not found: {path}")
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ConfigError(f"Expected mapping in YAML file: {path}")
    return data


def load_source_config(path: str | Path) -> SourceConfig:
    """Load and validate a source repository's conf/datasets.yaml."""
    try:
        return SourceConfig.model_validate(_read_yaml(Path(path)))
    except ValidationError as exc:
        raise ConfigError(f"Invalid source config: {exc}") from exc


def load_connector_spec(path: str | Path) -> ConnectorSpec:
    """Load and validate a vendor connector.yaml spec."""
    try:
        return ConnectorSpec.model_validate(_read_yaml(Path(path)))
    except ValidationError as exc:
        raise ConfigError(f"Invalid connector spec: {exc}") from exc


def load_contract_spec(path: str | Path) -> ContractSpec:
    """Load and validate a dataset contract YAML."""
    try:
        return ContractSpec.model_validate(_read_yaml(Path(path)))
    except ValidationError as exc:
        raise ConfigError(f"Invalid contract spec: {exc}") from exc
