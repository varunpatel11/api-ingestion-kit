"""Entry-point connector discovery registry."""

from __future__ import annotations

from importlib.metadata import entry_points

from source_kit.errors import ConfigError

from api_connectors.rest.engine import DeclarativeRestConnector


class ConnectorRegistry:
    """Maps connector names to DeclarativeRestConnector instances."""

    def __init__(self, connectors: dict[str, DeclarativeRestConnector] | None = None) -> None:
        self._connectors: dict[str, DeclarativeRestConnector] = dict(connectors or {})

    def register(self, connector: DeclarativeRestConnector) -> None:
        self._connectors[connector.name] = connector

    def get(self, name: str) -> DeclarativeRestConnector:
        if name not in self._connectors:
            raise ConfigError(f"Unknown connector '{name}'")
        return self._connectors[name]

    def list_names(self) -> list[str]:
        return sorted(self._connectors.keys())


def default_registry() -> ConnectorRegistry:
    """Discover registered connectors via entry_points('api_connectors.connectors')."""
    reg = ConnectorRegistry()
    for ep in entry_points(group="api_connectors.connectors"):
        loaded = ep.load()
        reg.register(loaded)
    if "acme" not in reg.list_names():
        from api_connectors.vendors.acme import CONNECTOR

        reg.register(CONNECTOR)
    return reg
