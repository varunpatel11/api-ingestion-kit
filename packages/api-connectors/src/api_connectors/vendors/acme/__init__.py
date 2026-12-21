"""Acme Retail API dummy vendor (RFC 2606 .example host)."""

from pathlib import Path

from api_connectors.rest.engine import DeclarativeRestConnector

CONNECTOR = DeclarativeRestConnector.from_yaml(Path(__file__).with_name("connector.yaml"))

__all__ = ["CONNECTOR"]
