"""Workspace-level boundary, lockstep version, and hygiene tests."""

from __future__ import annotations

import ast
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_lockstep_versions_match() -> None:
    version = (ROOT / "VERSION").read_text(encoding="utf-8").strip()
    sk_toml = tomllib.loads((ROOT / "packages/source-kit/pyproject.toml").read_text("utf-8"))
    ac_toml = tomllib.loads((ROOT / "packages/api-connectors/pyproject.toml").read_text("utf-8"))
    changelog = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")

    assert sk_toml["project"]["version"] == version
    assert ac_toml["project"]["version"] == version
    assert f"source-kit=={version}" in ac_toml["project"]["dependencies"]
    assert f"## [{version}]" in changelog


def test_source_kit_import_boundary() -> None:
    sk_src = ROOT / "packages/source-kit/src/source_kit"
    for py_file in sk_src.rglob("*.py"):
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith("api_connectors"), py_file
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith("api_connectors"), py_file
